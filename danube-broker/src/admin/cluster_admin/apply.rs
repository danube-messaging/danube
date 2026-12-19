//! `danube apply`: plan and apply a desired-state manifest (`admin::desired_state`).

use crate::admin::desired_state::{compute_plan, DesiredStateManifest};
use crate::admin::topics_admin::resolve_intent_and_strategy;
use crate::admin::DanubeAdminImpl;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{
    DesiredStateApplyResponse, DesiredStatePlanResponse, DesiredStateRequest, PlannedAction,
};
use danube_core::proto::{
    schema_reference::VersionRef, DispatchStrategy as CoreDispatchStrategy, SchemaReference,
};
use tonic::{Request, Response, Status};

use super::export::redact_url_password;

pub(super) async fn plan_desired_state(
    admin: &DanubeAdminImpl,
    request: Request<DesiredStateRequest>,
) -> Result<Response<DesiredStatePlanResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let manifest = DesiredStateManifest::parse(&req.manifest)?;
    let actions = admin.build_desired_state_plan(&manifest, req.prune).await;
    let has_destructive_changes = actions.iter().any(|a| a.kind == "delete_topic");

    Ok(Response::new(DesiredStatePlanResponse {
        actions,
        has_destructive_changes,
    }))
}

pub(super) async fn apply_desired_state(
    admin: &DanubeAdminImpl,
    request: Request<DesiredStateRequest>,
) -> Result<Response<DesiredStateApplyResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let manifest = DesiredStateManifest::parse(&req.manifest)?;
    let actions = admin.build_desired_state_plan(&manifest, req.prune).await;

    // Pre-flight guard before executing destructive deletes when --prune is requested.
    if req.prune && !req.force_delete_non_empty {
        for action in actions.iter().filter(|a| a.kind == "delete_topic") {
            let has_producers = !admin
                .resources
                .topic
                .get_topic_producers(&action.resource)
                .await
                .is_empty();
            let has_subscriptions = !admin
                .resources
                .topic
                .get_subscription_for_topic(&action.resource)
                .await
                .is_empty();
            if has_producers || has_subscriptions {
                return Err(Status::failed_precondition(format!(
                    "refusing to prune active or non-empty topic '{}' without force=true",
                    action.resource
                )));
            }
        }
    }

    let mut applied: Vec<PlannedAction> = Vec::new();

    if let Some(ref shared_fs) = manifest.shared_fs {
        admin.apply_shared_fs_spec(shared_fs).await?;
        applied.push(PlannedAction {
            kind: "update_config".to_string(),
            resource: "cluster/shared_fs".to_string(),
            details: format!("root={}", shared_fs.root),
        });
    }

    if let Some(ref obj) = manifest.object_store {
        admin.apply_object_store_spec(obj).await?;
        applied.push(PlannedAction {
            kind: "update_config".to_string(),
            resource: "cluster/object_store".to_string(),
            details: format!("backend={} root={}", obj.backend, obj.root),
        });
    }

    if let Some(ref wb) = manifest.write_buffer {
        admin.apply_write_buffer_spec(wb).await?;
        applied.push(PlannedAction {
            kind: "update_config".to_string(),
            resource: "cluster/write_buffer".to_string(),
            details: format!(
                "enabled={} endpoints={:?}",
                wb.enabled,
                wb.endpoints
                    .iter()
                    .map(|e| redact_url_password(e))
                    .collect::<Vec<_>>()
            ),
        });
    }

    if let Some(ref lh) = manifest.lakehouse {
        let lh = lh.clone().normalized();
        admin.store_lakehouse_spec(&lh).await?;
        applied.push(PlannedAction {
            kind: "update_config".to_string(),
            resource: "cluster/lakehouse".to_string(),
            details: crate::admin::desired_state::lakehouse_details(&lh),
        });
    }

    if let Some(ref lm) = manifest.load_manager {
        admin.apply_load_manager_config(lm).await?;
        applied.push(PlannedAction {
            kind: "update_config".to_string(),
            resource: "cluster/load_manager".to_string(),
            details: format!(
                "strategy={:?} rebalancing_enabled={}",
                lm.assignment_strategy, lm.rebalancing.enabled
            ),
        });
    }

    for action in &actions {
        match action.kind.as_str() {
            "create_namespace" => {
                admin
                    .resources
                    .namespace
                    .create_namespace(&action.resource, None)
                    .await
                    .map_err(|e| {
                        Status::internal(format!(
                            "failed to create namespace '{}': {}",
                            action.resource, e
                        ))
                    })?;
                applied.push(action.clone());
            }
            "create_topic" => {
                if let Some(spec) = manifest.topics.iter().find(|t| t.name == action.resource) {
                    admin.apply_create_topic_spec(spec).await?;
                    applied.push(action.clone());
                }
            }
            "update_config" if action.resource != "cluster/object_store" => {
                if let Some(spec) = manifest.topics.iter().find(|t| t.name == action.resource) {
                    if let Some(ref mode) = spec.storage_mode {
                        if matches!(
                            mode.trim().to_ascii_lowercase().as_str(),
                            "cloud_tiered" | "cloud-tiered" | "object_store"
                        ) {
                            admin
                                .broker_service
                                .storage_factory()
                                .enable_cloud_tiering_for_topic(&spec.name)
                                .await
                                .map_err(|e| {
                                    Status::failed_precondition(format!(
                                        "failed to enable cloud tiering on '{}': {}",
                                        spec.name, e
                                    ))
                                })?;
                            admin
                                .resources
                                .topic
                                .set_topic_storage_mode(&spec.name, "cloud_tiered")
                                .await
                                .map_err(|e| {
                                    Status::internal(format!(
                                        "failed to persist storage mode for '{}': {}",
                                        spec.name, e
                                    ))
                                })?;
                            applied.push(action.clone());
                        }
                    }
                }
            }
            "delete_topic" => {
                let _ = crate::audit::snapshot_topic_cursors(
                    &admin.resources.topic,
                    &admin.resources.store,
                    &action.resource,
                    "apply_desired_state_prune",
                )
                .await;
                admin
                    .broker_service
                    .delete_topic(&action.resource)
                    .await
                    .map_err(|e| {
                        Status::internal(format!(
                            "failed to prune topic '{}': {}",
                            action.resource, e
                        ))
                    })?;
                applied.push(action.clone());
            }
            _ => {}
        }
    }

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "apply_desired_state",
        "cluster",
        serde_json::json!({
            "applied_count": applied.len(),
            "prune": req.prune,
        }),
    )
    .await;

    let applied_count = applied.len();
    Ok(Response::new(DesiredStateApplyResponse {
        success: true,
        applied,
        message: format!("Applied {} actions cleanly", applied_count),
    }))
}

impl DanubeAdminImpl {
    pub(super) async fn build_desired_state_plan(
        &self,
        manifest: &DesiredStateManifest,
        prune: bool,
    ) -> Vec<PlannedAction> {
        let existing_namespaces = self.resources.cluster.get_namespaces().await;
        let mut existing_topics = Vec::new();
        for ns in &existing_namespaces {
            let topics = self.resources.namespace.get_topics_for_namespace(ns).await;
            existing_topics.extend(topics);
        }
        compute_plan(manifest, &existing_namespaces, &existing_topics, prune)
    }

    pub(super) async fn apply_create_topic_spec(
        &self,
        spec: &crate::admin::desired_state::DesiredTopicSpec,
    ) -> Result<(), Status> {
        let requested_strategy = match spec
            .dispatch_strategy
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("reliable") => CoreDispatchStrategy::Reliable,
            _ => CoreDispatchStrategy::NonReliable,
        };
        let (strategy, expanded_intent) =
            resolve_intent_and_strategy(spec.intent.as_deref(), requested_strategy)?;
        let schema_ref = spec.schema_subject.as_ref().map(|subject| SchemaReference {
            subject: subject.clone(),
            version_ref: Some(VersionRef::UseLatest(true)),
        });

        let partitions = spec.partitions.unwrap_or(0);
        if partitions > 0 {
            for part in 0..partitions {
                let concrete = format!("{}-part-{}", spec.name, part);
                self.broker_service
                    .create_topic(&concrete, Some(strategy), schema_ref.clone())
                    .await
                    .map_err(|e| {
                        Status::internal(format!("failed to create topic '{}': {}", concrete, e))
                    })?;
                if let Some(ref settings) = expanded_intent {
                    self.persist_expanded_intent(&concrete, settings).await?;
                }
            }
        } else {
            self.broker_service
                .create_topic(&spec.name, Some(strategy), schema_ref)
                .await
                .map_err(|e| {
                    Status::internal(format!("failed to create topic '{}': {}", spec.name, e))
                })?;
            if let Some(ref settings) = expanded_intent {
                self.persist_expanded_intent(&spec.name, settings).await?;
            }
        }
        Ok(())
    }
}
