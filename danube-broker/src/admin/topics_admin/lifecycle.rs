//! Topic lifecycle handlers: list, create, delete, describe, unload and the
//! storage mode change.

use crate::admin::DanubeAdminImpl;
use crate::stream_intent::{ExpandedStreamSettings, StreamIntent};
use danube_core::admin_proto::{
    BrokerRequest, DescribeTopicRequest, DescribeTopicResponse, NamespaceRequest, NewTopicRequest,
    PartitionedTopicRequest, TopicInfo, TopicInfoListResponse, TopicRequest, TopicResponse,
    UpdateTopicStorageModeRequest,
};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::proto::{
    schema_reference::VersionRef, DispatchStrategy as CoreDispatchStrategy, SchemaReference,
};

use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use tonic::{Request, Response, Status};
use tracing::trace;

pub(super) async fn list_namespace_topics(
    admin: &DanubeAdminImpl,
    request: Request<NamespaceRequest>,
) -> std::result::Result<Response<TopicInfoListResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Namespace(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!("list topics with broker_id for a namespace");

    let names = admin
        .resources
        .namespace
        .get_topics_for_namespace(&req.name)
        .await;

    let mut topics: Vec<TopicInfo> = Vec::with_capacity(names.len());
    for name in names.into_iter() {
        let normalized = if name.starts_with('/') {
            name.clone()
        } else {
            format!("/{}", name)
        };
        let broker_id = admin
            .resources
            .cluster
            .get_broker_for_topic(&normalized)
            .await
            .unwrap_or_else(|| {
                if matches!(
                    admin.broker_service.mode,
                    crate::cli::up::BrokerMode::Standalone | crate::cli::up::BrokerMode::Edge
                ) {
                    admin.broker_service.broker_id.to_string()
                } else {
                    String::new()
                }
            });
        let lookup = normalized.trim_start_matches('/');
        let delivery = match admin.resources.topic.get_dispatch_strategy(lookup).await {
            Some(ConfigDispatchStrategy::Reliable) => "Reliable".to_string(),
            Some(ConfigDispatchStrategy::NonReliable) => "NonReliable".to_string(),
            None => "NonReliable".to_string(),
        };
        topics.push(TopicInfo {
            name: normalized,
            broker_id,
            delivery,
        });
    }

    Ok(Response::new(TopicInfoListResponse { topics }))
}

pub(super) async fn list_broker_topics(
    admin: &DanubeAdminImpl,
    request: Request<BrokerRequest>,
) -> std::result::Result<Response<TopicInfoListResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Broker(req.broker_id.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!("list topics hosted by a broker");

    let names = admin
        .resources
        .cluster
        .get_topics_for_broker(&req.broker_id)
        .await;

    let mut topics: Vec<TopicInfo> = Vec::with_capacity(names.len());
    for name in names.into_iter() {
        let lookup = name.trim_start_matches('/');
        let delivery = match admin.resources.topic.get_dispatch_strategy(lookup).await {
            Some(ConfigDispatchStrategy::Reliable) => "Reliable".to_string(),
            Some(ConfigDispatchStrategy::NonReliable) => "NonReliable".to_string(),
            None => "NonReliable".to_string(),
        };
        topics.push(TopicInfo {
            name,
            broker_id: req.broker_id.clone(),
            delivery,
        });
    }

    Ok(Response::new(TopicInfoListResponse { topics }))
}

pub(super) async fn create_topic(
    admin: &DanubeAdminImpl,
    request: Request<NewTopicRequest>,
) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(topic = %req.name, "creates a non-partitioned topic");

    // Convert schema_subject to SchemaReference if provided
    let schema_ref = req.schema_subject.map(|subject| SchemaReference {
        subject,
        version_ref: Some(VersionRef::UseLatest(true)),
    });

    // Map admin NewTopicRequest.dispatch_strategy (enum i32) into core proto DispatchStrategy
    let requested_strategy =
        <CoreDispatchStrategy as core::convert::TryFrom<i32>>::try_from(req.dispatch_strategy)
            .map_err(|_| Status::invalid_argument("invalid dispatch_strategy value"))?;
    let (dispatch_strategy, expanded_intent) =
        resolve_intent_and_strategy(req.intent.as_deref(), requested_strategy)?;

    let service = admin.broker_service.as_ref();

    // Unified create_topic dispatches based on BrokerMode
    match service
        .create_topic(&req.name, Some(dispatch_strategy), schema_ref)
        .await
    {
        Ok(_) => {
            if let Some(ref settings) = expanded_intent {
                admin.persist_expanded_intent(&req.name, settings).await?;
            }
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "create_topic",
                &req.name,
                serde_json::json!({ "intent": req.intent }),
            )
            .await;
            Ok(tonic::Response::new(TopicResponse {
                success: true,
                warnings: node_bound_warning(service, dispatch_strategy),
            }))
        }
        Err(err) => {
            let status = Status::not_found(format!(
                "Unable to create the topic {} due to {}",
                req.name, err
            ));
            Err(status)
        }
    }
}

pub(super) async fn create_partitioned_topic(
    admin: &DanubeAdminImpl,
    request: Request<PartitionedTopicRequest>,
) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.base_name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(
        base_name = %req.base_name,
        partitions = %req.partitions,
        "creates a partitioned topic"
    );

    // The schema binding is one key on the base topic, written once after every
    // partition exists. Check the subject first so nothing is created for a typo.
    let schema_subject = req.schema_subject;
    if let Some(subject) = &schema_subject {
        if admin
            .resources
            .schema
            .get_schema_id(subject)
            .await
            .is_none()
        {
            return Err(Status::failed_precondition(format!(
                "schema subject '{}' is not registered; register it first with `danube schema register`",
                subject
            )));
        }
    }

    // Dispatch mapping: admin enum (i32) -> core proto enum
    let requested_strategy =
        <CoreDispatchStrategy as core::convert::TryFrom<i32>>::try_from(req.dispatch_strategy)
            .map_err(|_| Status::invalid_argument("invalid dispatch_strategy value"))?;
    let (dispatch_strategy, expanded_intent) =
        resolve_intent_and_strategy(req.intent.as_deref(), requested_strategy)?;

    let service = admin.broker_service.as_ref();

    // Create all partitions; fail fast on error
    for partition_id in 0..req.partitions {
        let topic = format!("{}-part-{}", req.base_name, partition_id);
        // Unified create_topic dispatches based on BrokerMode
        if let Err(err) = service
            .create_topic(&topic, Some(dispatch_strategy), None)
            .await
        {
            let status = Status::not_found(format!(
                "Unable to create the topic {} due to {}",
                topic, err
            ));
            return Err(status);
        }
        if let Some(ref settings) = expanded_intent {
            admin.persist_expanded_intent(&topic, settings).await?;
        }
    }

    if let Some(subject) = &schema_subject {
        service
            .topic_cluster
            .bind_schema_subject(&req.base_name, subject)
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
    }

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "create_partitioned_topic",
        &req.base_name,
        serde_json::json!({ "partitions": req.partitions, "intent": req.intent }),
    )
    .await;

    Ok(tonic::Response::new(TopicResponse {
        success: true,
        warnings: node_bound_warning(service, dispatch_strategy),
    }))
}

pub(super) async fn delete_topic(
    admin: &DanubeAdminImpl,
    request: Request<TopicRequest>,
) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(topic = %req.name, "delete the topic");

    let _ = crate::audit::snapshot_topic_cursors(
        &admin.resources.topic,
        &admin.resources.store,
        &req.name,
        "before_delete_topic",
    )
    .await;

    let service = admin.broker_service.as_ref();

    // Unified delete_topic dispatches based on BrokerMode
    let success = match service.delete_topic(&req.name).await {
        Ok(()) => {
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "delete_topic",
                &req.name,
                serde_json::json!({}),
            )
            .await;
            true
        }
        Err(err) => {
            let status = Status::not_found(format!(
                "Unable to delete the topic {} due to {}",
                req.name, err
            ));
            return Err(status);
        }
    };

    let response = TopicResponse {
        success,
        ..Default::default()
    };
    Ok(tonic::Response::new(response))
}

pub(super) async fn describe_topic(
    admin: &DanubeAdminImpl,
    request: Request<DescribeTopicRequest>,
) -> std::result::Result<Response<DescribeTopicResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    // Without this check an unknown or deleted name was described as an empty
    // NonReliable topic (danube#262).
    admin.ensure_topic_exists(&req.name, true).await?;

    // Subscriptions
    let subscriptions = admin
        .resources
        .topic
        .get_subscription_for_topic(&req.name)
        .await;

    let service = admin.broker_service.as_ref();

    // Identify serving broker id for this topic if known (standalone/edge own all local topics)
    let broker_id = service
        .get_topic_broker_id(&req.name)
        .await
        .unwrap_or_else(|| {
            if matches!(
                service.mode,
                crate::cli::up::BrokerMode::Standalone | crate::cli::up::BrokerMode::Edge
            ) {
                service.broker_id.to_string()
            } else {
                String::new()
            }
        });

    // Delivery
    let lookup = req.name.trim_start_matches('/');
    let delivery = match admin.resources.topic.get_dispatch_strategy(lookup).await {
        Some(ConfigDispatchStrategy::Reliable) => "Reliable".to_string(),
        Some(ConfigDispatchStrategy::NonReliable) => "NonReliable".to_string(),
        None => "NonReliable".to_string(),
    };
    let intent = admin
        .resources
        .topic
        .get_topic_intent(lookup)
        .await
        .map(|settings| settings.summary_for_topic(&req.name));

    // Get schema registry information if topic has a schema
    let (schema_subject, schema_id, schema_version, schema_type, compatibility_mode) =
        admin.get_topic_schema_info(&req.name).await;
    let (validation_policy, payload_validation) =
        match admin.resources.topic.get_schema_config(&req.name).await {
            Ok(Some(cfg)) if !cfg.subject.is_empty() => (
                Some(cfg.validation_policy.to_string()),
                Some(cfg.enable_payload_validation),
            ),
            _ => (None, None),
        };

    let response = DescribeTopicResponse {
        name: req.name,
        subscriptions,
        broker_id,
        delivery,
        schema_subject,
        schema_id,
        schema_version,
        schema_type,
        compatibility_mode,
        intent,
        validation_policy,
        payload_validation,
    };
    Ok(tonic::Response::new(response))
}

pub(super) async fn unload_topic(
    admin: &DanubeAdminImpl,
    request: Request<TopicRequest>,
) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    // Unload requires cluster mode (≥2 brokers to move topic to)
    use crate::cli::up::BrokerMode;
    match admin.broker_service.mode {
        BrokerMode::Standalone | BrokerMode::Edge => {
            return Err(Status::unimplemented(
                "topic unload not available in standalone/edge mode",
            ));
        }
        BrokerMode::Cluster => {} // proceed
    }

    trace!(topic = %req.name, "unload the topic");
    let service = admin.broker_service.as_ref();

    // 1) Ensure there is an alternative broker available (cluster size >= 2)
    let brokers = admin.resources.cluster.get_brokers().await;
    if brokers.len() < 2 {
        return Err(Status::failed_precondition(
            "Cannot unload topic: single broker cluster detected. Unload requires at least 2 brokers.",
        ));
    }

    // 2) A reliable topic on local cluster storage leaves its stored messages behind
    //    when it moves: the user must confirm with --force.
    let mut warnings = Vec::new();
    if !service
        .node_bound_topics(&[req.name.clone()])
        .await
        .is_empty()
    {
        if req.dry_run {
            warnings.push(format!(
                "{}: {}",
                req.name,
                crate::broker_service::NODE_BOUND_WARNING
            ));
            return Ok(Response::new(TopicResponse {
                success: true,
                warnings,
            }));
        }
        if !req.force {
            return Err(Status::failed_precondition(format!(
                "Unloading {} would leave its stored messages behind. {} Run again with --force to unload anyway.",
                req.name,
                crate::broker_service::NODE_BOUND_WARNING
            )));
        }
        warnings.push(format!(
            "{}: moved without its stored messages (--force)",
            req.name
        ));
    } else if req.dry_run {
        return Ok(Response::new(TopicResponse {
            success: true,
            warnings,
        }));
    }

    let _ = crate::audit::snapshot_topic_cursors(
        &admin.resources.topic,
        &admin.resources.store,
        &req.name,
        "before_unload_topic",
    )
    .await;

    // 2) Delegate unload to cluster: this will
    //    - create an unload marker under /cluster/unassigned with from_broker
    //    - schedule deletion of the current assignment at the hosting broker
    // The hosting broker will observe the deletion via watch and perform local unload safely.
    match service.topic_cluster.post_unload_topic(&req.name).await {
        Ok(()) => {
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "unload_topic",
                &req.name,
                serde_json::json!({}),
            )
            .await;
            Ok(Response::new(TopicResponse {
                success: true,
                warnings,
            }))
        }
        Err(e) => Err(Status::not_found(format!(
            "Unable to unload the topic {} due to {}",
            req.name, e
        ))),
    }
}

/// Live-upgrade topic storage tiering (`local` -> `cloud_tiered`), or record `local` with force.
pub(super) async fn update_topic_storage_mode(
    admin: &DanubeAdminImpl,
    request: Request<UpdateTopicStorageModeRequest>,
) -> std::result::Result<Response<TopicResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic_name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    let exists = admin
        .resources
        .topic
        .topic_exists(&req.topic_name)
        .await
        .map_err(|e| Status::internal(format!("failed to check topic existence: {}", e)))?;
    if !exists {
        return Err(Status::not_found(format!(
            "Topic '{}' not found",
            req.topic_name
        )));
    }

    match req.storage_mode.trim().to_ascii_lowercase().as_str() {
        "cloud_tiered" | "cloud-tiered" | "object_store" => {
            admin
                .broker_service
                .storage_factory()
                .enable_cloud_tiering_for_topic(&req.topic_name)
                .await
                .map_err(|e| {
                    Status::failed_precondition(format!(
                        "failed to enable cloud tiering for '{}': {}",
                        req.topic_name, e
                    ))
                })?;
            admin
                .resources
                .topic
                .set_topic_storage_mode(&req.topic_name, "cloud_tiered")
                .await
                .map_err(|e| Status::internal(format!("failed to persist storage mode: {}", e)))?;
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "update_topic_storage_mode",
                &req.topic_name,
                serde_json::json!({ "storage_mode": "cloud_tiered" }),
            )
            .await;
            Ok(Response::new(TopicResponse {
                success: true,
                ..Default::default()
            }))
        }
        "local" => {
            if !req.force {
                return Err(Status::failed_precondition(
                    "downgrading a topic from cloud_tiered to local requires draining first or force=true",
                ));
            }
            admin
                .broker_service
                .storage_factory()
                .disable_cloud_tiering_for_topic(&req.topic_name);
            admin
                .resources
                .topic
                .set_topic_storage_mode(&req.topic_name, "local")
                .await
                .map_err(|e| Status::internal(format!("failed to persist storage mode: {}", e)))?;
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "update_topic_storage_mode",
                &req.topic_name,
                serde_json::json!({ "storage_mode": "local", "force": req.force }),
            )
            .await;
            Ok(Response::new(TopicResponse {
                success: true,
                ..Default::default()
            }))
        }
        other => Err(Status::invalid_argument(format!(
            "Invalid storage_mode '{}'. Expected 'local' or 'cloud_tiered'",
            other
        ))),
    }
}

/// Expand an optional `StreamIntent` profile into explicit settings and select
/// its dispatch strategy unless the caller explicitly asked for `Reliable`.
pub(crate) fn resolve_intent_and_strategy(
    intent: Option<&str>,
    requested: CoreDispatchStrategy,
) -> Result<(CoreDispatchStrategy, Option<ExpandedStreamSettings>), Status> {
    let Some(raw) = intent.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok((requested, None));
    };
    let parsed: StreamIntent = raw
        .parse()
        .map_err(|e| Status::invalid_argument(format!("invalid stream intent: {}", e)))?;
    let expanded = parsed.expand();
    let strategy = match requested {
        CoreDispatchStrategy::Reliable => CoreDispatchStrategy::Reliable,
        CoreDispatchStrategy::NonReliable => match expanded.dispatch_strategy {
            ConfigDispatchStrategy::Reliable => CoreDispatchStrategy::Reliable,
            ConfigDispatchStrategy::NonReliable => CoreDispatchStrategy::NonReliable,
        },
    };
    Ok((strategy, Some(expanded)))
}

/// Warning for a newly created reliable topic whose data stays on its broker (cluster
/// mode, local storage). Empty otherwise.
fn node_bound_warning(
    service: &crate::broker_service::BrokerService,
    dispatch_strategy: CoreDispatchStrategy,
) -> Vec<String> {
    if service.storage_is_node_bound()
        && matches!(dispatch_strategy, CoreDispatchStrategy::Reliable)
    {
        vec![crate::broker_service::NODE_BOUND_WARNING.to_string()]
    } else {
        Vec::new()
    }
}

impl DanubeAdminImpl {
    pub(crate) async fn persist_expanded_intent(
        &self,
        topic_name: &str,
        settings: &ExpandedStreamSettings,
    ) -> Result<(), Status> {
        let val = serde_json::to_value(settings)
            .map_err(|e| Status::internal(format!("failed to serialize expanded intent: {}", e)))?;
        self.resources
            .topic
            .set_topic_intent(topic_name, val)
            .await
            .map_err(|e| Status::internal(format!("failed to persist topic intent: {}", e)))?;
        Ok(())
    }

    /// Schema binding of a topic for `topic describe`:
    /// (subject, schema_id, latest version, schema_type, compatibility_mode).
    pub(super) async fn get_topic_schema_info(
        &self,
        topic_name: &str,
    ) -> (
        Option<String>,
        Option<u64>,
        Option<u32>,
        Option<String>,
        Option<String>,
    ) {
        let subject = match self.resources.topic.get_schema_config(topic_name).await {
            Ok(Some(cfg)) => cfg.subject,
            _ => return (None, None, None, None, None),
        };
        match self.resources.schema.get_subject(&subject).await {
            Ok(Some(stored)) => {
                let meta = stored.meta;
                (
                    Some(subject),
                    Some(meta.id),
                    Some(meta.latest_version),
                    Some(meta.schema_type.to_string()),
                    Some(meta.compatibility_mode.to_string()),
                )
            }
            _ => (Some(subject), None, None, None, None),
        }
    }
}
