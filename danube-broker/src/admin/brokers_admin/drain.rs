//! `danube broker unload` and `danube broker activate`.

use danube_core::admin_proto::{
    ActivateBrokerRequest, ActivateBrokerResponse, UnloadBrokerRequest, UnloadBrokerResponse,
};
use tonic::{Request, Response, Status};

use crate::admin::DanubeAdminImpl;
use crate::broker_service::NODE_BOUND_WARNING;
use crate::resources::cluster::DesiredState;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};

pub(super) async fn activate_broker(
    admin: &DanubeAdminImpl,
    request: Request<ActivateBrokerRequest>,
) -> Result<Response<ActivateBrokerResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Broker(req.broker_id.clone()),
        Permission::ManageBroker,
        &admin.resources.security,
    )
    .await?;
    let cluster = &admin.resources.cluster;
    ensure_known_broker(admin, &req.broker_id).await?;
    if cluster.broker_state(&req.broker_id).await.lakehouse {
        return Err(Status::failed_precondition(format!(
            "broker {} runs with --role lakehouse and never serves topics",
            req.broker_id
        )));
    }

    let reason = if req.reason.is_empty() {
        "admin_activate"
    } else {
        req.reason.as_str()
    };
    cluster
        .set_desired_state(&req.broker_id, DesiredState::Active, reason)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "activate_broker",
        &req.broker_id,
        serde_json::json!({ "reason": reason }),
    )
    .await;
    Ok(Response::new(ActivateBrokerResponse { success: true }))
}

pub(super) async fn unload_broker(
    admin: &DanubeAdminImpl,
    request: Request<UnloadBrokerRequest>,
) -> Result<Response<UnloadBrokerResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Broker(req.broker_id.clone()),
        Permission::ManageBroker,
        &admin.resources.security,
    )
    .await?;
    ensure_known_broker(admin, &req.broker_id).await?;
    ensure_another_active_broker(admin, &req.broker_id).await?;

    let topics = topics_to_unload(admin, &req).await;
    let total = topics.len() as u32;

    // Reliable topics on local cluster storage leave their stored messages behind when
    // they move: list them, and require --force.
    let node_bound = admin.broker_service.node_bound_topics(&topics).await;
    let warnings: Vec<String> = node_bound
        .iter()
        .map(|t| {
            format!(
                "{}: stored messages stay on broker {} (local storage)",
                t, req.broker_id
            )
        })
        .collect();
    if req.dry_run {
        return Ok(Response::new(UnloadBrokerResponse {
            started: false,
            total,
            succeeded: 0,
            failed: 0,
            pending: total,
            failed_topics: vec![],
            warnings,
        }));
    }
    if !node_bound.is_empty() && !req.force {
        return Err(Status::failed_precondition(format!(
            "{} reliable topic(s) would move without their stored messages: {}. {} Run again with --force to unload anyway.",
            node_bound.len(),
            node_bound.join(", "),
            NODE_BOUND_WARNING
        )));
    }

    // Only a full unload takes the broker out of service. Moving some namespaces away
    // must not leave it drained with the other topics still on it.
    if req.namespaces_include.is_empty() && req.namespaces_exclude.is_empty() {
        admin
            .resources
            .cluster
            .set_desired_state(&req.broker_id, DesiredState::Drained, "admin_unload")
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
    }

    let failed_topics = unload_topics(admin, &topics).await;
    let failed = failed_topics.len() as u32;
    let succeeded = total - failed;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "unload_broker",
        &req.broker_id,
        serde_json::json!({ "total": total, "succeeded": succeeded, "failed": failed }),
    )
    .await;
    Ok(Response::new(UnloadBrokerResponse {
        started: true,
        total,
        succeeded,
        failed,
        pending: 0,
        failed_topics,
        warnings,
    }))
}

/// A mistyped id must not create a state for a broker that does not exist.
async fn ensure_known_broker(admin: &DanubeAdminImpl, broker_id: &str) -> Result<(), Status> {
    if broker_id.is_empty() {
        return Err(Status::invalid_argument("broker_id must be provided"));
    }
    if !admin.resources.cluster.is_known_broker(broker_id).await {
        return Err(Status::not_found(format!(
            "broker {broker_id} is not part of this cluster"
        )));
    }
    Ok(())
}

async fn ensure_another_active_broker(
    admin: &DanubeAdminImpl,
    broker_id: &str,
) -> Result<(), Status> {
    let cluster = &admin.resources.cluster;
    for other in cluster.get_brokers().await {
        if other != broker_id && cluster.is_broker_active(&other).await {
            return Ok(());
        }
    }
    Err(Status::failed_precondition(
        "Cannot unload broker: no other active brokers available for reassignment.",
    ))
}

async fn topics_to_unload(admin: &DanubeAdminImpl, req: &UnloadBrokerRequest) -> Vec<String> {
    let in_any = |topic: &str, namespaces: &[String]| {
        namespaces
            .iter()
            .any(|ns| topic.starts_with(&format!("/{ns}/")))
    };
    let mut topics = admin
        .resources
        .cluster
        .get_topics_for_broker(&req.broker_id)
        .await;
    topics.retain(|t| {
        (req.namespaces_include.is_empty() || in_any(t, &req.namespaces_include))
            && !in_any(t, &req.namespaces_exclude)
    });
    topics
}

/// Request the unload of each topic. Returns the ones that could not be requested.
async fn unload_topics(admin: &DanubeAdminImpl, topics: &[String]) -> Vec<String> {
    let mut failed = Vec::new();
    for topic in topics {
        let unload = admin.broker_service.topic_cluster.post_unload_topic(topic);
        if let Err(e) = unload.await {
            failed.push(format!("{topic}: {e}"));
        }
    }
    failed
}
