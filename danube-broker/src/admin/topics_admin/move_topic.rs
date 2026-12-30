//! `danube topic move`: move a topic to a chosen broker. Only the leader answers.

use std::time::Duration;

use danube_core::admin_proto::{MoveTopicRequest, MoveTopicResponse};
use tonic::{Request, Response, Status};

use crate::admin::DanubeAdminImpl;
use crate::broker_service::NODE_BOUND_WARNING;
use crate::danube_service::load_manager::config::Mode;
use crate::resources::cluster::{BrokerState, DesiredState};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};

/// How long to wait for the handover before the answer. Below the request timeout of
/// the CLI.
const WAIT_FOR_MOVE: Duration = Duration::from_secs(3);

pub(super) async fn move_topic(
    admin: &DanubeAdminImpl,
    request: Request<MoveTopicRequest>,
) -> Result<Response<MoveTopicResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    let topic = format!("/{}", req.name.trim_start_matches('/'));
    enforce_authorization(
        &security_context,
        &Resource::Topic(topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;
    let load_manager = &admin.ensure_leader("topic move").await?.load_manager;

    ensure_movable_name(admin, &topic).await?;
    ensure_takes_topics(admin, req.to_broker).await?;
    let to = req.to_broker;
    let from = load_manager.topic_owner(&topic).await.ok_or_else(|| {
        Status::failed_precondition(format!(
            "{topic} is between two brokers right now. Try again in a moment"
        ))
    })?;
    let mut response = MoveTopicResponse {
        from_broker: from,
        ..Default::default()
    };
    if from == to {
        response.done = true;
        response.message = format!("{topic} is already on broker {to}");
        return Ok(Response::new(response));
    }

    let node_bound = admin
        .broker_service
        .node_bound_topics(&[topic.clone()])
        .await;
    if !node_bound.is_empty() {
        if !req.force && !req.dry_run {
            return Err(Status::failed_precondition(format!(
                "Moving {topic} would leave its stored messages on broker {from}. {NODE_BOUND_WARNING} Run again with --force to move it anyway."
            )));
        }
        response.warnings.push(format!(
            "the stored messages of {topic} stay on broker {from} (local storage)"
        ));
    }
    if req.dry_run {
        response.message = format!("{topic} can move from broker {from} to broker {to}");
        return Ok(Response::new(response));
    }

    let resources = &admin.resources;
    let _ = crate::audit::snapshot_topic_cursors(
        &resources.topic,
        &resources.store,
        &topic,
        "before_move_topic",
    )
    .await;
    let owner = load_manager
        .move_topic(&topic, from, to, WAIT_FOR_MOVE)
        .await
        .map_err(|e| Status::internal(format!("cannot move {topic}: {e}")))?
        .map_err(|reason| Status::failed_precondition(format!("{topic} did not move: {reason}")))?;
    let _ = crate::audit::record_audit_event(
        &resources.store,
        security_context.principal.principal_name(),
        "move_topic",
        &topic,
        serde_json::json!({ "from": from, "to": to }),
    )
    .await;

    response.done = owner == Some(to);
    response.message = match owner {
        Some(owner) if owner == to => format!("{topic} moved from broker {from} to broker {to}"),
        Some(owner) => format!("broker {to} left meanwhile, {topic} is now on broker {owner}"),
        None => format!("{topic} is moving from broker {from} to broker {to}"),
    };
    let config = load_manager.current_config();
    if config.mode == Mode::Auto && !config.is_pinned(&topic) {
        response.warnings.push(format!(
            "mode auto may move it again later. To keep it there: danube cluster load-manager --pin {topic}"
        ));
    }
    Ok(Response::new(response))
}

/// The topic exists and has messages of its own. The base name of a partitioned topic
/// has none: its partitions move one by one.
async fn ensure_movable_name(admin: &DanubeAdminImpl, topic: &str) -> Result<(), Status> {
    let Err(error) = admin.ensure_topic_exists(topic, false).await else {
        return Ok(());
    };
    if admin.ensure_topic_exists(topic, true).await.is_ok() {
        return Err(Status::invalid_argument(format!(
            "{topic} is partitioned. Move one of its partitions, for example {topic}-part-0"
        )));
    }
    Err(error)
}

async fn ensure_takes_topics(admin: &DanubeAdminImpl, broker_id: u64) -> Result<(), Status> {
    let cluster = &admin.resources.cluster;
    let id = broker_id.to_string();
    if cluster.get_broker_register_info(&id).await.is_none() {
        return Err(if cluster.is_known_broker(&id).await {
            Status::failed_precondition(format!("broker {id} is offline"))
        } else {
            Status::not_found(format!("broker {id} is not part of this cluster"))
        });
    }
    match refusal(&cluster.broker_state(&id).await) {
        Some(reason) => Err(Status::failed_precondition(format!("broker {id} {reason}"))),
        None => Ok(()),
    }
}

/// Why a broker in this state takes no topics.
fn refusal(state: &BrokerState) -> Option<&'static str> {
    if state.lakehouse {
        Some("runs with --role lakehouse and never serves topics")
    } else if state.stopping {
        Some("is stopping")
    } else if state.desired == DesiredState::Drained {
        Some("is drained. Bring it back first with `danube broker activate`")
    } else {
        None
    }
}

#[cfg(test)]
#[path = "move_topic_test.rs"]
mod tests;
