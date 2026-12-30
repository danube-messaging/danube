//! `danube broker balance` and `danube broker rebalance`. Only the leader answers: the
//! other brokers send the client to it.

use danube_core::admin_proto::{
    BrokerLoadInfo, CancelRebalanceRequest, CancelRebalanceResponse, ClusterBalanceRequest,
    ClusterBalanceResponse, ProposedMove, RebalanceRequest, RebalanceResponse,
    RebalanceStatusRequest, RebalanceStatusResponse, TopicLoadInfo,
};
use tonic::{Request, Response, Status};
use tracing::info;

use super::advice::Analysis;
use crate::admin::{ClusterAdmin, DanubeAdminImpl};
use crate::danube_service::load_manager::{
    balance::Balance,
    executor::Trigger,
    planner::{Plan, PlannedMove},
    view::{BrokerView, IDLE_TOPIC_COST},
};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};

/// How many of its busy topics are shown per broker.
const TOP_TOPICS: usize = 3;

pub(super) async fn get_cluster_balance(
    admin: &DanubeAdminImpl,
    request: Request<ClusterBalanceRequest>,
) -> Result<Response<ClusterBalanceResponse>, Status> {
    authorize(admin, &request).await?;
    let load_manager = &admin.ensure_leader("cluster balance").await?.load_manager;

    let config = load_manager.current_config();
    let view = load_manager.view().await.map_err(cannot_read_cluster)?;
    let analysis = Analysis::of(load_manager, &config, &view, usize::MAX, false).await;
    let mut brokers: Vec<BrokerLoadInfo> = view
        .brokers
        .iter()
        .map(|(id, broker)| broker_load(*id, broker, &analysis.balance))
        .collect();
    brokers.sort_by(|a, b| b.load.total_cmp(&a.load));

    let active = view.active_brokers().len();
    let run = load_manager.run_status();
    Ok(Response::new(ClusterBalanceResponse {
        broker_count: brokers.len() as u32,
        brokers,
        advice: analysis.advice(config.mode, active, run.as_ref()),
        mode: config.mode.name().to_string(),
        pace: config.pace.name().to_string(),
        ..analysis.statistics()
    }))
}

fn broker_load(broker_id: u64, broker: &BrokerView, balance: &Balance) -> BrokerLoadInfo {
    let mut busy: Vec<_> = broker.topics.iter().collect();
    busy.retain(|t| t.cost > IDLE_TOPIC_COST);
    busy.sort_by(|a, b| b.cost.total_cmp(&a.cost));
    BrokerLoadInfo {
        broker_id,
        load: broker.cost(),
        topic_count: broker.topics.len() as u32,
        is_overloaded: balance.overloaded.contains(&broker_id),
        is_underloaded: balance.underloaded.contains(&broker_id),
        status: broker.state.status(!broker.topics.is_empty()).to_string(),
        reporting: broker.reporting,
        cpu_percent: broker.resources.map(|r| r.cpu_percent),
        memory_percent: broker.resources.map(|r| r.memory_percent),
        top_topics: busy
            .iter()
            .take(TOP_TOPICS)
            .map(|t| TopicLoadInfo {
                topic_name: t.name.clone(),
                load: t.cost,
            })
            .collect(),
    }
}

/// Plan, then run the plan in the background unless this is a dry run.
pub(super) async fn trigger_rebalance(
    admin: &DanubeAdminImpl,
    request: Request<RebalanceRequest>,
) -> Result<Response<RebalanceResponse>, Status> {
    let actor = authorize(admin, &request).await?;
    let req = request.into_inner();
    let cluster = admin.ensure_leader("cluster rebalance").await?;
    let load_manager = &cluster.load_manager;

    // The mode is about automatic rebalancing only: a manual run ignores it.
    let config = load_manager.current_config();
    let view = load_manager.view().await.map_err(cannot_read_cluster)?;
    let max_moves = req.max_moves.map_or(usize::MAX, |max| max as usize);
    let Analysis {
        balance: before,
        plan,
        warnings,
    } = Analysis::of(load_manager, &config, &view, max_moves, req.force).await;

    let message = match (plan.moves.is_empty(), before.is_even()) {
        (true, true) => "Cluster is balanced",
        (true, false) => "The cluster is not balanced, but no topic can move",
        (false, _) if req.dry_run => "Dry run, nothing has moved",
        (false, _) => "Rebalance started",
    };
    let started = !req.dry_run && !plan.moves.is_empty();
    let response = RebalanceResponse {
        started,
        proposed_moves: plan.moves.iter().map(proposed_move).collect(),
        message: message.to_string(),
        warnings,
        variation_before: before.coefficient_of_variation,
        variation_after: plan.variation_after,
    };
    if started {
        start_manual_run(admin, cluster, plan, &actor).await?;
    }
    Ok(Response::new(response))
}

pub(super) async fn get_rebalance_status(
    admin: &DanubeAdminImpl,
    request: Request<RebalanceStatusRequest>,
) -> Result<Response<RebalanceStatusResponse>, Status> {
    authorize(admin, &request).await?;
    let cluster = admin.ensure_leader("rebalance status").await?;
    let Some(status) = cluster.load_manager.run_status() else {
        return Ok(Response::new(RebalanceStatusResponse {
            message: "No rebalance has run since this broker became the leader".to_string(),
            ..Default::default()
        }));
    };
    Ok(Response::new(RebalanceStatusResponse {
        running: status.is_running(),
        trigger: status.trigger.name().to_string(),
        planned: status.planned as u32,
        in_progress: status.in_progress as u32,
        moved: status.moved as u32,
        skipped: status.skipped as u32,
        started_at: status.started_at,
        finished_at: status.finished_at,
        message: status.message,
    }))
}

pub(super) async fn cancel_rebalance(
    admin: &DanubeAdminImpl,
    request: Request<CancelRebalanceRequest>,
) -> Result<Response<CancelRebalanceResponse>, Status> {
    let actor = authorize(admin, &request).await?;
    let cluster = admin.ensure_leader("rebalance cancel").await?;
    let cancelled = cluster.load_manager.cancel_run();
    if cancelled {
        audit(admin, &actor, "rebalance_cancelled", serde_json::json!({})).await;
    }
    Ok(Response::new(CancelRebalanceResponse { cancelled }))
}

async fn start_manual_run(
    admin: &DanubeAdminImpl,
    cluster: &ClusterAdmin,
    plan: Plan,
    actor: &str,
) -> Result<(), Status> {
    let planned = plan.moves.len();
    let load_manager = cluster.load_manager.clone();
    let run = load_manager
        .start_run(Trigger::Manual, plan.moves)
        .ok_or_else(|| {
            Status::failed_precondition(
                "a rebalance is already running, see `danube broker rebalance status`",
            )
        })?;
    info!(planned, "manual rebalance started");
    let details = serde_json::json!({ "planned": planned, "trigger": "manual" });
    audit(admin, actor, "rebalance_started", details).await;

    let leadership = cluster.leadership.clone();
    let pace = load_manager.current_config().pace;
    tokio::spawn(async move {
        let status = load_manager
            .execute(run, pace, || leadership.is_leader())
            .await;
        load_manager.audit_run_end(status).await;
    });
    Ok(())
}

/// Returns the name of the caller.
async fn authorize<T>(admin: &DanubeAdminImpl, request: &Request<T>) -> Result<String, Status> {
    let security_context = get_security_context(request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    Ok(security_context.principal.principal_name().to_string())
}

async fn audit(admin: &DanubeAdminImpl, actor: &str, action: &str, details: serde_json::Value) {
    let store = &admin.resources.store;
    let _ = crate::audit::record_audit_event(store, actor, action, "cluster", details).await;
}

fn proposed_move(mv: &PlannedMove) -> ProposedMove {
    ProposedMove {
        topic_name: mv.topic.clone(),
        from_broker: mv.from,
        to_broker: mv.to,
        estimated_load: mv.cost,
    }
}

fn cannot_read_cluster(error: anyhow::Error) -> Status {
    Status::internal(format!("cannot read the cluster state: {error}"))
}
