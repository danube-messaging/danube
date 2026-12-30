//! `danube broker balance` and `danube broker rebalance`. Only the leader answers: the
//! other brokers send the client to it.

use danube_core::admin_proto::{
    BrokerLoadInfo, ClusterBalanceRequest, ClusterBalanceResponse, ProposedMove, RebalanceRequest,
    RebalanceResponse,
};
use tonic::{Request, Response, Status};
use tracing::info;

use crate::admin::{ClusterAdmin, DanubeAdminImpl};
use crate::broker_service::NODE_BOUND_WARNING;
use crate::danube_service::load_manager::{
    config::RebalancingConfig, imbalance::is_topic_blacklisted, view::ClusterView,
};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};

pub(super) async fn get_cluster_balance(
    admin: &DanubeAdminImpl,
    request: Request<ClusterBalanceRequest>,
) -> Result<Response<ClusterBalanceResponse>, Status> {
    let security_context = get_security_context(&request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    let load_manager = &admin.ensure_leader("cluster balance").await?.load_manager;

    let view = load_manager.view().await.map_err(cannot_read_cluster)?;
    let metrics = load_manager.imbalance(&view);
    let brokers: Vec<BrokerLoadInfo> = load_manager
        .rankings(&view)
        .into_iter()
        .map(|(broker_id, load)| BrokerLoadInfo {
            broker_id,
            load: load as f64,
            topic_count: view.topic_count(broker_id) as u32,
            is_overloaded: metrics.overloaded_brokers.contains(&broker_id),
            is_underloaded: metrics.underloaded_brokers.contains(&broker_id),
        })
        .collect();

    Ok(Response::new(ClusterBalanceResponse {
        coefficient_of_variation: metrics.coefficient_of_variation,
        mean_load: metrics.mean_load,
        max_load: metrics.max_load,
        min_load: metrics.min_load,
        std_deviation: metrics.std_deviation,
        broker_count: brokers.len() as u32,
        brokers,
        assignment_strategy: format!("{:?}", load_manager.current_config().assignment_strategy),
    }))
}

pub(super) async fn trigger_rebalance(
    admin: &DanubeAdminImpl,
    request: Request<RebalanceRequest>,
) -> Result<Response<RebalanceResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    let cluster = admin.ensure_leader("cluster rebalance").await?;
    let load_manager = &cluster.load_manager;

    // `enabled` is about automatic rebalancing only: a manual run ignores it.
    let config = load_manager.rebalancing_config();
    let view = load_manager.view().await.map_err(cannot_read_cluster)?;
    let metrics = load_manager.imbalance(&view);
    let node_bound = movable_node_bound_topics(admin, &view, &config).await;
    let warnings: Vec<String> = node_bound
        .iter()
        .map(|t| format!("{t}: stored messages stay on its broker if it moves (local storage)"))
        .collect();
    let respond = |moves_executed: u32, proposed_moves: Vec<ProposedMove>, message: String| {
        Ok(Response::new(RebalanceResponse {
            success: true,
            moves_executed,
            proposed_moves,
            error_message: message,
            warnings: warnings.clone(),
        }))
    };

    let threshold = config.aggressiveness.threshold();
    if !metrics.needs_rebalancing(threshold) {
        let cv = metrics.coefficient_of_variation;
        let message = format!("Cluster is balanced (CV: {cv:.3}, threshold: {threshold:.3})");
        return respond(0, vec![], message);
    }
    let Some(first_move) = load_manager.first_move(&view, &metrics, &config) else {
        let message = "No suitable topics found for rebalancing".to_string();
        return respond(0, vec![], message);
    };
    let proposed_moves = vec![ProposedMove {
        topic_name: first_move.topic_name,
        from_broker: first_move.from_broker,
        to_broker: first_move.to_broker,
        estimated_load: first_move.estimated_load,
        reason: format!("{:?}", first_move.reason),
    }];
    if req.dry_run {
        let message = "Dry run: rebalancing will continue until balanced".to_string();
        return respond(0, proposed_moves, message);
    }
    if !node_bound.is_empty() && !req.force {
        return Err(Status::failed_precondition(format!(
            "{} reliable topic(s) could move without their stored messages: {}. {} Run again with --force to rebalance anyway.",
            node_bound.len(),
            node_bound.join(", "),
            NODE_BOUND_WARNING
        )));
    }

    spawn_manual_run(cluster, config, req.max_moves)?;
    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "trigger_rebalance",
        "cluster",
        serde_json::json!({ "max_moves": req.max_moves }),
    )
    .await;
    let message = "Rebalancing started in background, will continue until balanced".to_string();
    respond(1, proposed_moves, message)
}

fn spawn_manual_run(
    cluster: &ClusterAdmin,
    config: RebalancingConfig,
    max_moves: Option<u32>,
) -> Result<(), Status> {
    let run = cluster.load_manager.start_manual_run().ok_or_else(|| {
        Status::failed_precondition("a rebalance is already running, wait until it finishes")
    })?;
    info!(?max_moves, "manual rebalance started");
    let load_manager = cluster.load_manager.clone();
    let leadership = cluster.leadership.clone();
    tokio::spawn(async move {
        let max_moves = max_moves.map(|m| m as usize);
        load_manager
            .run_manual(run, config, max_moves, || leadership.is_leader())
            .await
    });
    Ok(())
}

/// Reliable topics on local cluster storage that a rebalance could pick. They would leave
/// their stored messages behind.
async fn movable_node_bound_topics(
    admin: &DanubeAdminImpl,
    view: &ClusterView,
    config: &RebalancingConfig,
) -> Vec<String> {
    let movable: Vec<String> = view
        .topic_names()
        .filter(|t| !is_topic_blacklisted(t, &config.blacklist_topics))
        .map(str::to_string)
        .collect();
    admin.broker_service.node_bound_topics(&movable).await
}

fn cannot_read_cluster(error: anyhow::Error) -> Status {
    Status::internal(format!("cannot read the cluster state: {error}"))
}
