//! `cluster load-manager`: the assignment strategy and rebalancing settings.

use crate::admin::DanubeAdminImpl;
use crate::danube_service::load_manager::config::{
    AssignmentStrategy, LoadManagerConfig, RebalancingAggressiveness,
};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{ConfigureLoadManagerRequest, ConfigureLoadManagerResponse};
use tonic::{Request, Response, Status};

pub(super) async fn configure_load_manager(
    admin: &DanubeAdminImpl,
    request: Request<ConfigureLoadManagerRequest>,
) -> Result<Response<ConfigureLoadManagerResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("load manager configuration is only available in cluster mode")
    })?;

    let mut cfg = cluster.load_manager.current_config();

    if let Some(ref strategy_str) = req.assignment_strategy {
        cfg.assignment_strategy =
            AssignmentStrategy::from_str_name(strategy_str).map_err(Status::invalid_argument)?;
    }
    if let Some(interval) = req.load_report_interval_seconds {
        if interval == 0 {
            return Err(Status::invalid_argument(
                "load_report_interval_seconds must be greater than 0",
            ));
        }
        cfg.load_report_interval_seconds = interval;
    }
    if let Some(enabled) = req.rebalancing_enabled {
        cfg.rebalancing.enabled = enabled;
    }
    if let Some(ref profile_str) = req.rebalancing_profile {
        let agg = RebalancingAggressiveness::from_str_name(profile_str)
            .map_err(Status::invalid_argument)?;
        cfg.rebalancing.apply_profile(agg);
    }
    if let Some(interval) = req.check_interval_seconds {
        if interval == 0 {
            return Err(Status::invalid_argument(
                "check_interval_seconds must be greater than 0",
            ));
        }
        cfg.rebalancing.check_interval_seconds = interval;
    }
    if let Some(max_moves) = req.max_moves_per_hour {
        cfg.rebalancing.max_moves_per_hour = max_moves as usize;
    }
    if let Some(cooldown) = req.cooldown_seconds {
        cfg.rebalancing.cooldown_seconds = cooldown;
    }
    if let Some(min_brokers) = req.min_brokers_for_rebalance {
        cfg.rebalancing.min_brokers_for_rebalance = min_brokers as usize;
    }
    if let Some(min_age) = req.min_topic_age_seconds {
        cfg.rebalancing.min_topic_age_seconds = min_age;
    }
    if req.replace_blacklist || !req.blacklist_topics.is_empty() {
        cfg.rebalancing.blacklist_topics = req.blacklist_topics.clone();
    }
    if let Some(delay) = req.failover_delay_seconds {
        cfg.failover_delay_seconds = delay;
    }

    admin.apply_load_manager_config(&cfg).await?;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "configure_load_manager",
        "cluster",
        serde_json::to_value(&cfg).unwrap_or_default(),
    )
    .await;

    Ok(Response::new(ConfigureLoadManagerResponse {
        success: true,
        message: format!(
            "Updated LoadManager (strategy={:?}, rebalancing={}, profile={:?})",
            cfg.assignment_strategy, cfg.rebalancing.enabled, cfg.rebalancing.aggressiveness
        ),
    }))
}

impl DanubeAdminImpl {
    pub(super) async fn apply_load_manager_config(
        &self,
        cfg: &LoadManagerConfig,
    ) -> Result<(), Status> {
        if let Some(ref cluster) = self.cluster {
            cluster.load_manager.update_config(cfg.clone());
        }
        let stored_doc = serde_json::to_value(cfg).map_err(|e| {
            Status::internal(format!("failed to serialize load_manager config: {}", e))
        })?;
        self.resources
            .cluster
            .create("/cluster/config/load_manager", stored_doc)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "failed to persist /cluster/config/load_manager: {}",
                    e
                ))
            })?;
        Ok(())
    }
}
