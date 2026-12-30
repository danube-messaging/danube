//! `cluster load-manager`: change the load manager settings.

use crate::admin::DanubeAdminImpl;
use crate::danube_service::load_manager::config::{LoadManagerConfig, Mode, Pace};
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

    change(&mut cfg, req).map_err(Status::invalid_argument)?;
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
        message: format!("Updated: {}", cfg.summary()),
    }))
}

/// Apply the fields that are set.
fn change(cfg: &mut LoadManagerConfig, req: ConfigureLoadManagerRequest) -> Result<(), String> {
    if let Some(mode) = &req.mode {
        cfg.mode = Mode::from_name(mode)?;
    }
    if let Some(pace) = &req.pace {
        cfg.pace = Pace::from_name(pace)?;
    }
    if let Some(delay) = req.failover_delay_seconds {
        cfg.failover_delay_seconds = delay;
    }
    if let Some(unknown) = req.unpin.iter().find(|p| !cfg.pinned_topics.contains(p)) {
        return Err(format!("{unknown} is not pinned"));
    }
    cfg.pinned_topics.retain(|p| !req.unpin.contains(p));
    for pin in req.pin {
        if !cfg.pinned_topics.contains(&pin) {
            cfg.pinned_topics.push(pin);
        }
    }
    cfg.validate()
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

#[cfg(test)]
#[path = "load_manager_test.rs"]
mod tests;
