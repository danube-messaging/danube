//! `cluster load-manager`: change the load manager settings.

use crate::admin::DanubeAdminImpl;
use crate::danube_service::load_manager::config::{LoadManagerConfig, Mode, Pace};
use crate::metadata_storage::MetadataStorage;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{ConfigureLoadManagerRequest, ConfigureLoadManagerResponse};
use danube_core::metadata::{MetaOptions, MetadataStore};
use tonic::{Request, Response, Status};

const CONFIG_PATH: &str = "/cluster/config/load_manager";
/// How often a change is tried again when others change the settings at the same time.
const MAX_TRIES: usize = 5;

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

    // The leader has every committed setting.
    let cluster = admin.ensure_leader("load manager configuration").await?;
    let current = cluster.load_manager.current_config();
    let cfg = change_stored(&admin.resources.store, current, &req).await?;
    cluster.load_manager.update_config(cfg.clone());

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

/// Change the stored settings and return the new ones. Another change at the same time is
/// never overwritten: this one is applied again on top of it. `unset` is used while nothing
/// usable is stored.
async fn change_stored(
    store: &MetadataStorage,
    unset: LoadManagerConfig,
    req: &ConfigureLoadManagerRequest,
) -> Result<LoadManagerConfig, Status> {
    for _ in 0..MAX_TRIES {
        let stored = store
            .get(CONFIG_PATH, MetaOptions::None)
            .await
            .map_err(cannot_store)?;
        let mut cfg = stored
            .clone()
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_else(|| unset.clone());
        change(&mut cfg, req).map_err(Status::invalid_argument)?;
        let new = serde_json::to_value(&cfg).map_err(cannot_store)?;
        let written = store.compare_and_swap(CONFIG_PATH, stored, new).await;
        if written.map_err(cannot_store)? {
            return Ok(cfg);
        }
    }
    Err(Status::aborted(
        "the load manager settings keep changing, try again",
    ))
}

fn cannot_store(error: impl std::fmt::Display) -> Status {
    Status::internal(format!("failed to persist {CONFIG_PATH}: {error}"))
}

/// Apply the fields that are set.
fn change(cfg: &mut LoadManagerConfig, req: &ConfigureLoadManagerRequest) -> Result<(), String> {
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
    for pin in &req.pin {
        if !cfg.pinned_topics.contains(pin) {
            cfg.pinned_topics.push(pin.clone());
        }
    }
    cfg.validate()
}

impl DanubeAdminImpl {
    /// Replace all settings (`danube apply`).
    pub(super) async fn apply_load_manager_config(
        &self,
        cfg: &LoadManagerConfig,
    ) -> Result<(), Status> {
        let value = serde_json::to_value(cfg).map_err(cannot_store)?;
        let cluster = &self.resources.cluster;
        cluster
            .create(CONFIG_PATH, value)
            .await
            .map_err(cannot_store)?;
        if let Some(ref cluster) = self.cluster {
            cluster.load_manager.update_config(cfg.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "load_manager_test.rs"]
mod tests;
