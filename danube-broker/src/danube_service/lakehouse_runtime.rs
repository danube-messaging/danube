//! Starts and stops the lakehouse export on this node: the embedded runtime when
//! `DANUBE_LAKEHOUSE_CONFIG` is set, otherwise the supervisor that follows the
//! cluster lakehouse settings in Raft. Without the `lakehouse` feature these are
//! no-ops.

#[cfg(feature = "lakehouse")]
use anyhow::Context;
use anyhow::Result;
use std::sync::Arc;
use tracing::warn;
#[cfg(feature = "lakehouse")]
use tracing::{debug, info};

use crate::{
    broker_service::BrokerService,
    cli::up::{BrokerMode, NodeRole},
    metadata_storage::MetadataStorage,
};

#[cfg(feature = "lakehouse")]
pub(super) async fn start_lakehouse_runtime_if_enabled(
    node_role: NodeRole,
) -> Result<Option<danube_iceberg::LakehouseRuntime>> {
    start_lakehouse_runtime(node_role, std::env::var("DANUBE_LAKEHOUSE_CONFIG").ok()).await
}

/// Starts the lakehouse runtime when `config_path` is set. Without a config no
/// runtime (and no thread) is created, whatever the role.
#[cfg(feature = "lakehouse")]
pub(super) async fn start_lakehouse_runtime(
    node_role: NodeRole,
    config_path: Option<String>,
) -> Result<Option<danube_iceberg::LakehouseRuntime>> {
    if node_role == NodeRole::Broker {
        debug!("skipping embedded lakehouse runtime (--role broker)");
        return Ok(None);
    }

    let Some(path) = config_path
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
    else {
        if node_role == NodeRole::Lakehouse {
            warn!("--role lakehouse without DANUBE_LAKEHOUSE_CONFIG: no lakehouse export will run");
        } else {
            debug!("lakehouse export not configured (DANUBE_LAKEHOUSE_CONFIG unset)");
        }
        return Ok(None);
    };

    let cfg = danube_iceberg::config::Config::load(&path)
        .with_context(|| format!("failed to load lakehouse config '{}'", path))?;
    let runtime = danube_iceberg::LakehouseRuntime::start(cfg)
        .await
        .context("failed to start embedded LakehouseRuntime")?;
    info!(config = %path, role = ?node_role, "embedded lakehouse runtime started");
    Ok(Some(runtime))
}

#[cfg(not(feature = "lakehouse"))]
pub(super) async fn start_lakehouse_runtime_if_enabled(node_role: NodeRole) -> Result<Option<()>> {
    if node_role == NodeRole::Lakehouse {
        warn!(
            "--role lakehouse requested, but danube-broker was compiled without the 'lakehouse' feature"
        );
    }
    Ok(None)
}

/// Starts cluster-managed lakehouse export (settings in Raft, owned topics only).
/// Not on edge nodes, `--role broker` nodes, or when a YAML pipeline is running.
#[cfg(feature = "lakehouse")]
pub(super) fn start_lakehouse_supervisor(
    mode: BrokerMode,
    node_role: NodeRole,
    yaml_runtime_running: bool,
    broker: Arc<BrokerService>,
    meta_store: MetadataStorage,
) -> Option<crate::lakehouse::supervisor::LakehouseSupervisor> {
    if mode == BrokerMode::Edge || node_role != NodeRole::All {
        return None;
    }
    if yaml_runtime_running {
        info!(
            "DANUBE_LAKEHOUSE_CONFIG is set: cluster lakehouse settings are ignored on this node"
        );
        return None;
    }
    Some(crate::lakehouse::supervisor::LakehouseSupervisor::spawn(
        broker, meta_store,
    ))
}

#[cfg(not(feature = "lakehouse"))]
pub(super) fn start_lakehouse_supervisor(
    _mode: BrokerMode,
    _node_role: NodeRole,
    _yaml_runtime_running: bool,
    _broker: Arc<BrokerService>,
    _meta_store: MetadataStorage,
) -> Option<()> {
    None
}

#[cfg(feature = "lakehouse")]
pub(super) async fn shutdown_lakehouse_supervisor(
    supervisor: Option<crate::lakehouse::supervisor::LakehouseSupervisor>,
) {
    if let Some(s) = supervisor {
        s.shutdown().await;
    }
}

#[cfg(not(feature = "lakehouse"))]
pub(super) async fn shutdown_lakehouse_supervisor(_supervisor: Option<()>) {}

#[cfg(feature = "lakehouse")]
pub(super) async fn shutdown_lakehouse_runtime(runtime: Option<danube_iceberg::LakehouseRuntime>) {
    if let Some(rt) = runtime {
        rt.shutdown().await;
    }
}

#[cfg(not(feature = "lakehouse"))]
pub(super) async fn shutdown_lakehouse_runtime(_runtime: Option<()>) {}

#[cfg(all(test, feature = "lakehouse"))]
#[path = "lakehouse_runtime_test.rs"]
mod tests;
