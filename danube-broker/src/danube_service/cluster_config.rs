//! Cluster-wide runtime settings stored under `/cluster/config/` (storage, write
//! buffer, WAL and retention, load manager): their stored shape, and how this
//! broker applies them at startup. Later changes arrive through
//! `watchers::cluster_config`.

use danube_core::metadata::{MetaOptions, MetadataStore};
use tracing::{info, warn};

use super::{load_manager, storage_apply, DanubeService};

impl DanubeService {
    /// Applies `/cluster/config/storage` on this broker, retrying failures, and
    /// publishes its state at `/cluster/storage_status/{broker_id}`.
    pub(super) fn storage_applier(&self) -> storage_apply::StorageConfigApplier {
        storage_apply::StorageConfigApplier::spawn(
            self.broker.storage_factory().clone(),
            storage_apply::StatusReporter::new(self.meta_store.clone(), self.broker_id),
            storage_apply::Backoff::default(),
        )
    }

    pub(super) async fn reconcile_cluster_config(
        &self,
        load_manager: Option<&load_manager::LoadManager>,
        storage_applier: &storage_apply::StorageConfigApplier,
    ) {
        let storage_factory = self.broker.storage_factory();

        match self
            .meta_store
            .get("/cluster/config/storage", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => storage_applier.apply_now(val).await,
            Ok(None) => storage_applier.report_default().await,
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/storage on startup");
            }
        }

        match self
            .meta_store
            .get("/cluster/config/write_buffer", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => apply_stored_write_buffer_config(&storage_factory, &val).await,
            Ok(None) => {}
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/write_buffer on startup");
            }
        }

        match self
            .meta_store
            .get("/cluster/config/wal", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => apply_stored_wal_config(&storage_factory, &val),
            Ok(None) => {}
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/wal on startup");
            }
        }

        if let Some(lm) = load_manager {
            match self
                .meta_store
                .get("/cluster/config/load_manager", MetaOptions::None)
                .await
            {
                Ok(Some(val)) => apply_stored_load_manager_config(lm, &val),
                Ok(None) => {}
                Err(err) => {
                    warn!(error = %err, "failed to read /cluster/config/load_manager on startup");
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ClusterWriteBufferSpec {
    #[serde(default)]
    pub(crate) enabled: bool,
    #[serde(default)]
    pub(crate) endpoints: Vec<String>,
    #[serde(default)]
    pub(crate) profile: Option<String>,
    #[serde(default)]
    pub(crate) wait_replicas: Option<u32>,
    #[serde(default)]
    pub(crate) wait_timeout_ms: Option<u64>,
    #[serde(default)]
    pub(crate) on_wait_timeout: Option<String>,
    #[serde(default)]
    pub(crate) max_cached_closed_segments: Option<u32>,
}

impl ClusterWriteBufferSpec {
    pub(crate) fn apply_profile(&mut self, profile: &str) -> Result<(), String> {
        match profile.trim().to_ascii_lowercase().as_str() {
            "ha" => {
                self.profile = Some("ha".to_string());
                self.wait_replicas = Some(1);
                self.wait_timeout_ms = Some(100);
                self.on_wait_timeout = Some("fail".to_string());
                self.max_cached_closed_segments = Some(10);
                Ok(())
            }
            "dev" => {
                self.profile = Some("dev".to_string());
                self.wait_replicas = Some(0);
                self.wait_timeout_ms = Some(50);
                self.on_wait_timeout = Some("ack".to_string());
                self.max_cached_closed_segments = Some(2);
                Ok(())
            }
            other => Err(format!(
                "invalid write_buffer profile '{}'; expected 'ha' or 'dev'",
                other
            )),
        }
    }

    pub(crate) fn to_write_buffer_config(
        &self,
    ) -> Result<Option<danube_persistent_storage::valkey::config::WriteBufferConfig>, String> {
        if !self.enabled {
            return Ok(None);
        }
        if self.endpoints.is_empty() {
            return Err("write_buffer enabled requires at least one endpoint".to_string());
        }
        let defaults = danube_persistent_storage::valkey::config::WriteBufferConfig::default();
        let on_wait_timeout = match self.on_wait_timeout.as_deref() {
            Some(s) => match s.trim().to_ascii_lowercase().as_str() {
                "ack" | "fallback" | "fallback_local_only" => {
                    danube_persistent_storage::valkey::config::WaitTimeoutPolicy::Ack
                }
                "fail" | "reject" => {
                    danube_persistent_storage::valkey::config::WaitTimeoutPolicy::Fail
                }
                other => {
                    return Err(format!(
                        "invalid on_wait_timeout '{}'; expected 'fail' or 'ack'",
                        other
                    ));
                }
            },
            None => defaults.on_wait_timeout,
        };
        Ok(Some(
            danube_persistent_storage::valkey::config::WriteBufferConfig {
                endpoints: self.endpoints.clone(),
                wait_replicas: self.wait_replicas.unwrap_or(defaults.wait_replicas),
                wait_timeout_ms: self.wait_timeout_ms.unwrap_or(defaults.wait_timeout_ms),
                on_wait_timeout,
                max_cached_closed_segments: self
                    .max_cached_closed_segments
                    .unwrap_or(defaults.max_cached_closed_segments),
            },
        ))
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ClusterWalRetentionSpec {
    #[serde(default)]
    pub(crate) retention_time_minutes: Option<u64>,
    #[serde(default)]
    pub(crate) retention_size_mb: Option<u64>,
    #[serde(default)]
    pub(crate) check_interval_minutes: Option<u64>,
    #[serde(default)]
    pub(crate) rotate_max_bytes: Option<u64>,
    #[serde(default)]
    pub(crate) rotate_max_hours: Option<u64>,
    #[serde(default)]
    pub(crate) cache_capacity: Option<usize>,
    #[serde(default)]
    pub(crate) flush_interval_ms: Option<u64>,
    #[serde(default)]
    pub(crate) flush_max_batch_bytes: Option<usize>,
}

impl ClusterWalRetentionSpec {
    pub(crate) fn apply_to_factory(
        &self,
        storage_factory: &danube_persistent_storage::StorageFactory,
    ) {
        let mut wal = storage_factory.current_wal_config();
        if let Some(cap) = self.cache_capacity {
            wal.cache_capacity = Some(cap);
        }
        if let Some(ms) = self.flush_interval_ms {
            wal.flush_interval_ms = Some(ms);
        }
        if let Some(bytes) = self.flush_max_batch_bytes {
            wal.flush_max_batch_bytes = Some(bytes);
        }
        if let Some(bytes) = self.rotate_max_bytes {
            wal.rotate_max_bytes = Some(bytes);
        }
        if let Some(hours) = self.rotate_max_hours {
            wal.rotate_max_seconds = Some(hours.saturating_mul(3600));
        }

        let has_retention = self.retention_time_minutes.is_some()
            || self.retention_size_mb.is_some()
            || self.check_interval_minutes.is_some();
        let retention = if has_retention {
            Some(Some(danube_persistent_storage::RetentionConfig {
                check_interval_minutes: self.check_interval_minutes.unwrap_or(5),
                time_minutes: self.retention_time_minutes,
                size_mb: self.retention_size_mb,
            }))
        } else {
            Some(None)
        };

        storage_factory.configure_wal_and_retention(Some(wal), retention);
    }
}

pub(crate) async fn apply_stored_write_buffer_config(
    storage_factory: &danube_persistent_storage::StorageFactory,
    val: &serde_json::Value,
) {
    let spec: ClusterWriteBufferSpec = match serde_json::from_value(val.clone()) {
        Ok(s) => s,
        Err(err) => {
            warn!(error = %err, "failed to parse /cluster/config/write_buffer");
            return;
        }
    };
    let wb_cfg = match spec.to_write_buffer_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            warn!(error = %err, "invalid /cluster/config/write_buffer");
            return;
        }
    };
    if let Err(err) = storage_factory.configure_write_buffer(wb_cfg).await {
        warn!(error = %err, "failed to apply cluster write_buffer config");
    } else {
        info!(
            enabled = spec.enabled,
            "reconciled cluster write_buffer configuration"
        );
    }
}

pub(crate) fn apply_stored_wal_config(
    storage_factory: &danube_persistent_storage::StorageFactory,
    val: &serde_json::Value,
) {
    let spec: ClusterWalRetentionSpec = match serde_json::from_value(val.clone()) {
        Ok(s) => s,
        Err(err) => {
            warn!(error = %err, "failed to parse /cluster/config/wal");
            return;
        }
    };
    spec.apply_to_factory(storage_factory);
    info!("reconciled cluster WAL and retention configuration");
}

pub(crate) fn apply_stored_load_manager_config(
    load_manager: &load_manager::LoadManager,
    val: &serde_json::Value,
) {
    let cfg: load_manager::config::LoadManagerConfig = match serde_json::from_value(val.clone()) {
        Ok(c) => c,
        Err(err) => {
            warn!(
                error = %err,
                "the stored load manager settings are not usable, set them again with \
                 `danube cluster load-manager`"
            );
            return;
        }
    };
    load_manager.update_config(cfg.clone());
    info!(
        mode = cfg.mode.name(),
        pace = cfg.pace.name(),
        "reconciled cluster load_manager configuration"
    );
}
