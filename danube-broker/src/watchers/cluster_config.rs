//! Applies `/cluster/config/*` changes on this broker.
//!
//! Cluster mode watches the whole prefix (storage, write buffer, WAL, load manager).
//! Standalone watches only `/cluster/config/storage`: the other settings are applied
//! by the admin command itself on a single node. The caller opens the watch before
//! its startup read of the config, so a change written in between is not missed.

use danube_core::metadata::{WatchEvent, WatchStream};
use futures::StreamExt;
use tracing::warn;

use crate::danube_service::{
    apply_stored_load_manager_config, apply_stored_wal_config, apply_stored_write_buffer_config,
    load_manager, storage_apply,
};

/// Standalone: applies `/cluster/config/storage` changes from `watch` (the other
/// settings are applied directly by the admin command on a single node).
pub(crate) fn spawn_storage_config_watcher(
    watch: std::result::Result<WatchStream, impl std::fmt::Display>,
    storage_applier: storage_apply::StorageConfigApplier,
) {
    let mut watch_stream = match watch {
        Ok(w) => w,
        Err(err) => {
            warn!(error = %err, "failed to watch /cluster/config/storage");
            return;
        }
    };
    tokio::spawn(async move {
        while let Some(result) = watch_stream.next().await {
            match result {
                Ok(WatchEvent::Put { key, value, .. }) => {
                    if key.as_slice() != b"/cluster/config/storage" {
                        continue;
                    }
                    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&value) {
                        storage_applier.submit(val);
                    }
                }
                Ok(WatchEvent::Delete { .. }) => {}
                Err(err) => warn!(error = %err, "cluster storage config watch error"),
            }
        }
    });
}

/// Applies `/cluster/config/*` changes from `watch`. The caller opens the watch before
/// its initial read of the config, so events written in between are buffered here and
/// applied in order after the read: none is missed, and the newest value wins.
pub(crate) fn spawn_cluster_config_watcher(
    watch: std::result::Result<WatchStream, impl std::fmt::Display>,
    storage_applier: storage_apply::StorageConfigApplier,
    storage_factory: danube_persistent_storage::StorageFactory,
    load_manager: load_manager::LoadManager,
) {
    match watch {
        Ok(mut watch_stream) => {
            tokio::spawn(async move {
                while let Some(result) = watch_stream.next().await {
                    match result {
                        Ok(WatchEvent::Put { key, value, .. }) => {
                            let Ok(key_str) = std::str::from_utf8(&key) else {
                                continue;
                            };
                            let Ok(val) = serde_json::from_slice::<serde_json::Value>(&value)
                            else {
                                continue;
                            };
                            match key_str {
                                "/cluster/config/storage" => {
                                    // Retried in the background; never blocks this loop.
                                    storage_applier.submit(val);
                                }
                                "/cluster/config/write_buffer" => {
                                    apply_stored_write_buffer_config(&storage_factory, &val).await;
                                }
                                "/cluster/config/wal" => {
                                    apply_stored_wal_config(&storage_factory, &val);
                                }
                                "/cluster/config/load_manager" => {
                                    apply_stored_load_manager_config(&load_manager, &val);
                                }
                                _ => {}
                            }
                        }
                        Ok(WatchEvent::Delete { .. }) => {}
                        Err(err) => {
                            warn!(error = %err, "cluster config watch error");
                        }
                    }
                }
            });
        }
        Err(err) => {
            warn!(error = %err, "failed to watch /cluster/config");
        }
    }
}

#[cfg(test)]
#[path = "cluster_config_test.rs"]
mod tests;
