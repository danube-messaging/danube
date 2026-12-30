use super::{spawn_cluster_config_watcher, spawn_storage_config_watcher};
use crate::danube_service::load_manager::LoadManager;
use crate::danube_service::storage_apply;
use crate::metadata_storage::MetadataStorage;
use danube_core::metadata::{MemoryStore, MetaOptions, MetadataStore};
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{StorageFactory, StorageFactoryConfig};
use std::sync::Arc;

/// Regression: the broker read `/cluster/config/storage` at startup but only started
/// watching it at the end of startup, after its ports were open. A storage change
/// written in between (`danube cluster storage ...` right after the brokers came up)
/// was never applied on that broker, which kept local storage and did not export.
/// A change written after the watch is opened, but before the watcher task runs,
/// must be applied.
#[tokio::test]
async fn change_written_before_the_watcher_runs_is_applied() {
    let tmp = tempfile::tempdir().unwrap();
    let mem = MemoryStore::new().await.unwrap();
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(
            WalConfig {
                dir: Some(tmp.path().join("wal")),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        Arc::new(mem.clone()),
    );
    assert!(!factory.has_shared_storage());

    let watch = mem.watch("/cluster/config").await;
    let shared_root = tmp.path().join("shared");
    mem.put(
        "/cluster/config/storage",
        serde_json::json!({ "mode": "shared_fs", "root": shared_root.to_string_lossy() }),
        MetaOptions::None,
    )
    .await
    .unwrap();

    let load_manager = LoadManager::new(
        1,
        MetadataStorage::InMemory(mem.clone()),
        Default::default(),
    );
    let applier = storage_apply::StorageConfigApplier::spawn(
        factory.clone(),
        storage_apply::StatusReporter::new(MetadataStorage::InMemory(mem.clone()), 1),
        storage_apply::Backoff::default(),
    );
    spawn_cluster_config_watcher(watch, applier, factory.clone(), load_manager);

    for _ in 0..100 {
        if factory.has_shared_storage() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("storage change written before the watcher started was not applied");
}

/// Regression: a standalone node reported `applied (local)` at startup and had no
/// watcher, so after `danube cluster storage shared-fs` its status kept saying
/// local until restart while the configuration said shared_fs.
#[tokio::test]
async fn standalone_status_follows_a_storage_change() {
    let tmp = tempfile::tempdir().unwrap();
    let mem = MemoryStore::new().await.unwrap();
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(
            WalConfig {
                dir: Some(tmp.path().join("wal")),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        Arc::new(mem.clone()),
    );
    let watch = mem.watch("/cluster/config/storage").await;
    let applier = storage_apply::StorageConfigApplier::spawn(
        factory.clone(),
        storage_apply::StatusReporter::new(MetadataStorage::InMemory(mem.clone()), 9),
        storage_apply::Backoff::default(),
    );
    applier.report_default().await;
    spawn_storage_config_watcher(watch, applier);

    let shared_root = tmp.path().join("shared");
    mem.put(
        "/cluster/config/storage",
        serde_json::json!({ "mode": "shared_fs", "root": shared_root.to_string_lossy() }),
        MetaOptions::None,
    )
    .await
    .unwrap();

    for _ in 0..100 {
        let st = mem
            .get("/cluster/storage_status/9", MetaOptions::None)
            .await
            .unwrap()
            .unwrap();
        if st["applied"] == true && st["desired"].as_str().unwrap().starts_with("shared_fs") {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("standalone status did not follow the storage change");
}
