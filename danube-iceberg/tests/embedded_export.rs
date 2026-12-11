//! # Embedded (cluster-managed) export
//!
//! The broker creates a runtime with `LakehouseRuntime::new_embedded`, passing its
//! own `StorageFactory`, and calls `reconcile` with the settings from Raft and the
//! topics it owns. This test drives that path end to end with a shared-filesystem
//! storage factory: a sealed segment starting at offset 0 is listed and read
//! through the factory, exported to Parquet, and the checkpoint advances. Then the
//! topic is dropped from the targets and its worker stops.

mod common;

use danube_core::metadata::{MemoryStore, MetadataStore};
use danube_iceberg::config::{CatalogConfig, CompactionConfig, Partitioning, StorageConfig};
use danube_iceberg::{ExportSettings, ExportTarget, LakehouseRuntime};
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{
    SegmentDescriptor, StorageFactory, StorageFactoryConfig, StorageMetadata,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const METADATA_ROOT: &str = "/danube";

async fn seed_segment(meta: Arc<dyn MetadataStore>, shared_root: &Path, count: u64) {
    let messages: Vec<_> = (0..count)
        .map(|i| common::make_test_message(i, format!("msg-{i}").as_bytes()))
        .collect();
    let bytes = common::build_segment_from_messages(&messages);
    let segment_id = "data-0-test.dnb1".to_string();

    let dir = shared_root.join("storage/topics/default/events/segments");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(&segment_id), &bytes).unwrap();

    let desc = SegmentDescriptor {
        segment_id,
        start_offset: 0,
        end_offset: count - 1,
        size: bytes.len() as u64,
        etag: None,
        created_at: 1,
        completed: true,
        offset_index: None,
        ref_count: 1,
        object_topic: None,
        max_valid_offset: None,
    };
    StorageMetadata::new(meta, METADATA_ROOT.to_string())
        .put_segment_descriptor("default/events", &format!("{:020}", 0), &desc)
        .await
        .unwrap();
}

fn settings(output_root: &Path) -> ExportSettings {
    ExportSettings {
        catalog: CatalogConfig::default(), // type: none (Parquet only)
        storage: StorageConfig {
            backend: "fs".to_string(),
            root: output_root.to_string_lossy().into_owned(),
            output_prefix: "iceberg".to_string(),
            options: Default::default(),
        },
        compaction: CompactionConfig {
            target_parquet_size_mb: 64,
            max_flush_interval_seconds: 1,
        },
        poll_interval_seconds: 1,
        partition: Partitioning::Day,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn embedded_runtime_exports_owned_topic_and_stops_when_dropped() {
    let shared = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let meta: Arc<dyn MetadataStore> = Arc::new(MemoryStore::new().await.unwrap());

    seed_segment(meta.clone(), shared.path(), 5).await;

    let factory = StorageFactory::new(
        StorageFactoryConfig::shared_fs(
            WalConfig::default(),
            METADATA_ROOT,
            shared.path().to_string_lossy().into_owned(),
            None,
        ),
        meta,
    );
    // Envelope mode (no schema ids) never calls the broker; the client stays unused.
    let client = danube_client::DanubeClient::builder()
        .service_url("http://127.0.0.1:1")
        .build()
        .await
        .unwrap();

    let mut rt = LakehouseRuntime::new_embedded(2, 16 * 1024 * 1024, factory, client).unwrap();
    let target = ExportTarget {
        topic: "/default/events".to_string(),
        table: "events".to_string(),
        partition: None,
        compaction: None,
    };
    let summary = rt
        .reconcile(Some(settings(output.path())), vec![target.clone()])
        .await
        .unwrap();
    assert_eq!(summary.started, vec!["/default/events".to_string()]);

    // Same desired state again: nothing changes.
    let summary = rt
        .reconcile(Some(settings(output.path())), vec![target])
        .await
        .unwrap();
    assert!(summary.started.is_empty() && summary.stopped.is_empty());

    let checkpoint = output
        .path()
        .join("iceberg/checkpoints/default/events.json");
    let mut last = None;
    for _ in 0..60 {
        if let Ok(bytes) = std::fs::read(&checkpoint) {
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            last = v["last_offset"].as_u64();
            if last == Some(4) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(last, Some(4), "segment 0 (offsets 0..=4) exported");
    let rows = std::fs::read(&checkpoint)
        .ok()
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
        .and_then(|v| v["total_rows"].as_u64());
    assert_eq!(rows, Some(5), "each message exported once");

    // `lakehouse status` reads offsets through one reader for every partition.
    let reader =
        danube_iceberg::ExportedOffsetReader::new(&settings(output.path()).storage).unwrap();
    assert_eq!(
        reader.exported_offset("/default/events").await.unwrap(),
        Some(4)
    );
    assert_eq!(
        reader.exported_offset("/default/other").await.unwrap(),
        None
    );

    // The topic moved away (or export was disabled): its worker stops.
    let summary = rt
        .reconcile(Some(settings(output.path())), vec![])
        .await
        .unwrap();
    assert_eq!(summary.stopped, vec!["/default/events".to_string()]);
    assert!(rt.exported_topics().is_empty());

    rt.shutdown().await;
}
