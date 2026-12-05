//! Shared storage: a broker must never reuse its old local WAL for a topic that ran on
//! another broker in the meantime (danube-messaging/danube#256 follow-up).
//!
//! A broker that loses a topic (paused past its TTL, failover) keeps its local WAL files:
//! they may hold the only copy of messages that were never exported. If the topic later
//! comes back to that broker, those files belong to an older history. Appending to them,
//! or exporting them again, would mix offsets from two histories.

use danube_core::message::{MessageID, StreamMessage};
use danube_core::metadata::{MemoryStore, MetadataStore};
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{ObjectStoreConfig, StorageFactory, StorageFactoryConfig};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn make_message(topic_name: &str, i: u64) -> StreamMessage {
    StreamMessage {
        request_id: i,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic_name.to_string(),
            broker_addr: "localhost:6650".to_string(),
            topic_offset: 0,
        },
        payload: format!("msg-{}", i).into_bytes().into(),
        publish_time: i,
        producer_name: "producer-1".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id: None,
        schema_version: None,
        routing_key: None,
        delivery_count: 0,
    }
}

/// A broker's storage factory in object-store mode (test filesystem backend), sharing the
/// metadata store and durable root with the other brokers.
fn broker(wal_dir: &Path, durable: &Path, store: Arc<MemoryStore>, id: u64) -> StorageFactory {
    let metadata_store: Arc<dyn MetadataStore> = store;
    let f = StorageFactory::new(
        StorageFactoryConfig::object_store(
            WalConfig {
                dir: Some(wal_dir.to_path_buf()),
                flush_interval_ms: Some(1),
                ..Default::default()
            },
            "/danube",
            ObjectStoreConfig::filesystem_for_tests(durable.to_string_lossy().to_string()),
            None,
        ),
        metadata_store,
    );
    f.set_local_broker_id(id);
    f
}

async fn append(f: &StorageFactory, topic: &str, range: std::ops::Range<u64>) -> Vec<u64> {
    let storage = f.for_topic(topic).await.expect("storage");
    let mut out = Vec::new();
    for i in range {
        out.push(
            storage
                .append_message(topic, make_message(topic, i))
                .await
                .expect("append"),
        );
    }
    out
}

fn stale_dirs(wal_root: &Path, topic: &str) -> usize {
    std::fs::read_dir(wal_root.join("default"))
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{}.stale-", topic))
                })
                .count()
        })
        .unwrap_or(0)
}

struct Dirs {
    _tmp: tempfile::TempDir,
    a: PathBuf,
    b: PathBuf,
    durable: PathBuf,
}

fn dirs() -> Dirs {
    let tmp = tempfile::tempdir().expect("tempdir");
    let a = tmp.path().join("broker-a");
    let b = tmp.path().join("broker-b");
    let durable = tmp.path().join("durable");
    for d in [&a, &b, &durable] {
        std::fs::create_dir_all(d).unwrap();
    }
    Dirs {
        _tmp: tmp,
        a,
        b,
        durable,
    }
}

/// Broker A wrote 0..10 and lost the topic without sealing (its files stay). Broker B
/// served the topic, exported 0..30 and stopped without sealing (crash). The topic fails
/// over back to A: A must continue after the exported history, not resume its old WAL.
#[tokio::test]
async fn failover_back_does_not_resume_older_local_wal() {
    let d = dirs();
    let store = Arc::new(MemoryStore::new().await.unwrap());
    let topic = "/default/back";

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    append(&a, topic, 0..10).await;
    a.close_topic(topic).await.unwrap();
    drop(a);

    let b = broker(&d.b, &d.durable, store.clone(), 9);
    // B continues after whatever A had exported already, so read its last offset.
    let b_last = *append(&b, topic, 0..30).await.last().unwrap();
    b.flush_topic(topic).await.expect("export");
    b.close_topic(topic).await.unwrap();
    drop(b);

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    assert_eq!(
        append(&a, topic, 100..101).await,
        vec![b_last + 1],
        "continues after the exported history, not after A's old WAL (offset 10)"
    );
    assert_eq!(stale_dirs(&d.a, "back"), 1, "A's old WAL is kept aside");
}

/// Broker A wrote 0..10 and lost the topic. Broker B served it and sealed it at 29
/// (planned move). The topic returns to A: its old files must be moved aside, not
/// appended to at the sealed offset.
#[tokio::test]
async fn return_after_seal_elsewhere_discards_older_local_wal() {
    let d = dirs();
    let store = Arc::new(MemoryStore::new().await.unwrap());
    let topic = "/default/sealed";

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    append(&a, topic, 0..10).await;
    a.close_topic(topic).await.unwrap();
    drop(a);

    let b = broker(&d.b, &d.durable, store.clone(), 9);
    let b_last = *append(&b, topic, 0..30).await.last().unwrap();
    b.seal(topic, 9).await.expect("seal");
    drop(b);

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    assert_eq!(append(&a, topic, 100..101).await, vec![b_last + 1]);
    assert_eq!(stale_dirs(&d.a, "sealed"), 1, "A's old WAL is kept aside");
    let active = d.a.join("default").join("sealed").join("wal.log");
    let len = std::fs::metadata(&active).map(|m| m.len()).unwrap_or(0);
    assert!(
        len < 200,
        "the fresh WAL holds only the new message, not the old frames ({len} bytes)"
    );
}

/// The broker's own restart in shared mode still resumes its local WAL: it is at or
/// past the exported history.
#[tokio::test]
async fn own_restart_still_resumes_local_wal() {
    let d = dirs();
    let store = Arc::new(MemoryStore::new().await.unwrap());
    let topic = "/default/own";

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    append(&a, topic, 0..10).await;
    a.flush_topic(topic).await.expect("export");
    append(&a, topic, 10..15).await;
    a.close_topic(topic).await.unwrap();
    drop(a);

    let a = broker(&d.a, &d.durable, store.clone(), 7);
    assert_eq!(append(&a, topic, 15..16).await, vec![15]);
    assert_eq!(stale_dirs(&d.a, "own"), 0);
}
