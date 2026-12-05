//! Reopening a sealed topic in `local` storage mode (danube-messaging/danube#256).
//!
//! In local mode the WAL stays on disk when a topic is sealed. When the topic comes
//! back to the broker that holds that WAL, it must continue the same WAL. Starting a
//! fresh WAL at the sealed offset appended new frames into the old files, out of order,
//! and readers stopped early once the WAL had rotated.

use danube_core::message::{MessageID, StreamMessage};
use danube_core::metadata::{MemoryStore, MetaOptions, MetadataStore};
use danube_core::storage::StartPosition;
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{StorageFactory, StorageFactoryConfig};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tokio::time::{timeout, Duration};
use tokio_stream::StreamExt;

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

/// A local-mode factory on `dir`, as a broker with id `broker_id` would create it.
/// Small rotation so a few dozen messages span several WAL files.
fn factory(dir: &Path, store: Arc<MemoryStore>, broker_id: u64) -> StorageFactory {
    let metadata_store: Arc<dyn MetadataStore> = store;
    let f = StorageFactory::new(
        StorageFactoryConfig::local(
            WalConfig {
                dir: Some(dir.to_path_buf()),
                flush_interval_ms: Some(1),
                rotate_max_bytes: Some(1500),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        metadata_store,
    );
    f.set_local_broker_id(broker_id);
    f
}

async fn append(f: &StorageFactory, topic: &str, range: std::ops::Range<u64>) -> Vec<u64> {
    let storage = f.for_topic(topic).await.expect("storage");
    let mut offsets = Vec::new();
    for i in range {
        offsets.push(
            storage
                .append_message(topic, make_message(topic, i))
                .await
                .expect("append"),
        );
    }
    offsets
}

/// Read `n` messages from offset 0 and return (offset, payload) pairs.
async fn read_all(f: &StorageFactory, topic: &str, n: usize) -> Vec<(u64, String)> {
    let storage = f.for_topic(topic).await.expect("storage");
    let mut reader = storage
        .create_reader(topic, StartPosition::Offset(0))
        .await
        .expect("reader");
    let mut out = Vec::new();
    while out.len() < n {
        match timeout(Duration::from_secs(5), reader.next()).await {
            Ok(Some(Ok(m))) => out.push((
                m.msg_id.topic_offset,
                String::from_utf8_lossy(&m.payload).to_string(),
            )),
            _ => break,
        }
    }
    out
}

async fn put_sealed_state(store: &MemoryStore, topic_path: &str, broker_id: u64, last: u64) {
    let key = format!("/danube/storage/topics/{}/state", topic_path);
    store
        .put(
            &key,
            serde_json::json!({
                "sealed": true,
                "last_committed_offset": last,
                "broker_id": broker_id,
                "timestamp": 0
            }),
            MetaOptions::None,
        )
        .await
        .expect("put sealed state");
}

fn stale_dirs(dir: &Path, topic: &str) -> usize {
    std::fs::read_dir(dir.join("default"))
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    name.starts_with(&format!("{}.stale-", topic))
                })
                .count()
        })
        .unwrap_or(0)
}

/// Sealed by this broker with a rotated WAL, then reopened here (a SIGTERM drain on a
/// single node, then the topic assigned back): offsets continue, nothing is skipped.
#[tokio::test]
async fn sealed_by_this_broker_resumes_rotated_wal() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(MemoryStore::new().await.expect("store"));
    let topic = "/default/rotated";

    let f1 = factory(tmp.path(), store.clone(), 7);
    assert_eq!(append(&f1, topic, 0..40).await, (0..40).collect::<Vec<_>>());
    f1.seal(topic, 7).await.expect("seal");

    // Restarted broker, same id and directory.
    let f2 = factory(tmp.path(), store.clone(), 7);
    assert_eq!(
        append(&f2, topic, 40..80).await,
        (40..80).collect::<Vec<_>>(),
        "offsets must continue after the sealed reopen"
    );
    let got = read_all(&f2, topic, 80).await;
    let offsets: Vec<u64> = got.iter().map(|(o, _)| *o).collect();
    assert_eq!(
        offsets,
        (0..80).collect::<Vec<_>>(),
        "every message once, in order"
    );
    assert_eq!(got[79].1, "msg-79");
    assert_eq!(stale_dirs(tmp.path(), "rotated"), 0);
}

/// Sealed by this broker, but a failed clear of the sealed state let new writes follow:
/// the local WAL is ahead of the sealed offset and still ours, so it is resumed.
#[tokio::test]
async fn sealed_by_this_broker_with_newer_local_writes_resumes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(MemoryStore::new().await.expect("store"));
    let topic = "/default/ahead";

    let f1 = factory(tmp.path(), store.clone(), 7);
    append(&f1, topic, 0..10).await;
    put_sealed_state(&store, "default/ahead", 7, 4).await;

    let f2 = factory(tmp.path(), store.clone(), 7);
    assert_eq!(append(&f2, topic, 10..11).await, vec![10]);
    assert_eq!(read_all(&f2, topic, 11).await.len(), 11);
    assert_eq!(
        stale_dirs(tmp.path(), "ahead"),
        0,
        "own WAL must not be moved aside"
    );
}

/// Sealed by another broker at the same offset this broker's WAL ends at: nobody wrote
/// in between (moved away and back without writes), so the local WAL is resumed.
#[tokio::test]
async fn sealed_by_other_broker_at_same_offset_resumes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(MemoryStore::new().await.expect("store"));
    let topic = "/default/back";

    let f1 = factory(tmp.path(), store.clone(), 7);
    append(&f1, topic, 0..10).await;
    put_sealed_state(&store, "default/back", 9, 9).await;

    let f2 = factory(tmp.path(), store.clone(), 7);
    assert_eq!(append(&f2, topic, 10..11).await, vec![10]);
    assert_eq!(read_all(&f2, topic, 11).await.len(), 11);
    assert_eq!(stale_dirs(tmp.path(), "back"), 0);
}

/// Sealed by another broker at an offset different from this broker's WAL: the local
/// files are another history. They are moved aside (kept, not deleted) and the topic
/// continues from the sealed offset with a fresh WAL and checkpoint.
#[tokio::test]
async fn sealed_by_other_broker_with_different_history_moves_wal_aside() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(MemoryStore::new().await.expect("store"));
    let topic = "/default/diverged";

    let f1 = factory(tmp.path(), store.clone(), 7);
    append(&f1, topic, 0..40).await;
    put_sealed_state(&store, "default/diverged", 9, 4).await;

    let f2 = factory(tmp.path(), store.clone(), 7);
    assert_eq!(
        append(&f2, topic, 100..103).await,
        vec![5, 6, 7],
        "continues right after the sealed offset"
    );
    assert_eq!(stale_dirs(tmp.path(), "diverged"), 1, "old WAL kept aside");

    // The fresh WAL holds only the new messages, the old frames are not appended to.
    let storage = f2.for_topic(topic).await.expect("storage");
    let mut reader = storage
        .create_reader(topic, StartPosition::Offset(5))
        .await
        .expect("reader");
    let mut got = Vec::new();
    while got.len() < 3 {
        match timeout(Duration::from_secs(5), reader.next()).await {
            Ok(Some(Ok(m))) => got.push(String::from_utf8_lossy(&m.payload).to_string()),
            _ => break,
        }
    }
    assert_eq!(got, vec!["msg-100", "msg-101", "msg-102"]);
}
