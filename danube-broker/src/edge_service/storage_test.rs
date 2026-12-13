//! Edge replication dedup over a real WAL: resent and overlapping batches are
//! filtered by edge offset, and a new owner rebuilds the watermark from the
//! topic's last message (no Raft).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use danube_core::message::{MessageID, StreamMessage};
use danube_core::storage::{PersistentStorage, StartPosition};
use danube_persistent_storage::wal::{Wal, WalConfig};
use danube_persistent_storage::{TieredStorage, WalStorage};
use futures::StreamExt;

use super::{DedupTable, IngestOutcome, EDGE_OFFSET_ATTR};
use crate::topic::TopicStore;

const TOPIC: &str = "/edge1/ingest";

async fn store() -> TopicStore {
    let wal = Wal::with_config(WalConfig::default()).await.unwrap();
    let storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        TOPIC.to_string(),
    ));
    TopicStore::new(TOPIC.to_string(), storage)
}

fn owner() -> Arc<dyn Any + Send + Sync> {
    Arc::new(())
}

/// Messages as an edge sends them: `msg_id.topic_offset` is the edge offset.
fn edge_batch(offsets: std::ops::RangeInclusive<u64>) -> Vec<StreamMessage> {
    offsets
        .map(|i| StreamMessage {
            request_id: i,
            msg_id: MessageID {
                producer_id: 1,
                topic_name: TOPIC.to_string(),
                broker_addr: String::new(),
                topic_offset: i,
            },
            payload: format!("m{i}").into_bytes().into(),
            publish_time: 0,
            producer_name: "edge".to_string(),
            subscription_name: None,
            attributes: HashMap::new(),
            schema_id: None,
            schema_version: None,
            routing_key: None,
            delivery_count: 0,
        })
        .collect()
}

/// Payloads of every message in the topic, in order.
async fn payloads(store: &TopicStore) -> Vec<String> {
    let n = store.current_offset();
    let mut reader = store.create_reader(StartPosition::Offset(0)).await.unwrap();
    let mut out = Vec::new();
    for _ in 0..n {
        let m = reader.next().await.unwrap().unwrap();
        out.push(String::from_utf8(m.payload.to_vec()).unwrap());
    }
    out
}

fn outcome(written: usize, skipped: usize) -> IngestOutcome {
    IngestOutcome { written, skipped }
}

#[tokio::test]
async fn first_batch_is_written_with_its_edge_offsets() {
    let (table, store, owner) = (DedupTable::default(), store().await, owner());
    let res = table
        .ingest(TOPIC, &owner, &store, edge_batch(0..=2))
        .await
        .unwrap();
    assert_eq!(res, outcome(3, 0));

    let mut reader = store.create_reader(StartPosition::Offset(2)).await.unwrap();
    let last = reader.next().await.unwrap().unwrap();
    assert_eq!(
        last.attributes.get(EDGE_OFFSET_ATTR).map(String::as_str),
        Some("2")
    );
}

#[tokio::test]
async fn resent_batch_is_skipped() {
    let (table, store, owner) = (DedupTable::default(), store().await, owner());
    table
        .ingest(TOPIC, &owner, &store, edge_batch(0..=2))
        .await
        .unwrap();
    // Ack lost: the edge sends the same batch again.
    let res = table
        .ingest(TOPIC, &owner, &store, edge_batch(0..=2))
        .await
        .unwrap();
    assert_eq!(res, outcome(0, 3));
    assert_eq!(payloads(&store).await, ["m0", "m1", "m2"]);
}

#[tokio::test]
async fn overlapping_batch_writes_only_the_new_messages() {
    let (table, store, owner) = (DedupTable::default(), store().await, owner());
    table
        .ingest(TOPIC, &owner, &store, edge_batch(0..=2))
        .await
        .unwrap();
    // After a reconnect the edge batches differently: 0..=5 in one batch.
    let res = table
        .ingest(TOPIC, &owner, &store, edge_batch(0..=5))
        .await
        .unwrap();
    assert_eq!(res, outcome(3, 3));
    assert_eq!(payloads(&store).await, ["m0", "m1", "m2", "m3", "m4", "m5"]);
}

#[tokio::test]
async fn new_owner_rebuilds_the_watermark_from_the_topic() {
    let store = store().await;
    let first = DedupTable::default();
    first
        .ingest(TOPIC, &owner(), &store, edge_batch(0..=4))
        .await
        .unwrap();

    // A broker restart or topic move: empty table, new loaded topic.
    let second = DedupTable::default();
    let res = second
        .ingest(TOPIC, &owner(), &store, edge_batch(3..=6))
        .await
        .unwrap();
    assert_eq!(res, outcome(2, 2));
    assert_eq!(
        payloads(&store).await,
        ["m0", "m1", "m2", "m3", "m4", "m5", "m6"]
    );
}

#[tokio::test]
async fn reloaded_topic_does_not_trust_the_old_watermark() {
    let store = store().await;
    let table = DedupTable::default();
    table
        .ingest(TOPIC, &owner(), &store, edge_batch(0..=1))
        .await
        .unwrap();

    // While the topic was elsewhere, another broker wrote edge offsets 2..=3.
    let other = DedupTable::default();
    other
        .ingest(TOPIC, &owner(), &store, edge_batch(2..=3))
        .await
        .unwrap();

    // Back here as a new loaded topic: rebuilt (3), not the stale 1.
    let res = table
        .ingest(TOPIC, &owner(), &store, edge_batch(2..=4))
        .await
        .unwrap();
    assert_eq!(res, outcome(1, 2));
    assert_eq!(payloads(&store).await, ["m0", "m1", "m2", "m3", "m4"]);
}

#[tokio::test]
async fn topic_whose_last_message_is_not_from_an_edge_accepts_the_batch() {
    let store = store().await;
    let mut plain = edge_batch(0..=0);
    plain[0].payload = b"direct".to_vec().into();
    store.append_batch(&plain).await.unwrap();

    let res = DedupTable::default()
        .ingest(TOPIC, &owner(), &store, edge_batch(0..=1))
        .await
        .unwrap();
    assert_eq!(res, outcome(2, 0));
}
