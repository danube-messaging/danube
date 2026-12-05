//! A reader that starts at the head and falls far behind (danube-messaging/danube#255).
//!
//! `StartPosition::Latest` used to return a raw 256-slot broadcast stream. A subscriber
//! more than 256 messages behind lost the messages in between for good. Every reader now
//! refills from the WAL when it lags, so no offset is ever skipped.

use danube_core::message::{MessageID, StreamMessage};
use danube_core::metadata::{MemoryStore, MetadataStore};
use danube_core::storage::StartPosition;
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{StorageFactory, StorageFactoryConfig};
use std::collections::HashMap;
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

async fn read_lagging(start: impl Fn(u64) -> StartPosition) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store: Arc<dyn MetadataStore> = Arc::new(MemoryStore::new().await.unwrap());
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(
            WalConfig {
                dir: Some(tmp.path().to_path_buf()),
                flush_interval_ms: Some(1),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        store,
    );
    let topic = "/default/lagging";
    let storage = factory.for_topic(topic).await.expect("storage");
    storage
        .append_message(topic, make_message(topic, 0))
        .await
        .expect("seed");

    let head = 1;
    let mut reader = storage
        .create_reader(topic, start(head))
        .await
        .expect("reader");

    // 600 messages while the reader does not read: far more than the live channel holds.
    for i in 1..=600u64 {
        storage
            .append_message(topic, make_message(topic, i))
            .await
            .expect("append");
    }

    for expected in 1..=600u64 {
        let msg = timeout(Duration::from_secs(5), reader.next())
            .await
            .expect("read timed out")
            .expect("stream ended")
            .expect("read error");
        assert_eq!(msg.msg_id.topic_offset, expected, "in order, no gap");
    }
}

#[tokio::test]
async fn latest_reader_far_behind_reads_every_message() {
    read_lagging(|_| StartPosition::Latest).await;
}

#[tokio::test]
async fn head_offset_reader_far_behind_reads_every_message() {
    read_lagging(StartPosition::Offset).await;
}
