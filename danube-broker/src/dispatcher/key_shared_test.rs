//! Key-Shared reliable dispatcher tests: per-key order across a blocked message.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use danube_core::message::{MessageID, StreamMessage};
use danube_core::storage::PersistentStorage;
use danube_persistent_storage::wal::{Wal, WalConfig};
use danube_persistent_storage::{TieredStorage, WalStorage};
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;

use crate::consumer::{Consumer, ConsumerSession};
use crate::dispatcher::subscription_engine::SubscriptionEngine;
use crate::dispatcher::Dispatcher;
use crate::topic::TopicStore;

fn keyed_msg(offset: u64, topic: &str, key: &str) -> StreamMessage {
    StreamMessage {
        request_id: offset,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic.to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: offset,
        },
        payload: format!("m{offset}").into_bytes().into(),
        publish_time: 0,
        producer_name: "p".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id: None,
        schema_version: None,
        routing_key: Some(key.to_string()),
    }
}

/// A message blocked while its consumer had no stream must still go out before a
/// later message with the same key (seen with a consumer that subscribes, then
/// opens its stream: danube-messaging/danube#261).
#[tokio::test]
async fn blocked_message_keeps_its_place_in_the_key_order() {
    let topic = "/default/key_shared_order";
    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        topic.to_string(),
    ));
    let ts = TopicStore::new(topic.to_string(), storage);
    let engine = SubscriptionEngine::new("sub-ks".to_string(), Arc::new(ts.clone()));
    let dispatcher = Dispatcher::reliable_key_shared(engine, None);

    // Subscribed, stream not open yet.
    let session = Arc::new(Mutex::new(ConsumerSession::new()));
    let consumer = Consumer::new(1, "c", 3, topic, "sub-ks", session);
    dispatcher
        .add_consumer_with_filters(consumer.clone(), Vec::new())
        .await
        .unwrap();
    dispatcher.ready().await;

    ts.store_message(keyed_msg(0, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The stream opens, then the next message for the same key arrives.
    let (tx, mut rx) = mpsc::channel(8);
    consumer.attach_stream(tx).await;
    ts.store_message(keyed_msg(1, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();

    let first = timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timely")
        .expect("some")
        .expect("ok");
    assert_eq!(first.msg_id.unwrap().topic_offset, 0, "key order broken");
}
