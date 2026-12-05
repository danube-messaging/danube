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
use crate::message::AckMessage;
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
        delivery_count: 0,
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

async fn reliable_key_shared(topic: &str) -> (TopicStore, Dispatcher) {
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
    dispatcher.ready().await;
    (ts, dispatcher)
}

type Rx = mpsc::Receiver<Result<danube_core::proto::StreamMessage, tonic::Status>>;

async fn next_offset(rx: &mut Rx) -> Option<u64> {
    match timeout(Duration::from_secs(2), rx.recv()).await {
        Ok(Some(Ok(m))) => m.msg_id.map(|id| id.topic_offset),
        _ => None,
    }
}

async fn ack(dispatcher: &Dispatcher, topic: &str, offset: u64) {
    let msg_id = MessageID {
        producer_id: 1,
        topic_name: topic.to_string(),
        broker_addr: "127.0.0.1:8080".to_string(),
        topic_offset: offset,
    };
    dispatcher
        .ack_message(AckMessage {
            request_id: offset,
            msg_id,
            subscription_name: "sub-ks".to_string(),
        })
        .await
        .expect("ack");
}

/// #261: a removed consumer's unacked messages go to another consumer, in key
/// order, and are not counted as acked.
#[tokio::test]
async fn removed_consumer_messages_are_redelivered_in_key_order() {
    let topic = "/default/key_shared_remove";
    let (ts, dispatcher) = reliable_key_shared(topic).await;

    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(1, "c1", 3, topic, "sub-ks", tx1);
    dispatcher
        .add_consumer_with_filters(c1, Vec::new())
        .await
        .unwrap();

    // 0 (a) and 1 (b) in flight on c1; 2 (a) waits behind 0.
    for (offset, key) in [(0, "a"), (1, "b"), (2, "a")] {
        ts.store_message(keyed_msg(offset, topic, key))
            .await
            .unwrap();
    }
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(next_offset(&mut rx1).await, Some(0));
    assert_eq!(next_offset(&mut rx1).await, Some(1));

    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(2, "c2", 3, topic, "sub-ks", tx2);
    dispatcher
        .add_consumer_with_filters(c2, Vec::new())
        .await
        .unwrap();
    dispatcher.remove_consumer(1).await.unwrap();

    assert_eq!(next_offset(&mut rx2).await, Some(0));
    assert_eq!(next_offset(&mut rx2).await, Some(1));
    ack(&dispatcher, topic, 0).await;
    assert_eq!(next_offset(&mut rx2).await, Some(2));
}

/// #261: when the only consumer is removed, its messages and the ones published
/// after wait for the next consumer instead of being skipped.
#[tokio::test]
async fn messages_wait_for_the_next_consumer_when_the_last_one_leaves() {
    let topic = "/default/key_shared_last_leaves";
    let (ts, dispatcher) = reliable_key_shared(topic).await;

    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(1, "c1", 3, topic, "sub-ks", tx1);
    dispatcher
        .add_consumer_with_filters(c1, Vec::new())
        .await
        .unwrap();
    ts.store_message(keyed_msg(0, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(next_offset(&mut rx1).await, Some(0));

    dispatcher.remove_consumer(1).await.unwrap();
    ts.store_message(keyed_msg(1, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await; // a couple of heartbeats

    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(2, "c2", 3, topic, "sub-ks", tx2);
    dispatcher
        .add_consumer_with_filters(c2, Vec::new())
        .await
        .unwrap();
    assert_eq!(next_offset(&mut rx2).await, Some(0));
    ack(&dispatcher, topic, 0).await;
    assert_eq!(next_offset(&mut rx2).await, Some(1));
}

/// A consumer evicted from the ring after being disconnected for a few heartbeats
/// hands its unacked message to another consumer instead of losing it.
#[tokio::test]
async fn evicted_consumer_messages_are_redelivered() {
    let topic = "/default/key_shared_evict";
    let (ts, dispatcher) = reliable_key_shared(topic).await;

    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(1, "c1", 3, topic, "sub-ks", tx1);
    dispatcher
        .add_consumer_with_filters(c1.clone(), Vec::new())
        .await
        .unwrap();
    ts.store_message(keyed_msg(0, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(next_offset(&mut rx1).await, Some(0));

    // A second consumer joins; c1 disconnects without acking and is evicted after
    // six heartbeats (about 3s).
    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(2, "c2", 3, topic, "sub-ks", tx2);
    dispatcher
        .add_consumer_with_filters(c2, Vec::new())
        .await
        .unwrap();
    c1.set_status_inactive().await;
    tokio::time::sleep(Duration::from_millis(3600)).await;

    assert_eq!(next_offset(&mut rx2).await, Some(0), "unacked message lost");
}

async fn next_counted(rx: &mut Rx) -> Option<(u64, u32)> {
    match timeout(Duration::from_secs(3), rx.recv()).await {
        Ok(Some(Ok(m))) => m.msg_id.map(|id| (id.topic_offset, m.delivery_count)),
        _ => None,
    }
}

/// #264: a message taken back from a removed consumer keeps its attempt count.
/// Before, the requeue kept only the message, so it started over at 1 and a
/// poison message could get more tries than `max_redelivery_count`.
#[tokio::test]
async fn requeued_message_keeps_its_delivery_count() {
    let topic = "/default/key_shared_delivery_count";
    let (ts, dispatcher) = reliable_key_shared(topic).await;

    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(1, "c1", 3, topic, "sub-ks", tx1);
    dispatcher
        .add_consumer_with_filters(c1, Vec::new())
        .await
        .unwrap();
    ts.store_message(keyed_msg(0, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(next_counted(&mut rx1).await, Some((0, 1)));

    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(2, "c2", 3, topic, "sub-ks", tx2);
    dispatcher
        .add_consumer_with_filters(c2, Vec::new())
        .await
        .unwrap();
    dispatcher.remove_consumer(1).await.unwrap();
    assert_eq!(next_counted(&mut rx2).await, Some((0, 2)));

    let msg_id = MessageID {
        producer_id: 1,
        topic_name: topic.to_string(),
        broker_addr: "127.0.0.1:8080".to_string(),
        topic_offset: 0,
    };
    dispatcher
        .nack_message(crate::message::NackMessage {
            request_id: 0,
            msg_id,
            subscription_name: "sub-ks".to_string(),
            delay_ms: Some(0),
            reason: None,
        })
        .await
        .unwrap();
    assert_eq!(next_counted(&mut rx2).await, Some((0, 3)));
}

/// A message that used up its retries stays parked when its consumer leaves:
/// it must not be requeued and sent again past `max_redelivery_count` (with the
/// default `Block` policy it keeps holding its key).
#[tokio::test]
async fn retry_exhausted_message_is_not_resent_when_its_consumer_leaves() {
    let topic = "/default/key_shared_exhausted";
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
    let mut engine = SubscriptionEngine::new("sub-ks".to_string(), Arc::new(ts.clone()));
    engine.failure_policy.max_redelivery_count = 0; // the first nack exhausts it
    let dispatcher = Dispatcher::reliable_key_shared(engine, None);
    dispatcher.ready().await;

    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(1, "c1", 3, topic, "sub-ks", tx1);
    dispatcher
        .add_consumer_with_filters(c1, Vec::new())
        .await
        .unwrap();
    ts.store_message(keyed_msg(0, topic, "k")).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(next_counted(&mut rx1).await, Some((0, 1)));

    let msg_id = MessageID {
        producer_id: 1,
        topic_name: topic.to_string(),
        broker_addr: "127.0.0.1:8080".to_string(),
        topic_offset: 0,
    };
    dispatcher
        .nack_message(crate::message::NackMessage {
            request_id: 0,
            msg_id,
            subscription_name: "sub-ks".to_string(),
            delay_ms: Some(0),
            reason: None,
        })
        .await
        .unwrap();

    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(2, "c2", 3, topic, "sub-ks", tx2);
    dispatcher
        .add_consumer_with_filters(c2, Vec::new())
        .await
        .unwrap();
    dispatcher.remove_consumer(1).await.unwrap();

    assert!(
        timeout(Duration::from_millis(1500), rx2.recv())
            .await
            .is_err(),
        "a retry-exhausted message was sent again"
    );
}
