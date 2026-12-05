//! # Shared Dispatcher Tests
//!
//! Tests for `SharedDispatcher` (multiple consumers with round-robin load balancing).
//!
//! ## Test Coverage
//!
//! ### Reliable Mode (At-Least-Once + Load Balancing)
//! - **Ack-gating**: Only one message in-flight at a time across subscription
//! - **Round-robin selection**: Messages distributed evenly across consumers
//! - **Stream-driven dispatch**: Messages polled from WAL via SubscriptionEngine
//! - **Notification mechanism**: Topic notifies dispatcher via `Arc<Notify>`
//! - **Cursor persistence**: Subscription progress tracked
//!
//! ### Non-Reliable Mode (At-Most-Once + Load Balancing)
//! - **Fire-and-forget**: Immediate dispatch without ack tracking
//! - **Round-robin distribution**: Atomic counter ensures fair load balancing
//! - **Direct dispatch**: Messages sent via `dispatch_message()` API
//! - **No persistence**: No cursor tracking or WAL involvement
//!
//! ## Implementation Notes
//!
//! - Uses `WalStorage` to back `TopicStore` for reliable mode
//! - Uses `get_notifier()` to trigger `PollAndDispatch` after storing messages to WAL
//! - Round-robin verified by tracking which consumer receives each message
//! - Health gating exercised implicitly via `Consumer::get_status()` remaining true

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use danube_core::message::{MessageID, StreamMessage};
use danube_core::storage::PersistentStorage;
use danube_persistent_storage::wal::{Wal, WalConfig};
use danube_persistent_storage::{TieredStorage, WalStorage};
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::consumer::Consumer;
use crate::dispatcher::subscription_engine::SubscriptionEngine;
use crate::dispatcher::Dispatcher;
use crate::message::AckMessage;
use crate::topic::TopicStore;

fn make_msg(req_id: u64, topic_off: u64, topic: &str) -> StreamMessage {
    StreamMessage {
        request_id: req_id,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic.to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: topic_off,
        },
        payload: format!("shared-{}", req_id).into_bytes().into(),
        publish_time: 0,
        producer_name: "producer-test".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id: None,
        schema_version: None,
        routing_key: None,
        delivery_count: 0,
    }
}

/// Test reliable shared dispatcher with round-robin and strict ack-gating.
///
/// # Test Scenario
///
/// 1. Create reliable dispatcher with SubscriptionEngine backed by WAL
/// 2. Add two consumers (c1, c2)
/// 3. Store message #1 to WAL → notify dispatcher
/// 4. Verify message #1 delivered to one consumer
/// 5. Send ack for message #1
/// 6. Store message #2 to WAL → notify dispatcher
/// 7. Verify message #2 delivered to the OTHER consumer (round-robin)
///
/// # What This Validates
///
/// - **Ack-gating**: Second message not dispatched until first is acked
/// - **Round-robin**: Different consumer receives second message
/// - **Stream polling**: Messages read from WAL via SubscriptionEngine
/// - **Notification flow**: Topic → Notify → PollAndDispatch → Consumer selection
/// - **Load balancing**: Work distributed evenly across consumers
#[tokio::test]
async fn reliable_multiple_round_robin_ack_gating() {
    // Arrange WAL + TopicStore + engine + dispatcher
    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        "/default/shared_reliable".to_string(),
    ));

    let topic = "/default/shared_reliable";
    let ts = TopicStore::new(topic.to_string(), wal_storage);

    let engine = SubscriptionEngine::new("sub-shared".to_string(), Arc::new(ts.clone()));
    let dispatcher = Dispatcher::reliable_shared(engine, None);

    // Two consumers capture messages
    let (tx1, mut rx1) = mpsc::channel(8);
    let c1 = Consumer::new_with_stream(42, "c1", 1, topic, "sub", tx1);
    dispatcher.add_consumer(c1).await.expect("add c1");

    let (tx2, mut rx2) = mpsc::channel(8);
    let c2 = Consumer::new_with_stream(43, "c2", 1, topic, "sub", tx2);
    dispatcher.add_consumer(c2).await.expect("add c2");

    // Wait for reliable dispatcher readiness (stream initialized)
    dispatcher.ready().await;

    // Append first message and notify -> expect delivery to one of the consumers
    ts.store_message(make_msg(500, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().expect("wake first");

    // Expect first delivery to either c1 or c2
    let first_delivered = timeout(Duration::from_secs(2), async {
        tokio::select! {
            Some(Ok(m)) = rx1.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((1, m)),
            Some(Ok(m)) = rx2.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((2, m)),
        }
    })
    .await
    .expect("first delivery")
    .expect("some");

    // Ack the first delivery
    let (first_consumer_id, first_msg) = first_delivered;
    let ack = AckMessage {
        request_id: first_msg.request_id,
        msg_id: first_msg.msg_id.unwrap().into(),
        subscription_name: "test-sub".to_string(),
    };
    dispatcher.ack_message(ack).await.expect("ack first");

    // Append second message and notify -> expect other consumer to receive next (round-robin)
    ts.store_message(make_msg(501, 1, topic)).await.unwrap();
    dispatcher.wake_dispatch().expect("wake second");

    let second_delivered = timeout(Duration::from_secs(2), async {
        tokio::select! {
            Some(Ok(m)) = rx1.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((1, m)),
            Some(Ok(m)) = rx2.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((2, m)),
        }
    })
    .await
    .expect("second delivery")
    .expect("some");

    let (second_consumer_id, second_msg) = second_delivered;
    assert_ne!(
        second_consumer_id, first_consumer_id,
        "round-robin target changed"
    );
    assert_eq!(
        second_msg.request_id, 501,
        "next message delivered after ack"
    );
}

/// Test non-reliable shared dispatcher with round-robin distribution.
///
/// # Test Scenario
///
/// 1. Create non-reliable dispatcher (no SubscriptionEngine)
/// 2. Add two consumers (c1, c2)
/// 3. Call `dispatch_message()` 4 times
/// 4. Verify all 4 messages delivered
/// 5. Verify both consumers received ~equal number of messages (round-robin)
///
/// # What This Validates
///
/// - **Fire-and-forget**: Messages sent immediately without ack
/// - **Round-robin distribution**: Atomic counter ensures fair targeting
/// - **Direct dispatch**: No WAL, no SubscriptionEngine
/// - **Load balancing**: Work distributed evenly across consumers
/// - **No blocking**: All messages sent without waiting for acks
#[tokio::test]
async fn non_reliable_multiple_round_robin() {
    // Arrange non-reliable dispatcher
    let dispatcher = Dispatcher::non_reliable_shared();

    let topic = "/default/shared_non_reliable";

    // Two consumers capture messages
    let (tx_c1, mut rx_c1) = mpsc::channel(16);
    let c1 = Consumer::new_with_stream(101, "c1", 1, topic, "sub", tx_c1);
    dispatcher.add_consumer(c1).await.expect("add c1");

    let (tx_c2, mut rx_c2) = mpsc::channel(16);
    let c2 = Consumer::new_with_stream(102, "c2", 1, topic, "sub", tx_c2);
    dispatcher.add_consumer(c2).await.expect("add c2");

    // Dispatch 4 messages -> expect alternating delivery
    for i in 0..4u64 {
        dispatcher
            .dispatch_message(make_msg(700 + i, i, topic))
            .await
            .expect("dispatch");
    }

    // Collect 4 deliveries
    let mut got = Vec::new();
    for _ in 0..4 {
        let m = timeout(Duration::from_secs(2), async {
            tokio::select! {
                Some(Ok(m)) = rx_c1.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((1, m)),
                Some(Ok(m)) = rx_c2.recv() => Ok::<(u64, danube_core::proto::StreamMessage), ()>((2, m)),
            }
        })
        .await
        .expect("timely recv")
        .expect("some");
        got.push(m.0);
    }

    // We expect both consumer ids to appear ~alternating
    // Exact sequence: [1,2,1,2] given fresh rr state; allow for minimal variability
    assert_eq!(got.len(), 4);
    assert!(got.iter().filter(|&&id| id == 1).count() >= 2);
    assert!(got.iter().filter(|&&id| id == 2).count() >= 2);
}

#[tokio::test]
async fn non_reliable_shared_skips_full_consumer() {
    let dispatcher = Dispatcher::non_reliable_shared();

    let topic = "/default/shared_non_reliable_full";

    let (tx_c1, mut rx_c1) = mpsc::channel(1);
    let fill_tx_c1 = tx_c1.clone();
    let c1 = Consumer::new_with_stream(103, "c1-full", 1, topic, "sub", tx_c1);
    dispatcher.add_consumer(c1).await.expect("add c1");

    let (tx_c2, mut rx_c2) = mpsc::channel(1);
    let c2 = Consumer::new_with_stream(104, "c2-fast", 1, topic, "sub", tx_c2);
    dispatcher.add_consumer(c2).await.expect("add c2");

    let proto_msg: danube_core::proto::StreamMessage = make_msg(800, 0, topic).into();
    fill_tx_c1
        .try_send(Ok(proto_msg))
        .expect("fill first consumer");

    dispatcher
        .dispatch_message(make_msg(801, 1, topic))
        .await
        .expect("dispatch");

    let delivered = timeout(Duration::from_secs(1), rx_c2.recv())
        .await
        .expect("timely recv")
        .expect("some")
        .expect("ok");
    assert_eq!(delivered.request_id, 801);

    let first = timeout(Duration::from_secs(1), rx_c1.recv())
        .await
        .expect("timely recv")
        .expect("some")
        .expect("ok");
    assert_eq!(first.request_id, 800);

    let second = timeout(Duration::from_millis(50), rx_c1.recv()).await;
    assert!(
        second.is_err(),
        "full consumer should not receive extra message"
    );
}

/// A removed consumer's unacked message goes to another consumer right away, not
/// after the ack timeout (danube-messaging/danube#261).
#[tokio::test]
async fn reliable_removed_consumer_messages_are_retried_now() {
    let topic = "/default/shared_remove_retry";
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
    let engine = SubscriptionEngine::new("sub-s".to_string(), Arc::new(ts.clone()));
    let dispatcher = Dispatcher::reliable_shared(engine, None);

    let (tx_a, mut rx_a) = mpsc::channel(8);
    let (tx_b, mut rx_b) = mpsc::channel(8);
    dispatcher
        .add_consumer(Consumer::new_with_stream(1, "a", 1, topic, "sub-s", tx_a))
        .await
        .unwrap();
    dispatcher
        .add_consumer(Consumer::new_with_stream(2, "b", 1, topic, "sub-s", tx_b))
        .await
        .unwrap();
    dispatcher.ready().await;

    ts.store_message(make_msg(1, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().unwrap();

    // Whoever got offset 0 is removed without acking.
    let (removed, mut other, first) = tokio::select! {
        Some(m) = rx_a.recv() => (1, rx_b, m),
        Some(m) = rx_b.recv() => (2, rx_a, m),
    };
    assert_eq!(first.expect("ok").delivery_count, 1);
    dispatcher.remove_consumer(removed).await.unwrap();

    let got = timeout(Duration::from_secs(2), other.recv())
        .await
        .expect("retried before the ack timeout")
        .expect("some")
        .expect("ok");
    assert_eq!(got.msg_id.unwrap().topic_offset, 0);
    // #264: the send to the removed consumer counts as an attempt.
    assert_eq!(got.delivery_count, 2);
}
