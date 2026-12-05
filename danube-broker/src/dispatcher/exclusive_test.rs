//! # Exclusive Dispatcher Tests
//!
//! Tests for `ExclusiveDispatcher` (single active consumer at a time).
//!
//! ## Test Coverage
//!
//! ### Reliable Mode (At-Least-Once)
//! - **Ack-gating**: Only one message in-flight at a time
//! - **Stream-driven dispatch**: Messages polled from WAL via SubscriptionEngine
//! - **Notification mechanism**: Topic notifies dispatcher via `Arc<Notify>`
//! - **Cursor persistence**: Subscription progress tracked
//!
//! ### Non-Reliable Mode (At-Most-Once)
//! - **Fire-and-forget**: Immediate dispatch without ack tracking
//! - **Direct dispatch**: Messages sent via `dispatch_message()` API
//! - **No persistence**: No cursor tracking or WAL involvement
//!
//! ## Implementation Notes
//!
//! - Uses `WalStorage` to back `TopicStore` for reliable mode
//! - Uses `get_notifier()` to trigger `PollAndDispatch` after storing messages to WAL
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

use super::ExclusiveConsumerState;

fn make_msg(req_id: u64, topic_off: u64, topic: &str) -> StreamMessage {
    StreamMessage {
        request_id: req_id,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic.to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: topic_off,
        },
        payload: format!("exclusive-{}", req_id).into_bytes().into(),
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

/// Test reliable exclusive dispatcher with strict ack-gating.
///
/// # Test Scenario
///
/// 1. Create reliable dispatcher with SubscriptionEngine backed by WAL
/// 2. Add single consumer
/// 3. Store message #1 to WAL → notify dispatcher
/// 4. Verify message #1 delivered
/// 5. Verify no additional messages delivered (ack-gating)
/// 6. Send ack for message #1
/// 7. Store message #2 to WAL → notify dispatcher
/// 8. Verify message #2 delivered
///
/// # What This Validates
///
/// - **Ack-gating**: Second message not dispatched until first is acked
/// - **Stream polling**: Messages read from WAL via SubscriptionEngine
/// - **Notification flow**: Topic → Notify → PollAndDispatch → Consumer
/// - **Single active consumer**: Only one consumer receives messages
#[tokio::test]
async fn reliable_single_ack_gating() {
    // Arrange: WAL + TopicStore + SubscriptionEngine
    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        "/default/exclusive_reliable".to_string(),
    ));

    let topic = "/default/exclusive_reliable";
    let ts = TopicStore::new(topic.to_string(), wal_storage);

    // Dispatcher with reliable engine (start: Latest)
    let engine = SubscriptionEngine::new("sub-a".to_string(), Arc::new(ts.clone()));
    let dispatcher = Dispatcher::reliable_exclusive(engine, None);

    // Consumer wiring: use a channel to capture dispatched messages
    let (tx, mut rx) = mpsc::channel(8);
    let consumer = Consumer::new_with_stream(42, "c1", 0, topic, "sub", tx);
    dispatcher
        .add_consumer(consumer)
        .await
        .expect("add consumer");

    // Wait for reliable dispatcher readiness (stream initialized)
    dispatcher.ready().await;

    // Append the first message AFTER engine init; then notify to trigger dispatch loop
    ts.store_message(make_msg(100, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().expect("wake first");

    // Expect first message (should be the only one available)
    let first = timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timely first")
        .expect("some")
        .expect("ok");
    assert_eq!(first.request_id, 100);

    // No second message until ack is sent
    let none_second = timeout(Duration::from_millis(300), rx.recv()).await;
    assert!(none_second.is_err(), "should not receive second before ack");

    // Ack the first; then the second should arrive
    let ack = AckMessage {
        request_id: first.request_id,
        msg_id: first.msg_id.unwrap().into(),
        subscription_name: "test-sub".to_string(),
    };
    dispatcher.ack_message(ack).await.expect("ack");

    // Append the second message NOW; then notify to trigger next dispatch
    ts.store_message(make_msg(101, 1, topic)).await.unwrap();
    dispatcher.wake_dispatch().expect("wake second");

    // Expect second message
    let second = timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timely second")
        .expect("some")
        .expect("ok");
    assert_eq!(second.request_id, 101);
}

/// Test non-reliable exclusive dispatcher with immediate dispatch.
///
/// # Test Scenario
///
/// 1. Create non-reliable dispatcher (no SubscriptionEngine)
/// 2. Add single consumer
/// 3. Call `dispatch_message()` directly
/// 4. Verify message delivered immediately
///
/// # What This Validates
///
/// - **Fire-and-forget**: Message sent immediately without ack
/// - **Direct dispatch**: No WAL, no SubscriptionEngine
/// - **Active consumer targeting**: Message goes to active consumer
/// - **No blocking**: No ack-gating, next message can be sent immediately
#[tokio::test]
async fn non_reliable_single_immediate_dispatch() {
    // Arrange dispatcher (non-reliable)
    let dispatcher = Dispatcher::non_reliable_exclusive();

    // Consumer wiring
    let topic = "/default/exclusive_non_reliable";
    let (tx2, mut rx2) = mpsc::channel(8);
    let consumer2 = Consumer::new_with_stream(43, "c2", 0, topic, "sub", tx2);
    dispatcher
        .add_consumer(consumer2)
        .await
        .expect("add consumer");

    // Send a message via dispatcher (no WAL)
    let msg = make_msg(200, 0, topic);
    dispatcher
        .dispatch_message(msg.clone())
        .await
        .expect("dispatch");

    let got = timeout(Duration::from_secs(2), rx2.recv())
        .await
        .expect("timely recv")
        .expect("some")
        .expect("ok");
    assert_eq!(got.request_id, 200);
    assert_eq!(got.delivery_count, 1, "non-reliable delivery reports 1");
}

#[tokio::test]
async fn non_reliable_single_full_channel_drops_without_blocking() {
    let dispatcher = Dispatcher::non_reliable_exclusive();

    let topic = "/default/exclusive_non_reliable_full";
    let (tx, mut rx) = mpsc::channel(1);
    let fill_tx = tx.clone();
    let consumer = Consumer::new_with_stream(44, "c3", 0, topic, "sub", tx);
    dispatcher
        .add_consumer(consumer)
        .await
        .expect("add consumer");

    let proto_msg: danube_core::proto::StreamMessage = make_msg(300, 0, topic).into();
    fill_tx
        .try_send(Ok(proto_msg))
        .expect("fill consumer channel");

    timeout(
        Duration::from_millis(100),
        dispatcher.dispatch_message(make_msg(301, 1, topic)),
    )
    .await
    .expect("dispatch should not block")
    .expect("dispatch should succeed");

    let first = timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timely recv")
        .expect("some")
        .expect("ok");
    assert_eq!(first.request_id, 300);

    let second = timeout(Duration::from_millis(50), rx.recv()).await;
    assert!(second.is_err(), "full-channel message should be dropped");
}

/// Reliable store + exclusive dispatcher for the fail-over tests (#261).
async fn reliable_failover_setup(topic: &str) -> (TopicStore, Dispatcher) {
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
    let engine = SubscriptionEngine::new("sub-fo".to_string(), Arc::new(ts.clone()));
    let dispatcher = Dispatcher::reliable_exclusive(engine, None);
    (ts, dispatcher)
}

async fn recv_offset(
    rx: &mut mpsc::Receiver<Result<danube_core::proto::StreamMessage, tonic::Status>>,
    within: Duration,
) -> Option<u64> {
    match timeout(within, rx.recv()).await {
        Ok(Some(Ok(m))) => m.msg_id.map(|id| id.topic_offset),
        _ => None,
    }
}

/// The active consumer goes away: the connected standby takes over and gets the
/// unacked message again (danube-messaging/danube#261).
#[tokio::test]
async fn reliable_failover_promotes_connected_standby() {
    let topic = "/default/failover_promote";
    let (ts, dispatcher) = reliable_failover_setup(topic).await;

    let (tx_a, mut rx_a) = mpsc::channel(8);
    let a = Consumer::new_with_stream(1, "a", 2, topic, "sub-fo", tx_a);
    let (tx_b, mut rx_b) = mpsc::channel(8);
    let b = Consumer::new_with_stream(2, "b", 2, topic, "sub-fo", tx_b);
    dispatcher.add_consumer(a.clone()).await.unwrap();
    dispatcher.add_consumer(b).await.unwrap();
    dispatcher.ready().await;

    ts.store_message(make_msg(1, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(
        recv_offset(&mut rx_a, Duration::from_secs(2)).await,
        Some(0)
    );
    assert_eq!(
        recv_offset(&mut rx_b, Duration::from_millis(200)).await,
        None
    );

    // `a` disconnects without acking; the stream watcher detaches it and wakes
    // the dispatcher with its id.
    a.set_status_inactive().await;
    drop(rx_a);
    dispatcher.reset_pending(1).await.unwrap();

    assert_eq!(
        recv_offset(&mut rx_b, Duration::from_secs(2)).await,
        Some(0),
        "standby must take over the unacked message"
    );
}

/// The heartbeat alone promotes the standby: no reconnect signal is needed.
#[tokio::test]
async fn reliable_failover_heartbeat_promotes_standby() {
    let topic = "/default/failover_heartbeat";
    let (ts, dispatcher) = reliable_failover_setup(topic).await;

    let (tx_a, rx_a) = mpsc::channel(8);
    let a = Consumer::new_with_stream(1, "a", 2, topic, "sub-fo", tx_a);
    let (tx_b, mut rx_b) = mpsc::channel(8);
    let b = Consumer::new_with_stream(2, "b", 2, topic, "sub-fo", tx_b);
    dispatcher.add_consumer(a.clone()).await.unwrap();
    dispatcher.add_consumer(b).await.unwrap();
    dispatcher.ready().await;

    a.set_status_inactive().await;
    drop(rx_a);
    ts.store_message(make_msg(1, 0, topic)).await.unwrap();

    assert_eq!(
        recv_offset(&mut rx_b, Duration::from_secs(3)).await,
        Some(0)
    );
}

/// A standby attaching or detaching must not redeliver the active consumer's
/// in-flight messages; a signal for the active consumer itself still does.
#[tokio::test]
async fn reliable_standby_churn_does_not_redeliver() {
    let topic = "/default/failover_churn";
    let (ts, dispatcher) = reliable_failover_setup(topic).await;

    let (tx_a, mut rx_a) = mpsc::channel(8);
    let a = Consumer::new_with_stream(1, "a", 2, topic, "sub-fo", tx_a);
    let (tx_b, _rx_b) = mpsc::channel(8);
    let b = Consumer::new_with_stream(2, "b", 2, topic, "sub-fo", tx_b);
    dispatcher.add_consumer(a).await.unwrap();
    dispatcher.add_consumer(b).await.unwrap();
    dispatcher.ready().await;

    ts.store_message(make_msg(1, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(
        recv_offset(&mut rx_a, Duration::from_secs(2)).await,
        Some(0)
    );

    dispatcher.reset_pending(2).await.unwrap();
    assert_eq!(
        recv_offset(&mut rx_a, Duration::from_millis(400)).await,
        None,
        "standby churn redelivered to the active consumer"
    );

    dispatcher.reset_pending(1).await.unwrap();
    assert_eq!(
        recv_offset(&mut rx_a, Duration::from_secs(2)).await,
        Some(0)
    );
}

/// Non-reliable fail-over: the active stream closed, the message goes to the
/// connected standby instead of being dropped.
#[tokio::test]
async fn non_reliable_closed_active_hands_message_to_standby() {
    let dispatcher = Dispatcher::non_reliable_exclusive();
    let topic = "/default/failover_non_reliable";

    let (tx_a, rx_a) = mpsc::channel(8);
    let a = Consumer::new_with_stream(1, "a", 2, topic, "sub", tx_a);
    let (tx_b, mut rx_b) = mpsc::channel(8);
    let b = Consumer::new_with_stream(2, "b", 2, topic, "sub", tx_b);
    dispatcher.add_consumer(a).await.unwrap();
    dispatcher.add_consumer(b).await.unwrap();

    // The stream is gone but `a` is still marked connected.
    drop(rx_a);
    dispatcher
        .dispatch_message(make_msg(7, 0, topic))
        .await
        .expect("delivered to the standby");
    assert_eq!(
        recv_offset(&mut rx_b, Duration::from_secs(1)).await,
        Some(0)
    );
}

#[tokio::test]
async fn ensure_active_promotes_first_connected_in_arrival_order() {
    let topic = "/default/ensure_active";
    let (tx1, _rx1) = mpsc::channel(1);
    let (tx2, _rx2) = mpsc::channel(1);
    let (tx3, _rx3) = mpsc::channel(1);
    let c1 = Consumer::new_with_stream(1, "c1", 2, topic, "sub", tx1);
    let c2 = Consumer::new_with_stream(2, "c2", 2, topic, "sub", tx2);
    let c3 = Consumer::new_with_stream(3, "c3", 2, topic, "sub", tx3);

    let mut state = ExclusiveConsumerState::new();
    state.add_consumer(c1.clone());
    state.add_consumer(c2.clone());
    state.add_consumer(c3.clone());

    assert!(!state.ensure_active().await, "a connected active one stays");
    assert_eq!(state.active_consumer_id(), Some(1));

    c1.set_status_inactive().await;
    assert!(state.ensure_active().await);
    assert_eq!(state.active_consumer_id(), Some(2));

    c2.set_status_inactive().await;
    c3.set_status_inactive().await;
    assert!(!state.ensure_active().await, "nobody connected: no switch");
    assert_eq!(state.active_consumer_id(), Some(2));

    state.remove_consumer(2);
    assert!(!state.ensure_active().await);
    assert_eq!(
        state.active_consumer_id(),
        Some(1),
        "with no active consumer, the first registered one is kept"
    );
}

type ProtoRx = mpsc::Receiver<Result<danube_core::proto::StreamMessage, tonic::Status>>;

/// Offset and delivery count of the next message.
async fn recv_counted(rx: &mut ProtoRx, within: Duration) -> Option<(u64, u32)> {
    match timeout(within, rx.recv()).await {
        Ok(Some(Ok(m))) => m.msg_id.map(|id| (id.topic_offset, m.delivery_count)),
        _ => None,
    }
}

fn nack(topic: &str, sub: &str, offset: u64) -> crate::message::NackMessage {
    crate::message::NackMessage {
        request_id: offset,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic.to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: offset,
        },
        subscription_name: sub.to_string(),
        delay_ms: Some(0),
        reason: Some("test".to_string()),
    }
}

/// #264: each send counts: 1 on the first delivery, 2 after a nack, and the
/// count carries over when a standby takes the message over.
#[tokio::test]
async fn reliable_delivery_count_counts_each_send() {
    let topic = "/default/exclusive_delivery_count";
    let (ts, dispatcher) = reliable_failover_setup(topic).await;

    let (tx_a, mut rx_a) = mpsc::channel(8);
    let a = Consumer::new_with_stream(1, "a", 2, topic, "sub-fo", tx_a);
    let (tx_b, mut rx_b) = mpsc::channel(8);
    let b = Consumer::new_with_stream(2, "b", 2, topic, "sub-fo", tx_b);
    dispatcher.add_consumer(a.clone()).await.unwrap();
    dispatcher.add_consumer(b).await.unwrap();
    dispatcher.ready().await;

    ts.store_message(make_msg(1, 0, topic)).await.unwrap();
    dispatcher.wake_dispatch().unwrap();
    assert_eq!(
        recv_counted(&mut rx_a, Duration::from_secs(2)).await,
        Some((0, 1))
    );

    dispatcher
        .nack_message(nack(topic, "sub-fo", 0))
        .await
        .unwrap();
    assert_eq!(
        recv_counted(&mut rx_a, Duration::from_secs(3)).await,
        Some((0, 2))
    );

    // `a` goes away without acking: the standby gets the third attempt.
    a.set_status_inactive().await;
    drop(rx_a);
    dispatcher.reset_pending(1).await.unwrap();
    assert_eq!(
        recv_counted(&mut rx_b, Duration::from_secs(2)).await,
        Some((0, 3))
    );
}
