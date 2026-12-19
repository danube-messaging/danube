use std::collections::HashMap;
use std::time::Duration;

use danube_core::message::{MessageID, StreamMessage};
use danube_core::storage::{PersistentStorage, StartPosition};
use danube_persistent_storage::wal::{Wal, WalConfig};
use danube_persistent_storage::{TieredStorage, WalStorage};
use futures::StreamExt;
use tokio::time::timeout;

use crate::metadata_storage::MetadataStorage;
use crate::policies::Policies;
use crate::replicator::Replicator;
use crate::resources::TopicResources;
use crate::subscription::{
    SubscriptionFailurePolicy, SubscriptionOptions, SubscriptionPoisonPolicy, CONSUMER_EXPIRY,
};
use crate::topic::Topic;
use crate::topic::TopicStore;
use anyhow::Result as AnyResult;
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::MemoryStore;
use danube_schema::SchemaResources;
use serde_json::{Number, Value};
use std::sync::Arc;

fn mk_replicator() -> Arc<Replicator> {
    Arc::new(Replicator::new(0))
}

fn mk_policies(entries: &[(&str, u32)]) -> Policies {
    let mut map: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
    // Populate all required fields with defaults (0 means unlimited; message size default 10 MiB)
    map.insert(
        "max_producers_per_topic".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_subscriptions_per_topic".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_consumers_per_topic".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_consumers_per_subscription".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_publish_rate".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_subscription_dispatch_rate".to_string(),
        Value::Number(Number::from(0)),
    );
    map.insert(
        "max_message_size".to_string(),
        Value::Number(Number::from(10485760)),
    );
    // Override with provided entries
    for (k, v) in entries {
        map.insert((*k).to_string(), Value::Number(Number::from(*v as u64)));
    }
    Policies::from_hashmap(map).expect("valid policies map")
}

async fn mk_topic(name: &str) -> Topic {
    // In-memory metadata store for tests
    let mem = MemoryStore::new().await.expect("init memory store");
    let store = MetadataStorage::InMemory(mem);
    let topic_resources = TopicResources::new(store.clone());
    let schema_resources = SchemaResources::new(std::sync::Arc::new(store.clone())
        as std::sync::Arc<dyn danube_core::metadata::MetadataStore>);
    use crate::danube_service::metrics_collector::MetricsCollector;

    Topic::new(
        name,
        ConfigDispatchStrategy::NonReliable,
        None,
        topic_resources,
        schema_resources,
        Arc::new(MetricsCollector::new()),
        mk_replicator(),
        10,
    )
}

async fn mk_reliable_topic(name: &str) -> Topic {
    let mem = MemoryStore::new().await.expect("init memory store");
    let store = MetadataStorage::InMemory(mem);
    let topic_resources = TopicResources::new(store.clone());
    let schema_resources = SchemaResources::new(std::sync::Arc::new(store.clone())
        as std::sync::Arc<dyn danube_core::metadata::MetadataStore>);
    use crate::danube_service::metrics_collector::MetricsCollector;

    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        name.to_string(),
    ));

    Topic::new(
        name,
        ConfigDispatchStrategy::Reliable,
        Some(wal_storage),
        topic_resources,
        schema_resources,
        Arc::new(MetricsCollector::new()),
        mk_replicator(),
        10,
    )
}

fn sub_opts(sub: &str, consumer: &str, sub_type: i32) -> SubscriptionOptions {
    SubscriptionOptions {
        subscription_name: sub.to_string(),
        subscription_type: sub_type,
        consumer_id: None,
        consumer_name: consumer.to_string(),
        key_filters: Vec::new(),
        initial_position: Default::default(),
    }
}

#[tokio::test]
async fn ensure_subscription_failure_policy_does_not_backfill_default_dlq_topic() -> AnyResult<()> {
    let mem = MemoryStore::new().await.expect("init memory store");
    let store = MetadataStorage::InMemory(mem);
    let topic_resources = TopicResources::new(store);
    let topic_name = "/default/failure-policy-backfill";
    let subscription_name = "sub-a";

    let partial_policy = SubscriptionFailurePolicy {
        dead_letter_topic: None,
        ..SubscriptionFailurePolicy::default()
    };

    topic_resources
        .set_subscription_failure_policy(subscription_name, topic_name, &partial_policy)
        .await?;

    let ensured_policy = topic_resources
        .ensure_subscription_failure_policy(subscription_name, topic_name)
        .await?;
    let stored_policy = topic_resources
        .get_subscription_failure_policy(subscription_name, topic_name)
        .await?
        .expect("stored failure policy");

    assert_eq!(ensured_policy.dead_letter_topic, None);
    assert_eq!(stored_policy, ensured_policy);

    Ok(())
}

#[tokio::test]
async fn set_subscription_failure_policy_rejects_dead_letter_without_topic() {
    let mem = MemoryStore::new().await.expect("init memory store");
    let store = MetadataStorage::InMemory(mem);
    let topic_resources = TopicResources::new(store);

    let invalid_policy = SubscriptionFailurePolicy {
        dead_letter_topic: None,
        poison_policy: SubscriptionPoisonPolicy::DeadLetter,
        ..SubscriptionFailurePolicy::default()
    };

    let err = topic_resources
        .set_subscription_failure_policy(
            "sub-a",
            "/default/invalid-dead-letter-policy",
            &invalid_policy,
        )
        .await
        .expect_err("dead letter policy without topic should be rejected");

    assert!(err
        .to_string()
        .contains("dead_letter_topic must be configured when poison_policy is DeadLetter"));
}

#[tokio::test]
async fn reliable_subscription_materializes_with_persisted_failure_policy() -> AnyResult<()> {
    let topic_name = "/default/reliable-failure-policy";
    let topic = mk_reliable_topic(topic_name).await;

    let _ = topic
        .subscribe(topic_name, sub_opts("sub-a", "consumer-a", 0))
        .await?;

    let stored_policy = topic
        .resources_topic
        .get_subscription_failure_policy("sub-a", topic_name)
        .await?
        .expect("stored failure policy");

    let subscriptions = topic.subscriptions.read().await;
    let subscription = subscriptions.get("sub-a").expect("subscription exists");

    assert_eq!(subscription.failure_policy, stored_policy);
    assert_eq!(subscription.failure_policy.dead_letter_topic, None);
    assert_eq!(subscription.failure_policy.max_redelivery_count, 5);
    assert_eq!(subscription.failure_policy.ack_timeout_ms, 30_000);

    Ok(())
}

/// What this test validates
///
/// - Scenario: topic with `max_producers_per_topic = 2`.
/// - Expectation: creating two producers succeeds; the third creation fails with a policy error.
///
/// Why this matters
/// - Guards against producer fan-in over a single topic exhausting resources.
#[tokio::test]
async fn policy_limit_max_producers_per_topic() -> AnyResult<()> {
    let mut topic = mk_topic("/default/policy_producers").await;
    let pol = mk_policies(&[("max_producers_per_topic", 2)]);
    topic.policies_update(pol)?;

    let _ = topic.create_producer(1, "p1", 0).await?;
    let _ = topic.create_producer(2, "p2", 0).await?;
    let err = topic.create_producer(3, "p3", 0).await.unwrap_err();
    assert!(err.to_string().contains("Producer limit"));
    Ok(())
}

/// What this test validates
///
/// - Scenario: topic with `max_subscriptions_per_topic = 1`.
/// - Expectation: first subscription succeeds; second subscription creation is rejected.
///
/// Why this matters
/// - Caps the number of independent consumer groups on a topic.
#[tokio::test]
async fn policy_limit_max_subscriptions_per_topic() -> AnyResult<()> {
    let mut topic = mk_topic("/default/policy_subs").await;
    let pol = mk_policies(&[("max_subscriptions_per_topic", 1)]);
    topic.policies_update(pol)?;

    let _ = topic
        .subscribe("/default/policy_subs", sub_opts("s1", "c1", 1))
        .await?;
    let err = topic
        .subscribe("/default/policy_subs", sub_opts("s2", "c2", 1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Subscription limit"));
    Ok(())
}

/// What this test validates
///
/// - Scenario: topic with `max_consumers_per_subscription = 1`.
/// - Expectation: first consumer on a subscription succeeds; the second is rejected.
///
/// Why this matters
/// - Prevents accidental fan-out on a subscription intended to be limited (e.g., single active consumer).
#[tokio::test]
async fn policy_limit_max_consumers_per_subscription() -> AnyResult<()> {
    let mut topic = mk_topic("/default/policy_cons_per_sub").await;
    let pol = mk_policies(&[("max_consumers_per_subscription", 1)]);
    topic.policies_update(pol)?;

    let _ = topic
        .subscribe("/default/policy_cons_per_sub", sub_opts("s", "c1", 1))
        .await?;
    let err = topic
        .subscribe("/default/policy_cons_per_sub", sub_opts("s", "c2", 1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Consumer limit per subscription"));
    Ok(())
}

/// What this test validates
///
/// - Scenario: topic with `max_consumers_per_topic = 2` total across subscriptions.
/// - Expectation: two consumers across any subs succeed; the third consumer is rejected.
///
/// Why this matters
/// - Protects topic-level dispatch and state from excessive concurrent consumers.
#[tokio::test]
async fn policy_limit_max_consumers_per_topic() -> AnyResult<()> {
    let mut topic = mk_topic("/default/policy_cons_per_topic").await;
    let pol = mk_policies(&[("max_consumers_per_topic", 2)]);
    topic.policies_update(pol)?;

    let _ = topic
        .subscribe("/default/policy_cons_per_topic", sub_opts("s1", "c1", 1))
        .await?;
    let _ = topic
        .subscribe("/default/policy_cons_per_topic", sub_opts("s2", "c2", 1))
        .await?;
    let err = topic
        .subscribe("/default/policy_cons_per_topic", sub_opts("s3", "c3", 1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Consumer limit per topic"));
    Ok(())
}

/// What this test validates
///
/// - Scenario: topic with `max_message_size = 8` bytes.
/// - Expectation: publish of a 9-byte payload is rejected before dispatch/persist.
///
/// Why this matters
/// - Prevents oversize messages from consuming bandwidth/storage and violating limits.
#[tokio::test]
async fn policy_limit_max_message_size() -> AnyResult<()> {
    use danube_core::message::MessageID;

    let mut topic = mk_topic("/default/policy_msg_size").await;
    let pol = mk_policies(&[("max_message_size", 8)]); // 8 bytes
    topic.policies_update(pol)?;

    // Need a producer attached for publish
    let _ = topic.create_producer(42, "p", 0).await?;

    // Build a message exceeding size
    let msg = StreamMessage {
        request_id: 1,
        msg_id: MessageID {
            producer_id: 42,
            topic_name: "/default/policy_msg_size".to_string(),
            broker_addr: "127.0.0.1:0".to_string(),
            topic_offset: 0,
        },
        payload: b"too-large".to_vec().into(), // 9 bytes
        publish_time: 0,
        producer_name: "p".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id: None,
        schema_version: None,
        routing_key: None,
        delivery_count: 0,
    };

    let err = topic.publish_message_async(msg).await.unwrap_err();
    assert!(err.to_string().contains("Message size"));
    Ok(())
}

fn make_msg(i: u64, topic: &str) -> StreamMessage {
    StreamMessage {
        request_id: i,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: topic.to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: i,
        },
        payload: format!("wal-hello-{}", i).into_bytes().into(),
        publish_time: 0,
        producer_name: "producer-wal".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id: None,
        schema_version: None,
        routing_key: None,
        delivery_count: 0,
    }
}

/// What this test validates
///
/// - Scenario: append three messages and read from offset 1.
/// - Expectation: reader yields only messages at offsets 1 and 2.
///
/// Why this matters
/// - Ensures TopicStore correctly addresses WAL by absolute offsets.
#[tokio::test]
async fn topic_store_wal_store_and_read_from_offset() {
    // Temp WAL (file-backed in temp dir)
    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        "/default/topic_store_offset".to_string(),
    ));

    let topic = "/default/topic_store_offset";
    let ts = TopicStore::new(topic.to_string(), wal_storage);

    // Store messages offsets 0..2
    ts.store_message(make_msg(0, topic)).await.unwrap();
    ts.store_message(make_msg(1, topic)).await.unwrap();
    ts.store_message(make_msg(2, topic)).await.unwrap();

    // Read from offset 1, expect messages 1 and 2
    let mut stream = ts
        .create_reader(StartPosition::Offset(1))
        .await
        .expect("reader");

    let m1 = stream.next().await.expect("msg1").expect("ok");
    let m2 = stream.next().await.expect("msg2").expect("ok");

    assert_eq!(m1.payload.as_ref(), b"wal-hello-1");
    assert_eq!(m2.payload.as_ref(), b"wal-hello-2");
}

/// What this test validates
///
/// - Scenario: start a reader at `Latest`, then append two messages.
/// - Expectation: reader yields only messages appended after the reader was created.
///
/// Why this matters
/// - Confirms tailing semantics required by subscribers joining an active topic.
#[tokio::test]
async fn topic_store_wal_latest_tailing() {
    // Temp WAL (file-backed in temp dir)
    let wal = Wal::with_config(WalConfig::default())
        .await
        .expect("create wal");
    let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
        WalStorage::from_wal(wal),
        None,
        None,
        "/default/topic_store_latest".to_string(),
    ));

    let topic = "/default/topic_store_latest";
    let ts = TopicStore::new(topic.to_string(), wal_storage);

    // Tail from Latest; append afterwards
    let mut stream = ts
        .create_reader(StartPosition::Latest)
        .await
        .expect("reader");

    // Append after subscribing
    ts.store_message(make_msg(10, topic)).await.unwrap();
    ts.store_message(make_msg(11, topic)).await.unwrap();

    let m1 = stream.next().await.expect("msg1").expect("ok");
    let m2 = stream.next().await.expect("msg2").expect("ok");

    assert_eq!(m1.payload.as_ref(), b"wal-hello-10");
    assert_eq!(m2.payload.as_ref(), b"wal-hello-11");
}

#[tokio::test]
async fn non_reliable_topic_publish_does_not_stall_on_full_subscription() -> AnyResult<()> {
    let topic_name = "/default/non_reliable_full_sub";
    let topic = mk_topic(topic_name).await;

    let _ = topic.create_producer(1, "p1", 0).await?;

    let slow_consumer_id = topic
        .subscribe(topic_name, sub_opts("slow-sub", "slow-consumer", 0))
        .await?;
    let fast_consumer_id = topic
        .subscribe(topic_name, sub_opts("fast-sub", "fast-consumer", 0))
        .await?;

    let (slow_consumer, fast_consumer) = {
        let subs = topic.subscriptions.read().await;
        let slow = subs
            .get("slow-sub")
            .and_then(|sub| sub.get_consumer(slow_consumer_id))
            .expect("slow consumer");
        let fast = subs
            .get("fast-sub")
            .and_then(|sub| sub.get_consumer(fast_consumer_id))
            .expect("fast consumer");
        (slow, fast)
    };

    let (slow_tx, mut slow_rx) = tokio::sync::mpsc::channel(4);
    let (fast_tx, mut fast_rx) = tokio::sync::mpsc::channel(4);
    slow_consumer.attach_stream(slow_tx.clone()).await;
    fast_consumer.attach_stream(fast_tx).await;

    for i in 0..4u64 {
        let proto_msg: danube_core::proto::StreamMessage = make_msg(9000 + i, topic_name).into();
        slow_tx
            .try_send(Ok(proto_msg))
            .expect("fill slow consumer channel");
    }

    timeout(
        Duration::from_millis(100),
        topic.publish_message_async(make_msg(9001, topic_name)),
    )
    .await
    .expect("publish should not block")?;

    let fast_msg = {
        let res = timeout(Duration::from_secs(1), fast_rx.recv())
            .await
            .expect("timely fast recv")
            .expect("fast consumer message")
            .expect("ok");
        res
    };
    assert_eq!(fast_msg.request_id, 9001);

    {
        for i in 0..4u64 {
            let msg = timeout(Duration::from_secs(1), slow_rx.recv())
                .await
                .expect("timely slow recv")
                .expect("slow filler message")
                .expect("ok");
            assert_eq!(msg.request_id, 9000 + i);
        }

        let second = timeout(Duration::from_millis(50), slow_rx.recv()).await;
        assert!(
            second.is_err(),
            "slow consumer should not receive published message"
        );
    }

    Ok(())
}

/// #261: an exclusive subscription accepts a different consumer once the holder
/// is gone, and not before.
#[tokio::test(start_paused = true)]
async fn exclusive_accepts_new_consumer_after_holder_expires() {
    let topic_name = "/default/exclusive_expiry";
    let topic = mk_topic(topic_name).await;
    topic
        .subscribe(topic_name, sub_opts("ex", "holder", 0))
        .await
        .expect("holder subscribes");

    assert!(
        topic
            .subscribe(topic_name, sub_opts("ex", "other", 0))
            .await
            .is_err(),
        "holder is within its grace period"
    );
    assert!(topic
        .remove_expired_consumers(CONSUMER_EXPIRY)
        .await
        .is_empty());

    tokio::time::advance(CONSUMER_EXPIRY + Duration::from_secs(1)).await;
    assert_eq!(
        topic.remove_expired_consumers(CONSUMER_EXPIRY).await.len(),
        1
    );
    topic
        .subscribe(topic_name, sub_opts("ex", "other", 0))
        .await
        .expect("holder expired: a new consumer is accepted");
    assert_eq!(topic.get_consumer_count().await, 1);
}

/// #261: a fail-over consumer that keeps sending health checks is kept, one that
/// stopped is removed; the subscription itself stays.
#[tokio::test(start_paused = true)]
async fn expiry_keeps_live_consumers_and_the_subscription() {
    let topic_name = "/default/failover_expiry";
    let topic = mk_reliable_topic(topic_name).await;
    let gone = topic
        .subscribe(topic_name, sub_opts("fo", "gone", 2))
        .await
        .unwrap();
    let live = topic
        .subscribe(topic_name, sub_opts("fo", "live", 2))
        .await
        .unwrap();

    tokio::time::advance(Duration::from_secs(20)).await;
    {
        let subs = topic.subscriptions.read().await;
        subs.get("fo").unwrap().get_consumer(live).unwrap().touch();
    }
    tokio::time::advance(Duration::from_secs(15)).await;

    assert_eq!(
        topic.remove_expired_consumers(CONSUMER_EXPIRY).await,
        vec![gone]
    );
    let subs = topic.subscriptions.read().await;
    let sub = subs.get("fo").expect("subscription kept");
    assert!(sub.get_consumer(live).is_some());
    assert!(sub.get_consumer(gone).is_none());
}

#[tokio::test]
async fn reliable_subscription_loads_dispatch_config_and_applies_live_updates() -> AnyResult<()> {
    let topic_name = "/default/live-sub-config";
    let topic = mk_reliable_topic(topic_name).await;

    // Pre-configure dispatch_config before subscription materializes.
    topic
        .resources_topic
        .set_subscription_dispatch_config("sub-a", topic_name, 3)
        .await?;

    let _ = topic
        .subscribe(topic_name, sub_opts("sub-a", "c1", 1))
        .await?;

    {
        let subs = topic.subscriptions.read().await;
        let sub = subs.get("sub-a").expect("subscription exists");
        assert_eq!(sub.max_unacked_messages, 3);
    }

    let updated = SubscriptionFailurePolicy {
        max_redelivery_count: 2,
        ack_timeout_ms: 10_000,
        base_redelivery_delay_ms: 200,
        max_redelivery_delay_ms: 1_000,
        poison_policy: SubscriptionPoisonPolicy::Drop,
        ..SubscriptionFailurePolicy::new(topic_name)
    };
    topic
        .resources_topic
        .set_subscription_failure_policy("sub-a", topic_name, &updated)
        .await?;
    topic
        .update_subscription_failure_policy("sub-a", updated.clone())
        .await;
    topic.update_subscription_max_unacked("sub-a", 7).await;

    // Reconnecting / adding a second consumer on the same Shared subscription must keep both updates.
    let _ = topic
        .subscribe(topic_name, sub_opts("sub-a", "c2", 1))
        .await?;

    let stored = topic
        .resources_topic
        .get_subscription_failure_policy("sub-a", topic_name)
        .await?
        .expect("stored policy");
    assert_eq!(stored, updated);

    let subs = topic.subscriptions.read().await;
    let sub = subs.get("sub-a").expect("subscription exists");
    assert_eq!(sub.failure_policy, updated);
    assert_eq!(sub.max_unacked_messages, 7);

    Ok(())
}

#[tokio::test]
async fn live_failure_policy_update_enforces_lower_limit_and_unblocks_poison() -> AnyResult<()> {
    let topic_name = "/default/live-policy-dispatch";
    let topic = mk_reliable_topic(topic_name).await;

    // Set max_unacked_messages = 1 so offset 1 waits behind offset 0 until resolved.
    topic
        .resources_topic
        .set_subscription_dispatch_config("sub-live", topic_name, 1)
        .await?;

    // Subscribe first with default policy (max_redelivery_count=5, poison_policy=Block).
    let consumer_id = topic
        .subscribe(topic_name, sub_opts("sub-live", "c1", 0))
        .await?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    {
        let subs = topic.subscriptions.read().await;
        let consumer = subs
            .get("sub-live")
            .unwrap()
            .get_consumer(consumer_id)
            .unwrap();
        let _ = consumer.attach_stream(tx).await;
    }

    // Lower max_redelivery_count from 5 -> 2 on the active dispatcher while staying in Block.
    let lower_limit = SubscriptionFailurePolicy {
        max_redelivery_count: 2,
        ack_timeout_ms: 5_000,
        base_redelivery_delay_ms: 50,
        max_redelivery_delay_ms: 50,
        poison_policy: SubscriptionPoisonPolicy::Block,
        ..SubscriptionFailurePolicy::new(topic_name)
    };
    topic
        .update_subscription_failure_policy("sub-live", lower_limit)
        .await;

    let store = topic.topic_store().expect("reliable topic store");
    let first = make_msg(0, topic_name);
    let second = make_msg(1, topic_name);
    store.store_message(first).await?;
    store.store_message(second).await?;
    {
        let subs = topic.subscriptions.read().await;
        subs.get("sub-live")
            .unwrap()
            .dispatcher
            .as_ref()
            .unwrap()
            .wake_dispatch()?;
    }

    // Expect exactly 3 deliveries (1 initial + 2 retries), then Block halts offset 1.
    for expected_count in 1..=3u32 {
        let msg = timeout(Duration::from_secs(5), rx.recv())
            .await?
            .expect("expected delivery")
            .expect("stream item ok");
        let msg_id = msg.msg_id.expect("msg_id");
        assert_eq!(msg_id.topic_offset, 0);
        assert_eq!(msg.delivery_count, expected_count);
        topic
            .nack_message(crate::message::NackMessage {
                request_id: msg.request_id,
                msg_id: MessageID {
                    producer_id: msg_id.producer_id,
                    topic_name: msg_id.topic_name,
                    broker_addr: msg_id.broker_addr,
                    topic_offset: msg_id.topic_offset,
                },
                subscription_name: "sub-live".to_string(),
                delay_ms: Some(0),
                reason: Some("fail".to_string()),
            })
            .await?;
    }

    // Offset 1 must stay blocked while poison_policy is Block.
    assert!(timeout(Duration::from_millis(300), rx.recv())
        .await
        .is_err());

    // Switch Block -> Drop live: offset 0 is skipped and offset 1 arrives without restart.
    let drop_policy = SubscriptionFailurePolicy {
        max_redelivery_count: 2,
        ack_timeout_ms: 5_000,
        base_redelivery_delay_ms: 50,
        max_redelivery_delay_ms: 50,
        poison_policy: SubscriptionPoisonPolicy::Drop,
        ..SubscriptionFailurePolicy::new(topic_name)
    };
    topic
        .update_subscription_failure_policy("sub-live", drop_policy)
        .await;

    let next = timeout(Duration::from_secs(5), rx.recv())
        .await?
        .expect("offset 1 should arrive after switching Block -> Drop")
        .expect("stream item ok");
    assert_eq!(next.msg_id.expect("msg_id").topic_offset, 1);

    Ok(())
}

#[tokio::test]
async fn topic_manager_subscribe_does_not_overwrite_stored_failure_policy() -> AnyResult<()> {
    let tmp = tempfile::tempdir()?;
    let mem = MemoryStore::new().await.expect("init memory store");
    let store = MetadataStorage::InMemory(mem.clone());
    let resources = Arc::new(crate::resources::Resources::new(
        store.clone(),
        None,
        Vec::new(),
    ));
    let factory = danube_persistent_storage::StorageFactory::new(
        danube_persistent_storage::StorageFactoryConfig::local(
            WalConfig {
                dir: Some(tmp.path().join("wal")),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        Arc::new(mem),
    );
    let manager = crate::topic_control::TopicManager::new(
        1,
        Arc::new(crate::topic_registry::TopicRegistry::new(None)),
        factory,
        resources.clone(),
        crate::topic_control::ProducerRegistry::new(),
        crate::topic_control::ConsumerRegistry::new(),
        Arc::new(crate::danube_service::metrics_collector::MetricsCollector::new()),
        mk_replicator(),
        10,
    );
    let topic_name = "/default/no-overwrite-sub";
    resources
        .topic
        .add_topic_delivery(topic_name, ConfigDispatchStrategy::Reliable)
        .await?;
    let _ = manager.ensure_local(topic_name).await?;

    let c1 = manager
        .subscribe(topic_name.to_string(), sub_opts("workers", "c1", 1))
        .await?;

    let custom = SubscriptionFailurePolicy {
        max_redelivery_count: 2,
        ack_timeout_ms: 10_000,
        base_redelivery_delay_ms: 500,
        max_redelivery_delay_ms: 2_000,
        poison_policy: SubscriptionPoisonPolicy::Drop,
        ..SubscriptionFailurePolicy::new(topic_name)
    };
    resources
        .topic
        .set_subscription_failure_policy("workers", topic_name, &custom)
        .await?;
    let _ = manager.close_consumer(c1).await?;

    // Clean reconnect via TopicManager must not revert Raft back to the stale in-memory default.
    let _c2 = manager
        .subscribe(topic_name.to_string(), sub_opts("workers", "c2", 1))
        .await?;

    let stored = resources
        .topic
        .get_subscription_failure_policy("workers", topic_name)
        .await?
        .expect("stored policy");
    assert_eq!(stored, custom);

    Ok(())
}
