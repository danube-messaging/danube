use anyhow::{anyhow, Result};
use danube_core::{
    dispatch_strategy::ConfigDispatchStrategy,
    message::StreamMessage,
    storage::{PersistentStorage, StartPosition, TopicStream},
};
use danube_schema::{SchemaResources, TopicSchemaContext};
use dashmap::DashMap;
use metrics::{counter, gauge, histogram};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tokio::time::Duration;
use tracing::{debug, warn};

use crate::{
    broker_metrics::{
        TOPIC_ACTIVE_SUBSCRIPTIONS, TOPIC_BYTES_IN_TOTAL, TOPIC_MESSAGES_IN_TOTAL,
        TOPIC_MESSAGE_SIZE_BYTES,
    },
    danube_service::metrics_collector::{MetricsCollector, TopicMetricsSnapshot},
    dispatcher::{pending_delivery::CancelledRootsCache, DispatchStrategy, Dispatcher},
    message::{AckMessage, NackMessage},
    policies::Policies,
    producer::Producer,
    rate_limiter::RateLimiter,
    replicator::Replicator,
    resources::TopicResources,
    subscription::{Subscription, SubscriptionFailurePolicy, SubscriptionOptions},
};

#[cfg(test)]
#[path = "topic_tests.rs"]
mod topic_tests;

pub(crate) static SYSTEM_TOPIC: &str = "/system/_events_topic";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TopicState {
    Active,
    Draining,
    Closed,
}

// Topic
//
// Manage its own producers and subscriptions. This includes maintaining the state of producers
// and subscriptions and handling message publishing and consumption.
//
// Topics are responsible for accepting messages from producers
// and ensuring they are delivered to the correct subscriptions.
//
// Topics string representation:  /{namespace}/{topic-name}
//
#[derive(Debug)]
pub(crate) struct Topic {
    pub(crate) topic_name: String,
    // Schema context encapsulating all schema-related functionality
    schema_context: TopicSchemaContext,
    // Topic-level policies
    pub(crate) topic_policies: Option<Policies>,
    // subscription_name -> Subscription
    pub(crate) subscriptions: RwLock<HashMap<String, Subscription>>,
    // the producers currently connected to this topic, producer_id -> Producer
    pub(crate) producers: DashMap<u64, Producer>,
    // Ingress counters for LoadReport and monitoring (lock-free)
    pub(crate) messages_in: AtomicU64,
    pub(crate) bytes_in: AtomicU64,
    // the retention strategy for the topic, Reliable vs NonReliable
    pub(crate) dispatch_strategy: DispatchStrategy,
    // handle to metadata topic resources for cleanup operations
    resources_topic: TopicResources,
    // unified dispatcher TopicStore facade (per-topic WAL/Cloud access)
    topic_store: Option<TopicStore>,
    replicator: Arc<Replicator>,
    // topic state for orchestrations like unload
    state: Mutex<TopicState>,
    // optional topic-level publish rate limiter (messages/sec)
    pub(crate) publish_rate_limiter: Option<Arc<RateLimiter>>,
    // metrics collector for LoadReport
    metrics_collector: Arc<MetricsCollector>,
    // cluster-wide default for max_unacked_messages (from dispatch config)
    default_max_unacked_messages: usize,
    // Pre-registered ingress counters for zero-allocation hot path
    messages_in_counter: metrics::Counter,
    bytes_in_counter: metrics::Counter,
    cancelled_roots: Arc<CancelledRootsCache>,
}

impl Topic {
    pub(crate) fn new(
        topic_name: &str,
        dispatch_strategy: ConfigDispatchStrategy,
        storage: Option<Arc<dyn PersistentStorage>>,
        resources_topic: TopicResources,
        resources_schema: SchemaResources,
        metrics_collector: Arc<MetricsCollector>,
        replicator: Arc<Replicator>,
        default_max_unacked_messages: usize,
    ) -> Self {
        let topic_store = storage.map(|s| TopicStore::new(topic_name.to_string(), s));
        let dispatch_strategy = match dispatch_strategy {
            ConfigDispatchStrategy::NonReliable => DispatchStrategy::NonReliable,
            ConfigDispatchStrategy::Reliable => DispatchStrategy::Reliable,
        };

        let messages_in_counter = counter!(
            TOPIC_MESSAGES_IN_TOTAL.name,
            "topic" => topic_name.to_string()
        );
        let bytes_in_counter = counter!(
            TOPIC_BYTES_IN_TOTAL.name,
            "topic" => topic_name.to_string()
        );

        Topic {
            topic_name: topic_name.into(),
            schema_context: TopicSchemaContext::new(resources_schema),
            topic_policies: None,
            subscriptions: RwLock::new(HashMap::new()),
            producers: DashMap::new(),
            messages_in: AtomicU64::new(0),
            bytes_in: AtomicU64::new(0),
            dispatch_strategy,
            resources_topic,
            topic_store,
            replicator,
            state: Mutex::new(TopicState::Active),
            publish_rate_limiter: None,
            metrics_collector,
            default_max_unacked_messages,
            messages_in_counter,
            bytes_in_counter,
            cancelled_roots: Arc::new(CancelledRootsCache::new()),
        }
    }

    /// Get current producer count for metrics
    pub(crate) async fn get_producer_count(&self) -> usize {
        self.producers.len()
    }

    /// Get current consumer count for metrics (across all subscriptions)
    pub(crate) async fn get_consumer_count(&self) -> usize {
        let subscriptions = self.subscriptions.read().await;
        subscriptions.values().map(|sub| sub.consumer_count()).sum()
    }

    /// Access the underlying `TopicStore` if persistent storage is attached.
    pub(crate) fn topic_store(&self) -> Option<&TopicStore> {
        self.topic_store.as_ref()
    }

    /// Inspect live subscription diagnostics on this topic.
    /// Returns `(active_consumer_count, max_unacked_messages, wal_head, failure_policy)`.
    /// Live window state of a subscription's reliable dispatcher. `None` when the
    /// subscription is not loaded here, is non-reliable, or the dispatcher does not
    /// answer within a second.
    pub(crate) async fn subscription_window_status(
        &self,
        sub_name: &str,
    ) -> Option<crate::dispatcher::commands::WindowStatus> {
        // Clone the handle so the lock is not held while the dispatcher answers.
        let dispatcher = {
            let subs = self.subscriptions.read().await;
            subs.get(sub_name)?.dispatcher.clone()?
        };
        dispatcher.window_status().await
    }

    pub(crate) async fn inspect_subscription(
        &self,
        sub_name: &str,
    ) -> Option<(usize, usize, u64, SubscriptionFailurePolicy)> {
        let subs = self.subscriptions.read().await;
        let sub = subs.get(sub_name)?;
        let mut active_consumers = 0usize;
        for consumer in sub.consumers.values() {
            if consumer.get_status().await {
                active_consumers += 1;
            }
        }
        let wal_head = self
            .topic_store
            .as_ref()
            .map(|s| s.current_offset())
            .unwrap_or(0);
        Some((
            active_consumers,
            sub.max_unacked_messages,
            wal_head,
            sub.failure_policy.clone(),
        ))
    }

    /// Names of subscriptions currently materialized on this topic.
    pub(crate) async fn subscription_names(&self) -> Vec<String> {
        self.subscriptions.read().await.keys().cloned().collect()
    }

    /// Apply an updated failure policy to a materialized subscription and its dispatcher.
    pub(crate) async fn update_subscription_failure_policy(
        &self,
        subscription_name: &str,
        policy: SubscriptionFailurePolicy,
    ) {
        let dispatcher = {
            let mut subs = self.subscriptions.write().await;
            let Some(sub) = subs.get_mut(subscription_name) else {
                return;
            };
            sub.failure_policy = policy.clone();
            sub.dispatcher.clone()
        };
        if let Some(dispatcher) = dispatcher {
            if let Err(err) = dispatcher.update_failure_policy(policy).await {
                warn!(
                    topic = %self.topic_name,
                    subscription = %subscription_name,
                    error = %err,
                    "failed to push updated failure policy to dispatcher"
                );
            }
        }
    }

    /// Apply an updated `max_unacked_messages` window size to a materialized subscription
    /// and its dispatcher.
    pub(crate) async fn update_subscription_max_unacked(
        &self,
        subscription_name: &str,
        max_unacked: usize,
    ) {
        let dispatcher = {
            let mut subs = self.subscriptions.write().await;
            let Some(sub) = subs.get_mut(subscription_name) else {
                return;
            };
            sub.max_unacked_messages = max_unacked.max(1);
            sub.dispatcher.clone()
        };
        if let Some(dispatcher) = dispatcher {
            if let Err(err) = dispatcher.update_max_unacked(max_unacked).await {
                warn!(
                    topic = %self.topic_name,
                    subscription = %subscription_name,
                    error = %err,
                    "failed to push updated max_unacked_messages to dispatcher"
                );
            }
        }
    }

    /// Get subscription count for metrics
    #[allow(dead_code)]
    pub(crate) async fn get_subscription_count(&self) -> usize {
        self.subscriptions.read().await.len()
    }

    /// Returns a snapshot of topic metrics for LoadReport generation
    pub(crate) async fn metrics_snapshot(&self) -> TopicMetricsSnapshot {
        let total_backlog_messages = self.compute_total_backlog().await;
        TopicMetricsSnapshot {
            messages_in_total: self.messages_in.load(Ordering::Relaxed),
            bytes_in_total: self.bytes_in.load(Ordering::Relaxed),
            active_producers: self.producers.len(),
            active_consumers: self.get_consumer_count().await,
            active_subscriptions: self.subscriptions.read().await.len(),
            total_backlog_messages,
        }
    }

    /// Compute total unacknowledged backlog messages summed across reliable subscriptions.
    pub(crate) async fn compute_total_backlog(&self) -> u64 {
        let Some(ref store) = self.topic_store else {
            return 0;
        };
        let wal_head = store.current_offset();
        if wal_head == 0 {
            return 0;
        }
        let sub_names: Vec<String> = {
            let subs = self.subscriptions.read().await;
            subs.keys().cloned().collect()
        };
        let mut total_lag = 0u64;
        for sub_name in sub_names {
            match self
                .resources_topic
                .get_subscription_cursor(&sub_name, &self.topic_name)
                .await
            {
                Ok(Some(cursor)) => {
                    let lag = wal_head.saturating_sub(1).saturating_sub(cursor);
                    total_lag = total_lag.saturating_add(lag);
                }
                Ok(None) => {
                    total_lag = total_lag.saturating_add(wal_head);
                }
                Err(_) => {}
            }
        }
        total_lag
    }

    #[allow(unused_assignments)]
    pub(crate) async fn create_producer(
        &self,
        producer_id: u64,
        producer_name: &str,
        producer_access_mode: i32,
    ) -> Result<serde_json::Value> {
        // Policy: max_producers_per_topic
        self.can_add_producer().await?;
        let new_producer = Producer::new(
            producer_id,
            producer_name.into(),
            self.topic_name.clone(),
            producer_access_mode,
        );
        let producer_config = serde_json::to_value(&new_producer)?;

        match self.producers.entry(producer_id) {
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(new_producer);
            }
            dashmap::mapref::entry::Entry::Occupied(entry) => {
                debug!(producer_id = %entry.key(), topic = %self.topic_name, "producer already exists");
                return Err(anyhow!(" the producer already exist"));
            }
        }
        Ok(producer_config)
    }

    // Close this topic - disconnect all producers and subscriptions associated with this topic
    pub(crate) async fn close(&self) -> Result<(Vec<u64>, Vec<u64>)> {
        self.close_with(true).await
    }

    /// Close the topic. `persist: false` disconnects producers and consumers
    /// without writing any subscription progress (topic lost to another owner).
    pub(crate) async fn close_with(&self, persist: bool) -> Result<(Vec<u64>, Vec<u64>)> {
        let mut disconnected_producers = Vec::new();
        let mut disconnected_consumers = Vec::new();

        // Disconnect all the topic producers
        {
            for mut entry in self.producers.iter_mut() {
                let producer_id = entry.value_mut().disconnect();
                disconnected_producers.push(producer_id);
            }

            // Update metrics collector after disconnect
            self.metrics_collector
                .set_producer_count(&self.topic_name, 0)
                .await;
        }

        // Disconnect all the topic subscriptions
        let mut subs_guard = self.subscriptions.write().await;
        for (_, subscription) in subs_guard.iter_mut() {
            let mut consumers = subscription.disconnect(persist).await?;
            disconnected_consumers.append(&mut consumers);
        }

        // Update metrics collector after disconnect
        self.metrics_collector
            .set_consumer_count(&self.topic_name, 0)
            .await;
        self.metrics_collector
            .set_subscription_count(&self.topic_name, 0)
            .await;

        // Decrement subscriptions gauge for all existing
        let subs_len = subs_guard.len();
        if subs_len > 0 {
            gauge!(TOPIC_ACTIVE_SUBSCRIPTIONS.name, "topic" => self.topic_name.clone())
                .decrement(subs_len as f64);
        }

        Ok((disconnected_producers, disconnected_consumers))
    }

    //publish message async
    pub(crate) async fn publish_message_async(&self, stream_message: StreamMessage) -> Result<()> {
        // Block publishes when draining
        {
            let state = self.state.lock().await;
            if *state == TopicState::Draining || *state == TopicState::Closed {
                return Err(anyhow!(
                    "Topic {} is draining or closed; retry lookup/moved",
                    self.topic_name
                ));
            }
        }
        //Publish rate limiting (if configured)
        if let Some(lim) = &self.publish_rate_limiter {
            if !lim.try_acquire(1).await {
                warn!(
                    topic = %self.topic_name,
                    "publish rate limit exceeded (warn-only)"
                );
            }
        }
        // Record message size distribution early (bytes)
        histogram!(
            TOPIC_MESSAGE_SIZE_BYTES.name,
            "topic" => self.topic_name.clone()
        )
        .record(stream_message.payload.len() as f64);

        // Policy: max_message_size
        self.validate_message_size(stream_message.payload.len())?;

        // Schema validation (if enabled)
        self.schema_context
            .validate_message(&stream_message, &self.topic_name)
            .await?;

        let producer_id = stream_message.msg_id.producer_id;
        if !self.producers.contains_key(&producer_id) {
            return Err(anyhow!(
                "the producer with id {} is not attached to topic name: {}",
                producer_id,
                self.topic_name
            ));
        }

        // Update ingress counters (topic only) - zero allocation fast path
        self.messages_in_counter.increment(1);
        self.bytes_in_counter
            .increment(stream_message.payload.len() as u64);

        // Update internal atomic counters for LoadReport (lock-free)
        self.messages_in.fetch_add(1, Ordering::Relaxed);
        self.bytes_in
            .fetch_add(stream_message.payload.len() as u64, Ordering::Relaxed);

        // Process message based on dispatch strategy
        match &self.dispatch_strategy {
            DispatchStrategy::NonReliable => {
                self.dispatch_to_subscriptions_async(stream_message).await
            }
            DispatchStrategy::Reliable => {
                // Reliable: persist first, notify only on success (WAL append)
                if let Some(store) = &self.topic_store {
                    store.store_message(stream_message).await?;
                } else {
                    return Err(anyhow!("WAL is not configured for a reliable topic"));
                }

                self.wake_reliable_dispatchers().await;
                Ok(())
            }
        }
    }

    // Helper method for async subscription dispatch (non-reliable only).
    // Marks subscriptions idle on dispatch failure; never deletes subscriptions inline.
    // Cleanup is handled by the background subscription removal.
    //
    // Uses a snapshot-dispatch-mark pattern so the subscriptions lock is NOT held
    // during the actual channel round-trips, allowing subscribe/validate to proceed.
    async fn dispatch_to_subscriptions_async(&self, stream_message: StreamMessage) -> Result<()> {
        // Phase 1: snapshot dispatchers under lock (cheap clone — just channel handles)
        let targets: Vec<(String, Dispatcher)> = {
            let subs = self.subscriptions.read().await;
            subs.iter()
                .filter_map(|(name, sub)| {
                    sub.dispatcher.as_ref().map(|d| (name.clone(), d.clone()))
                })
                .collect()
        };
        // lock dropped here

        // Phase 2: dispatch without holding the lock
        let mut idle_names: Vec<String> = Vec::new();
        for (name, dispatcher) in &targets {
            if let Err(err) = dispatcher.dispatch_message(stream_message.clone()).await {
                debug!(
                    subscription = %name,
                    topic = %self.topic_name,
                    error = %err,
                    "dispatch failed, marking subscription idle"
                );
                idle_names.push(name.clone());
            }
        }

        // Phase 3: re-lock only to mark failures idle
        if !idle_names.is_empty() {
            let mut subs = self.subscriptions.write().await;
            for name in &idle_names {
                if let Some(sub) = subs.get_mut(name) {
                    sub.mark_idle();
                }
            }
        }

        Ok(())
    }

    /// Transition topic to Draining: new publishes will be rejected.
    pub(crate) async fn unavailable_topic(&self) {
        let mut st = self.state.lock().await;
        *st = TopicState::Draining;
    }

    // Note: pausing is handled via dispatcher disconnect on each subscription.

    // Best-effort deletion of subscription from metadata store
    async fn delete_subscription_metadata(&self, subscription_name: &str) {
        let topic_res = self.resources_topic.clone();
        let _ = topic_res
            .delete_subscription(subscription_name, &self.topic_name)
            .await;
    }

    async fn wake_reliable_dispatchers(&self) {
        let dispatchers: Vec<Dispatcher> = {
            let subscriptions = self.subscriptions.read().await;
            subscriptions
                .values()
                .filter_map(|subscription| subscription.dispatcher.clone())
                .collect()
        };

        for dispatcher in dispatchers {
            if let Err(err) = dispatcher.wake_dispatch() {
                debug!(
                    topic = %self.topic_name,
                    error = %err,
                    "failed to wake reliable dispatcher"
                );
            }
        }
    }

    pub(crate) async fn ack_message(&self, ack_msg: AckMessage) -> Result<()> {
        let subscriptions = self.subscriptions.read().await;
        let subscription = subscriptions
            .get(ack_msg.subscription_name.as_str())
            .ok_or_else(|| anyhow!("Subscription not found"))?;
        subscription.ack_message(ack_msg).await?;
        Ok(())
    }

    pub(crate) async fn nack_message(&self, nack_msg: NackMessage) -> Result<()> {
        let subscriptions = self.subscriptions.read().await;
        let subscription = subscriptions
            .get(nack_msg.subscription_name.as_str())
            .ok_or_else(|| anyhow!("Subscription not found"))?;
        subscription.nack_message(nack_msg).await?;
        Ok(())
    }

    pub(crate) async fn extend_visibility(
        &self,
        subscription_name: &str,
        offset: u64,
        extension_ms: u64,
    ) -> Result<Option<u64>> {
        let subscriptions = self.subscriptions.read().await;
        let subscription = subscriptions
            .get(subscription_name)
            .ok_or_else(|| anyhow!("Subscription not found"))?;
        subscription.extend_visibility(offset, extension_ms).await
    }

    pub(crate) async fn report_progress(
        &self,
        subscription_name: &str,
        offset: u64,
        checkpoint: Vec<u8>,
        extension_ms: u64,
    ) -> Result<bool> {
        let subscriptions = self.subscriptions.read().await;
        let subscription = subscriptions
            .get(subscription_name)
            .ok_or_else(|| anyhow!("Subscription not found"))?;
        subscription
            .report_progress(offset, checkpoint, extension_ms)
            .await
    }

    pub(crate) async fn cancel_task_tree(&self, root_msg_id: String) -> Result<u32> {
        self.cancelled_roots.insert(root_msg_id.clone());
        let subscriptions = self.subscriptions.read().await;
        let mut evicted_total = 0u32;
        for subscription in subscriptions.values() {
            if let Ok(evicted) = subscription.cancel_root(root_msg_id.clone()).await {
                evicted_total = evicted_total.saturating_add(evicted);
            }
        }
        Ok(evicted_total)
    }

    pub(crate) async fn get_producer_status(&self, producer_id: u64) -> bool {
        self.producers.get(&producer_id).map_or(false, |p| p.status)
    }

    // Subscribe to the topic and create a consumer for receiving messages
    pub(crate) async fn subscribe(
        &self,
        topic_name: &str,
        options: SubscriptionOptions,
    ) -> Result<u64> {
        //Todo! sub_metadata is user-defined information to the subscription,
        //maybe for user internal business, management and montoring
        let sub_metadata = HashMap::new();

        // Check if subscription already exists without holding the lock across awaits
        let is_new = {
            let subs = self.subscriptions.read().await;
            !subs.contains_key(&options.subscription_name)
        };

        let (failure_policy, max_unacked_messages) = if is_new {
            // Policy: max_subscriptions_per_topic (only when creating a new subscription)
            self.can_add_subscription().await?;

            let (failure_policy, max_unacked_messages) = if let DispatchStrategy::Reliable =
                &self.dispatch_strategy
            {
                let fp = self
                    .resources_topic
                    .ensure_subscription_failure_policy(
                        &options.subscription_name,
                        &self.topic_name,
                    )
                    .await?;
                let max_unacked = self
                    .resources_topic
                    .get_subscription_dispatch_config(&options.subscription_name, &self.topic_name)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or(self.default_max_unacked_messages);
                (fp, max_unacked)
            } else {
                (
                    SubscriptionFailurePolicy::new(&self.topic_name),
                    self.default_max_unacked_messages,
                )
            };
            failure_policy.validate()?;

            // Build the subscription and dispatcher without holding the lock
            let mut new_subscription = Subscription::new(
                options.clone(),
                &self.topic_name,
                failure_policy.clone(),
                max_unacked_messages,
                sub_metadata,
            );
            // install per-subscription dispatch limiter if configured
            if let Some(pol) = &self.topic_policies {
                let sub_rate = pol.get_max_subscription_dispatch_rate();
                if sub_rate > 0 {
                    new_subscription
                        .set_dispatch_rate_limiter(Some(Arc::new(RateLimiter::new(sub_rate))));
                }
            }

            if let DispatchStrategy::Reliable = &self.dispatch_strategy {
                new_subscription
                    .create_new_dispatcher(
                        options.clone(),
                        &self.dispatch_strategy,
                        self.topic_store.clone(),
                        Some(self.resources_topic.clone()),
                        Some(self.replicator.clone()),
                        Some(Duration::from_secs(10)),
                        Some(self.cancelled_roots.clone()),
                    )
                    .await?;
            } else {
                new_subscription
                    .create_new_dispatcher(
                        options.clone(),
                        &self.dispatch_strategy,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await?;
            }

            // Insert the new subscription
            let mut subs = self.subscriptions.write().await;
            subs.insert(options.subscription_name.clone(), new_subscription);
            // Gauge: topic active subscriptions ++
            gauge!(TOPIC_ACTIVE_SUBSCRIPTIONS.name, "topic" => self.topic_name.clone())
                .increment(1.0);

            // Dual-track subscription count
            self.metrics_collector
                .set_subscription_count(&self.topic_name, subs.len())
                .await;
            (Some(failure_policy), Some(max_unacked_messages))
        } else {
            (None, None)
        };

        // Close the subscribe-vs-update race: if an admin changed the policy or
        // dispatch_config while this new subscription was materializing, apply it now.
        if let (Some(initial_fp), Some(initial_max), DispatchStrategy::Reliable) = (
            failure_policy,
            max_unacked_messages,
            &self.dispatch_strategy,
        ) {
            if let Ok(Some(latest_fp)) = self
                .resources_topic
                .get_subscription_failure_policy(&options.subscription_name, &self.topic_name)
                .await
            {
                if latest_fp != initial_fp {
                    self.update_subscription_failure_policy(&options.subscription_name, latest_fp)
                        .await;
                }
            }
            if let Ok(Some(latest_max)) = self
                .resources_topic
                .get_subscription_dispatch_config(&options.subscription_name, &self.topic_name)
                .await
            {
                if latest_max != initial_max {
                    self.update_subscription_max_unacked(&options.subscription_name, latest_max)
                        .await;
                }
            }
        }

        // Policy: consumer limits (per-subscription and per-topic)
        self.can_add_consumer_to_subscription(&options.subscription_name)
            .await?;

        // Retrieve the subscription and proceed
        let mut subs = self.subscriptions.write().await;
        let subscription = subs
            .get_mut(&options.subscription_name)
            .expect("subscription must exist at this point");

        if subscription.is_exclusive() && subscription.has_consumers() {
            warn!("Not allowed to add the Consumer: {}, the Exclusive subscription can't be shared with other consumers", options.consumer_name);
            return Err(anyhow!("Not allowed to add the Consumer: {}, the Exclusive subscription can't be shared with other consumers", options.consumer_name));
        }

        let consumer_id = subscription.add_consumer(topic_name, options).await?;
        subscription.mark_active();

        Ok(consumer_id)
    }

    // Unsubscribes the specified subscription from the topic
    // should be called if all consumers are disconnected
    pub(crate) async fn unsubscribe(&self, subscription_name: &str) {
        let subs_count = {
            let mut subs = self.subscriptions.write().await;
            subs.remove(subscription_name);
            subs.len()
        };

        gauge!(TOPIC_ACTIVE_SUBSCRIPTIONS.name, "topic" => self.topic_name.clone()).decrement(1.0);

        // Dual-track subscription count
        self.metrics_collector
            .set_subscription_count(&self.topic_name, subs_count)
            .await;
    }

    // Remove non-reliable subscriptions that have been idle longer than `grace_period`.
    // Returns consumer IDs removed (for ConsumerRegistry cleanup).
    // Re-checks consumer status under lock before deleting to prevent race with reconnect.
    pub(crate) async fn remove_idle_subscriptions(&self, grace_period: Duration) -> Vec<u64> {
        let now = tokio::time::Instant::now();
        let mut to_remove = Vec::new();
        let mut removed_consumers = Vec::new();

        {
            let subs = self.subscriptions.read().await;
            for (name, sub) in subs.iter() {
                if let Some(idle_since) = sub.idle_since {
                    if now.duration_since(idle_since) > grace_period {
                        // Re-check: if any consumer is now active, a reconnect happened
                        // between mark_idle and this reap. Skip it.
                        let mut has_active = false;
                        for consumer in sub.consumers.values() {
                            if consumer.get_status().await {
                                has_active = true;
                                break;
                            }
                        }
                        if has_active {
                            continue;
                        }

                        to_remove.push(name.clone());
                        for &cid in sub.consumers.keys() {
                            removed_consumers.push(cid);
                        }
                    }
                }
            }
        }

        for name in &to_remove {
            self.unsubscribe(name).await;
            self.delete_subscription_metadata(name).await;
        }

        removed_consumers
    }

    /// Remove the consumers that are gone: no stream and no sign of life within
    /// `expiry` (#261). Returns their ids; the caller updates the consumer registry
    /// and the topic-level metrics.
    pub(crate) async fn remove_expired_consumers(&self, expiry: Duration) -> Vec<u64> {
        let mut removed = Vec::new();
        let mut subs = self.subscriptions.write().await;
        for sub in subs.values_mut() {
            for consumer_id in sub.expired_consumers(expiry) {
                match sub.remove_consumer(consumer_id).await {
                    Ok(true) => removed.push(consumer_id),
                    Ok(false) => {}
                    Err(e) => warn!(
                        consumer_id = %consumer_id,
                        topic = %self.topic_name,
                        error = %e,
                        "failed to remove an expired consumer"
                    ),
                }
            }
        }
        removed
    }

    pub(crate) async fn validate_consumer(
        &self,
        subscription_name: &str,
        consumer_name: &str,
    ) -> Option<u64> {
        let mut sub_guard = self.subscriptions.write().await;
        let subscription = match sub_guard.get_mut(subscription_name) {
            Some(subscr) => subscr,
            None => return None,
        };

        let consumer_id = match subscription.validate_consumer(consumer_name).await {
            Some(id) => id,
            None => return None,
        };

        Some(consumer_id)
    }

    // check_subscription checks if the subscription is activelly used by any consumer
    pub(crate) async fn check_subscription(&self, subscription: &str) -> Option<bool> {
        let sub_guard = self.subscriptions.read().await;
        let subs = sub_guard.get(subscription)?;

        let consumers = subs.get_consumers();

        for consumer_info in consumers {
            if consumer_info.get_status().await {
                return Some(true);
            }
        }

        Some(false)
    }

    // Update Topic Policies
    pub(crate) fn policies_update(&mut self, policies: Policies) -> Result<()> {
        self.topic_policies = Some(policies);
        // Initialize optional limiters based on policies (>0)
        if let Some(p) = &self.topic_policies {
            let pub_rate = p.get_max_publish_rate();
            self.publish_rate_limiter = if pub_rate > 0 {
                Some(Arc::new(RateLimiter::new(pub_rate)))
            } else {
                None
            };
        }
        Ok(())
    }

    /// Apply the topic's schema config from Raft (`None`: unbound, no validation).
    pub(crate) fn apply_schema_config(&self, config: Option<&crate::resources::TopicSchemaConfig>) {
        match config {
            Some(c) => self.schema_context.apply_config(
                Some(c.subject.clone()),
                c.validation_policy,
                c.enable_payload_validation,
                &self.topic_name,
            ),
            None => self.schema_context.apply_config(
                None,
                danube_schema::ValidationPolicy::None,
                false,
                &self.topic_name,
            ),
        }
    }

    /// The schema subject bound to this topic, if any.
    pub(crate) fn schema_subject(&self) -> Option<String> {
        self.schema_context.subject()
    }

    // ===== Helper counters =====
    #[allow(dead_code)]
    pub(crate) async fn producer_count(&self) -> usize {
        self.producers.len()
    }

    pub(crate) async fn subscription_count(&self) -> usize {
        self.subscriptions.read().await.len()
    }

    pub(crate) async fn total_consumer_count(&self) -> usize {
        let subscriptions = self.subscriptions.read().await;
        let mut total = 0usize;
        for (_name, sub) in subscriptions.iter() {
            total += sub.consumer_count();
        }
        total
    }

    // ===== Policy validations =====
    pub(crate) async fn can_add_producer(&self) -> Result<()> {
        let limit = self
            .topic_policies
            .as_ref()
            .map(|p| p.get_max_producers_per_topic())
            .unwrap_or(0);
        if limit == 0 {
            return Ok(());
        }
        let current = self.producers.len() as u32;
        if current >= limit {
            return Err(anyhow!(
                "Producer limit reached for topic {}. Current: {}, Limit: {}",
                self.topic_name,
                current,
                limit
            ));
        }
        Ok(())
    }

    pub(crate) async fn can_add_subscription(&self) -> Result<()> {
        let limit = self
            .topic_policies
            .as_ref()
            .map(|p| p.get_max_subscriptions_per_topic())
            .unwrap_or(0);
        if limit == 0 {
            return Ok(());
        }
        let current = self.subscription_count().await as u32;
        if current >= limit {
            return Err(anyhow!(
                "Subscription limit reached for topic {}. Current: {}, Limit: {}",
                self.topic_name,
                current,
                limit
            ));
        }
        Ok(())
    }

    pub(crate) async fn can_add_consumer_to_subscription(&self, sub_name: &str) -> Result<()> {
        // Per-subscription limit
        let per_sub_limit = self
            .topic_policies
            .as_ref()
            .map(|p| p.get_max_consumers_per_subscription())
            .unwrap_or(0);
        if per_sub_limit > 0 {
            let subscriptions = self.subscriptions.read().await;
            if let Some(sub) = subscriptions.get(sub_name) {
                let current = sub.consumer_count() as u32;
                if current >= per_sub_limit {
                    return Err(anyhow!(
                        "Consumer limit per subscription reached on topic {} subscription {}. Current: {}, Limit: {}",
                        self.topic_name, sub_name, current, per_sub_limit
                    ));
                }
            }
        }
        let topic_limit = self
            .topic_policies
            .as_ref()
            .map(|p| p.get_max_consumers_per_topic())
            .unwrap_or(0);
        if topic_limit > 0 {
            let current_total = self.total_consumer_count().await as u32;
            if current_total >= topic_limit {
                return Err(anyhow!(
                    "Consumer limit per topic reached for {}. Current: {}, Limit: {}",
                    self.topic_name,
                    current_total,
                    topic_limit
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn validate_message_size(&self, size: usize) -> Result<()> {
        let max = self
            .topic_policies
            .as_ref()
            .map(|p| p.get_max_message_size())
            .unwrap_or(0);
        if max == 0 {
            return Ok(());
        }
        if (size as u32) > max {
            return Err(anyhow!(
                "Message size {} exceeds maximum allowed {} for topic {}",
                size,
                max,
                self.topic_name
            ));
        }
        Ok(())
    }
}

// TopicStore is a thin facade over PersistentStorage scoped to a single topic.
// It provides a simple API for appending messages and creating readers starting at a given position.
// The underlying storage can be any implementation of PersistentStorage (e.g. WalStorage,
// or a ReplicatedStorage decorator wrapping WalStorage + Valkey).
#[derive(Debug, Clone)]
pub(crate) struct TopicStore {
    topic_name: String,
    storage: Arc<dyn PersistentStorage>,
}

impl TopicStore {
    pub(crate) fn new(topic_name: String, storage: Arc<dyn PersistentStorage>) -> Self {
        Self {
            topic_name,
            storage,
        }
    }

    /// Append a message to the WAL and return its offset.
    pub(crate) async fn store_message(&self, message: StreamMessage) -> anyhow::Result<u64> {
        let off = self
            .storage
            .append_message(&self.topic_name, message)
            .await?;
        Ok(off)
    }

    /// Append messages as one batch; returns `(first_offset, last_offset)`.
    pub(crate) async fn append_batch(
        &self,
        messages: &[StreamMessage],
    ) -> anyhow::Result<(u64, u64)> {
        Ok(self
            .storage
            .append_batch(&self.topic_name, messages)
            .await?)
    }

    /// Create a stream reader starting at `start` using WAL tail or CloudReader handoff.
    pub(crate) async fn create_reader(&self, start: StartPosition) -> anyhow::Result<TopicStream> {
        let stream = self.storage.create_reader(&self.topic_name, start).await?;
        Ok(stream)
    }

    pub(crate) fn current_offset(&self) -> u64 {
        self.storage.current_offset()
    }

    /// The oldest offset a reader can start at, across every storage tier.
    pub(crate) async fn earliest_offset(&self) -> anyhow::Result<u64> {
        Ok(self.storage.earliest_offset(&self.topic_name).await?)
    }
}
