use anyhow::{anyhow, Ok, Result};
use metrics::gauge;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, trace};

use crate::{
    broker_metrics::{SUBSCRIPTION_ACTIVE_CONSUMERS, TOPIC_ACTIVE_CONSUMERS},
    consumer::{Consumer, ConsumerSession},
    dispatcher::subscription_engine::SubscriptionEngine,
    dispatcher::{DispatchStrategy, Dispatcher},
    message::{AckMessage, NackMessage},
    rate_limiter::RateLimiter,
    replicator::Replicator,
    resources::TopicResources,
    topic::TopicStore,
    topic_traffic::TopicTraffic,
    utils::get_random_id,
};

// How long an idle non-reliable subscription is kept before removal (seconds).
// Consumers that reconnect within this window reuse their identity.
pub(crate) const SUBSCRIPTION_IDLE_GRACE: Duration = Duration::from_secs(60);

/// A consumer with no stream and no health check for this long is removed (#261).
/// Six client health-check intervals (5s).
pub(crate) const CONSUMER_EXPIRY: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) enum SubscriptionBackoffStrategy {
    #[default]
    Fixed,
    Exponential,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) enum SubscriptionPoisonPolicy {
    DeadLetter,
    #[default]
    Block,
    Drop,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub(crate) struct SubscriptionFailurePolicy {
    pub(crate) max_redelivery_count: u32,
    pub(crate) ack_timeout_ms: u64,
    pub(crate) base_redelivery_delay_ms: u64,
    pub(crate) max_redelivery_delay_ms: u64,
    pub(crate) backoff_strategy: SubscriptionBackoffStrategy,
    pub(crate) dead_letter_topic: Option<String>,
    pub(crate) poison_policy: SubscriptionPoisonPolicy,
}

impl Default for SubscriptionFailurePolicy {
    fn default() -> Self {
        Self {
            max_redelivery_count: 5,
            ack_timeout_ms: 30_000,
            base_redelivery_delay_ms: 1_000,
            max_redelivery_delay_ms: 60_000,
            backoff_strategy: SubscriptionBackoffStrategy::Exponential,
            dead_letter_topic: None,
            poison_policy: SubscriptionPoisonPolicy::Block,
        }
    }
}

impl SubscriptionFailurePolicy {
    pub(crate) fn new(_topic_name: &str) -> Self {
        Self::default()
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.poison_policy == SubscriptionPoisonPolicy::DeadLetter {
            let has_dead_letter_topic = self
                .dead_letter_topic
                .as_deref()
                .map(|topic| !topic.trim().is_empty())
                .unwrap_or(false);

            if !has_dead_letter_topic {
                return Err(anyhow!(
                    "dead_letter_topic must be configured when poison_policy is DeadLetter"
                ));
            }
        }

        Ok(())
    }
}

// Subscriptions manage the consumers that are subscribed to them.
// They also handle dispatchers that manage the distribution of messages to these consumers.
#[derive(Debug)]
pub(crate) struct Subscription {
    pub(crate) subscription_name: String,
    pub(crate) subscription_type: i32,
    #[allow(dead_code)]
    pub(crate) topic_name: String,
    pub(crate) dispatcher: Option<Dispatcher>,
    pub(crate) consumers: HashMap<u64, Consumer>,
    /// Key filters of each Key-Shared consumer, kept so a consumer that reconnects
    /// under the same name can be put back in the dispatcher's ring.
    pub(crate) key_filters: HashMap<u64, Vec<String>>,
    // optional per-subscription dispatch limiter (messages/sec)
    pub(crate) dispatch_rate_limiter: Option<Arc<RateLimiter>>,
    pub(crate) failure_policy: SubscriptionFailurePolicy,
    // When all consumers became inactive (non-reliable only). None = active.
    pub(crate) idle_since: Option<Instant>,
    /// Maximum number of unacked messages in the dispatch window (pipelining depth).
    /// Defaults from broker dispatch config; overridable per-subscription via admin API.
    pub(crate) max_unacked_messages: usize,
    /// The topic's traffic, shared with every consumer.
    traffic: Arc<TopicTraffic>,
}

// ConsumerInfo removed - Consumer now contains all necessary state via ConsumerSession

/// Where a new subscription starts reading (danube-messaging/danube#263). Used only
/// when the subscription has no saved position yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum InitialPosition {
    /// The head: only messages published from now on.
    #[default]
    Latest,
    /// The oldest offset the topic still retains, across every storage tier.
    Earliest,
}

impl InitialPosition {
    /// From `ConsumerRequest.initial_position`; `None` for a value this broker does not know.
    pub(crate) fn from_proto(value: i32) -> Option<Self> {
        use danube_core::proto::consumer_request::InitialPosition as Proto;
        match Proto::try_from(value).ok()? {
            Proto::Latest => Some(Self::Latest),
            Proto::Earliest => Some(Self::Earliest),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SubscriptionOptions {
    pub(crate) subscription_name: String,
    pub(crate) subscription_type: i32, // should be moved to SubscriptionType
    pub(crate) consumer_id: Option<u64>,
    pub(crate) consumer_name: String,
    /// Key filter patterns for KeyShared subscriptions (glob syntax).
    /// Empty = accept all keys from hash ring assignment.
    #[serde(default)]
    pub(crate) key_filters: Vec<String>,
    /// Where the subscription starts if it is new; ignored once it has a position.
    #[serde(default)]
    pub(crate) initial_position: InitialPosition,
}

impl Subscription {
    // create new subscription
    pub(crate) fn new(
        sub_options: SubscriptionOptions,
        topic_name: &str,
        failure_policy: SubscriptionFailurePolicy,
        max_unacked_messages: usize,
        _meta_properties: HashMap<String, String>,
        traffic: Arc<TopicTraffic>,
    ) -> Self {
        Subscription {
            subscription_name: sub_options.subscription_name,
            subscription_type: sub_options.subscription_type,
            topic_name: topic_name.into(),
            dispatcher: None,
            consumers: HashMap::new(),
            key_filters: HashMap::new(),
            dispatch_rate_limiter: None,
            failure_policy,
            idle_since: None,
            max_unacked_messages,
            traffic,
        }
    }
    // setter to install a limiter created by Topic based on policies
    pub(crate) fn set_dispatch_rate_limiter(&mut self, limiter: Option<Arc<RateLimiter>>) {
        self.dispatch_rate_limiter = limiter;
    }
    // Adds a consumer to the subscription
    pub(crate) async fn add_consumer(
        &mut self,
        topic_name: &str,
        options: SubscriptionOptions,
    ) -> Result<u64> {
        let consumer_id = get_random_id();
        let session = Arc::new(Mutex::new(ConsumerSession::new()));
        let consumer = Consumer::new(
            consumer_id,
            &options.consumer_name,
            options.subscription_type,
            topic_name,
            &self.subscription_name,
            session,
        )
        .with_traffic(Arc::clone(&self.traffic));

        let dispatcher = self.dispatcher.as_mut().unwrap();
        // Add the consumer to the dispatcher — use key-filter-aware path for KeyShared
        if options.subscription_type == 3 {
            dispatcher
                .add_consumer_with_filters(consumer.clone(), options.key_filters.clone())
                .await?;
        } else {
            dispatcher.add_consumer(consumer.clone()).await?;
        }

        // Insert the consumer into the subscription's consumer list
        self.consumers.insert(consumer_id, consumer);
        if options.subscription_type == 3 {
            self.key_filters
                .insert(consumer_id, options.key_filters.clone());
        }

        // Gauge: active consumers per subscription ++
        gauge!(
            SUBSCRIPTION_ACTIVE_CONSUMERS.name,
            "topic" => self.topic_name.to_string(),
            "subscription" => self.subscription_name.clone()
        )
        .increment(1.0);

        trace!(
            subscription = %self.subscription_name,
            topic = %self.topic_name,
            dispatcher = ?dispatcher,
            "dispatcher added on subscription"
        );

        Ok(consumer_id)
    }

    /// Replace the stored key filters of an existing Key-Shared consumer (a reconnect
    /// under the same name sends them again). No-op for other subscription types.
    pub(crate) fn update_key_filters(&mut self, consumer_id: u64, filters: Vec<String>) {
        if self.subscription_type == 3 && self.consumers.contains_key(&consumer_id) {
            self.key_filters.insert(consumer_id, filters);
        }
    }

    /// Put a reconnecting Key-Shared consumer back in the dispatcher's ring. The
    /// dispatcher evicts consumers that stay inactive, and a reconnect under the same
    /// name reuses the consumer id, so without this no key would ever be routed to it
    /// again (danube-messaging/danube#255). Adding a consumer that is still in the ring
    /// only refreshes it. No-op for other subscription types.
    pub(crate) async fn reattach_key_shared(&self, consumer_id: u64) -> Result<()> {
        if self.subscription_type != 3 {
            return Ok(());
        }
        let (Some(consumer), Some(dispatcher)) =
            (self.consumers.get(&consumer_id), self.dispatcher.as_ref())
        else {
            return Ok(());
        };
        let filters = self
            .key_filters
            .get(&consumer_id)
            .cloned()
            .unwrap_or_default();
        dispatcher
            .add_consumer_with_filters(consumer.clone(), filters)
            .await
    }

    pub(crate) async fn create_new_dispatcher(
        &mut self,
        options: SubscriptionOptions,
        dispatch_strategy: &DispatchStrategy,
        topic_store: Option<TopicStore>,
        topic_resources: Option<TopicResources>,
        replicator: Option<Arc<Replicator>>,
        sub_progress_flush_interval: Option<Duration>,
        cancelled_roots: Option<Arc<crate::dispatcher::pending_delivery::CancelledRootsCache>>,
    ) -> Result<()> {
        let new_dispatcher = match dispatch_strategy {
            DispatchStrategy::NonReliable => match options.subscription_type {
                // Exclusive
                0 => Dispatcher::non_reliable_exclusive(),

                // Shared
                1 => Dispatcher::non_reliable_shared(),

                // Failover
                2 => Dispatcher::non_reliable_exclusive(),

                // KeyShared (non-reliable: key-based routing, no ack tracking)
                3 => Dispatcher::non_reliable_key_shared(),

                _ => {
                    return Err(anyhow!("Should not get here"));
                }
            },
            DispatchStrategy::Reliable => {
                // Use unified reliable dispatchers with ack-gating via SubscriptionEngine over TopicStore
                let ts = topic_store
                    .ok_or_else(|| anyhow!("TopicStore not provided for reliable dispatcher"))?;
                match options.subscription_type {
                    // Exclusive
                    0 => {
                        let tr = topic_resources
                            .clone()
                            .expect("progress resources must be provided for reliable dispatcher");
                        let mut engine = SubscriptionEngine::new_with_progress(
                            options.subscription_name.clone(),
                            self.topic_name.clone(),
                            Arc::new(ts.clone()),
                            tr,
                            sub_progress_flush_interval.unwrap_or(Duration::from_secs(5)),
                            self.dispatch_rate_limiter.clone(),
                            self.failure_policy.clone(),
                            self.max_unacked_messages,
                        );
                        if let Some(ref c) = cancelled_roots {
                            engine = engine.with_cancelled_roots(Arc::clone(c));
                        }
                        engine = engine.with_initial_position(options.initial_position);
                        let dispatcher = Dispatcher::reliable_exclusive(engine, replicator.clone());
                        dispatcher.ready().await;
                        dispatcher
                    }

                    // Shared
                    1 => {
                        let tr = topic_resources
                            .clone()
                            .expect("progress resources must be provided for reliable dispatcher");
                        let mut engine = SubscriptionEngine::new_with_progress(
                            options.subscription_name.clone(),
                            self.topic_name.clone(),
                            Arc::new(ts.clone()),
                            tr,
                            sub_progress_flush_interval.unwrap_or(Duration::from_secs(5)),
                            self.dispatch_rate_limiter.clone(),
                            self.failure_policy.clone(),
                            self.max_unacked_messages,
                        );
                        if let Some(ref c) = cancelled_roots {
                            engine = engine.with_cancelled_roots(Arc::clone(c));
                        }
                        engine = engine.with_initial_position(options.initial_position);
                        let dispatcher = Dispatcher::reliable_shared(engine, replicator.clone());
                        dispatcher.ready().await;
                        dispatcher
                    }

                    // Failover (treat as single active consumer)
                    2 => {
                        let tr = topic_resources
                            .clone()
                            .expect("progress resources must be provided for reliable dispatcher");
                        let mut engine = SubscriptionEngine::new_with_progress(
                            options.subscription_name.clone(),
                            self.topic_name.clone(),
                            Arc::new(ts.clone()),
                            tr,
                            sub_progress_flush_interval.unwrap_or(Duration::from_secs(5)),
                            self.dispatch_rate_limiter.clone(),
                            self.failure_policy.clone(),
                            self.max_unacked_messages,
                        );
                        if let Some(ref c) = cancelled_roots {
                            engine = engine.with_cancelled_roots(Arc::clone(c));
                        }
                        engine = engine.with_initial_position(options.initial_position);
                        let dispatcher = Dispatcher::reliable_exclusive(engine, replicator.clone());
                        // Wait for the start offset, like the other types: a message
                        // published right after subscribe must not be skipped (#261).
                        dispatcher.ready().await;
                        dispatcher
                    }

                    // KeyShared
                    3 => {
                        let tr = topic_resources
                            .clone()
                            .expect("progress resources must be provided for reliable dispatcher");
                        let mut engine = SubscriptionEngine::new_with_progress(
                            options.subscription_name.clone(),
                            self.topic_name.clone(),
                            Arc::new(ts.clone()),
                            tr,
                            sub_progress_flush_interval.unwrap_or(Duration::from_secs(5)),
                            self.dispatch_rate_limiter.clone(),
                            self.failure_policy.clone(),
                            self.max_unacked_messages,
                        );
                        if let Some(ref c) = cancelled_roots {
                            engine = engine.with_cancelled_roots(Arc::clone(c));
                        }
                        engine = engine.with_initial_position(options.initial_position);
                        let dispatcher =
                            Dispatcher::reliable_key_shared(engine, replicator.clone());
                        dispatcher.ready().await;
                        dispatcher
                    }

                    _ => {
                        return Err(anyhow!("Should not get here"));
                    }
                }
            }
        };

        self.dispatcher = Some(new_dispatcher);

        Ok(())
    }

    pub(crate) async fn ack_message(&self, ack_msg: AckMessage) -> Result<()> {
        if let Some(dispatcher) = self.dispatcher.as_ref() {
            dispatcher.ack_message(ack_msg).await?;
        } else {
            return Err(anyhow!("Dispatcher not initialized"));
        }
        Ok(())
    }

    pub(crate) async fn nack_message(&self, nack_msg: NackMessage) -> Result<()> {
        if let Some(dispatcher) = self.dispatcher.as_ref() {
            dispatcher.nack_message(nack_msg).await?;
        } else {
            return Err(anyhow!("Dispatcher not initialized"));
        }
        Ok(())
    }

    pub(crate) async fn extend_visibility(
        &self,
        offset: u64,
        extension_ms: u64,
    ) -> Result<Option<u64>> {
        let dispatcher = self
            .dispatcher
            .as_ref()
            .ok_or_else(|| anyhow!("Dispatcher not initialized"))?;
        dispatcher.extend_visibility(offset, extension_ms).await
    }

    pub(crate) async fn report_progress(
        &self,
        offset: u64,
        checkpoint: Vec<u8>,
        extension_ms: u64,
    ) -> Result<bool> {
        let dispatcher = self
            .dispatcher
            .as_ref()
            .ok_or_else(|| anyhow!("Dispatcher not initialized"))?;
        dispatcher
            .report_progress(offset, checkpoint, extension_ms)
            .await
    }

    pub(crate) async fn cancel_root(&self, root_msg_id: String) -> Result<u32> {
        let dispatcher = self
            .dispatcher
            .as_ref()
            .ok_or_else(|| anyhow!("Dispatcher not initialized"))?;
        dispatcher.cancel_root(root_msg_id).await
    }

    /// Remove one consumer: cancel its stream, take it out of the dispatcher (its
    /// in-flight messages go to the other consumers) and forget it. Writes nothing
    /// to the metadata store: the subscription and its saved progress stay.
    /// Returns false when the consumer was not there.
    pub(crate) async fn remove_consumer(&mut self, consumer_id: u64) -> Result<bool> {
        let Some(consumer) = self.consumers.remove(&consumer_id) else {
            return Ok(false);
        };
        self.key_filters.remove(&consumer_id);
        // The stream watcher then exits through its cancellation token instead of
        // reporting a disconnect for a consumer that no longer exists.
        consumer.cancel_stream().await;
        consumer.set_status_inactive().await;
        if let Some(dispatcher) = self.dispatcher.as_ref() {
            dispatcher.remove_consumer(consumer_id).await?;
        }
        gauge!(
            SUBSCRIPTION_ACTIVE_CONSUMERS.name,
            "topic" => self.topic_name.to_string(),
            "subscription" => self.subscription_name.clone()
        )
        .decrement(1.0);
        debug!(
            consumer_id = %consumer_id,
            consumer_name = %consumer.consumer_name,
            subscription = %self.subscription_name,
            topic = %self.topic_name,
            "consumer removed from subscription"
        );
        Ok(true)
    }

    /// Ids of the consumers that are no longer alive (see `Consumer::is_alive`).
    pub(crate) fn expired_consumers(&self, expiry: Duration) -> Vec<u64> {
        self.consumers
            .values()
            .filter(|c| !c.is_alive(expiry))
            .map(|c| c.consumer_id)
            .collect()
    }

    pub(crate) fn get_consumer(&self, consumer_id: u64) -> Option<Consumer> {
        self.consumers.get(&consumer_id).cloned()
    }

    /// Returns the number of consumers in this subscription.
    /// Efficient: O(1) operation, no cloning.
    pub(crate) fn consumer_count(&self) -> usize {
        self.consumers.len()
    }

    /// Returns true if there are any consumers in this subscription.
    /// Efficient: O(1) operation, no cloning.
    pub(crate) fn has_consumers(&self) -> bool {
        !self.consumers.is_empty()
    }

    /// Get all consumers (clones all consumer instances).
    /// Use sparingly - prefer consumer_count() or has_consumers() when possible.
    pub(crate) fn get_consumers(&self) -> Vec<Consumer> {
        self.consumers.values().cloned().collect::<Vec<_>>()
    }

    // handles the disconnection of consumers associated with the subscription.
    /// Disconnect all consumers. `persist: false` writes nothing to the metadata
    /// store (the topic now belongs to another broker).
    pub(crate) async fn disconnect(&mut self, persist: bool) -> Result<Vec<u64>> {
        let mut consumers_id = Vec::new();

        for (consumer_id, consumer) in self.consumers.iter() {
            if consumer.get_status().await {
                // if consumer exist and its status is true, then set the status to false
                consumer.set_status_inactive().await;
                consumers_id.push(*consumer_id);
            }
            gauge!(TOPIC_ACTIVE_CONSUMERS.name, "topic" => self.topic_name.to_string())
                .decrement(1);
            gauge!(SUBSCRIPTION_ACTIVE_CONSUMERS.name, "topic" => self.topic_name.to_string(), "subscription" => self.subscription_name.clone()).decrement(1);
        }

        // Disconnect all consumers
        if let Some(dispatcher) = self.dispatcher.as_mut() {
            dispatcher.disconnect_all_consumers(persist).await?;
        }
        for consumer in self.consumers.values() {
            consumer.close_stream().await;
        }

        Ok(consumers_id)
    }

    // Mark subscription as idle (no active consumers). Called when dispatch fails.
    // Only sets the timestamp on first call; subsequent calls are no-ops.
    pub(crate) fn mark_idle(&mut self) {
        if self.idle_since.is_none() {
            self.idle_since = Some(Instant::now());
        }
    }

    // Clear idle mark. Called on consumer subscribe or reconnect.
    pub(crate) fn mark_active(&mut self) {
        self.idle_since = None;
    }

    // Validate Consumer - returns consumer ID
    pub(crate) async fn validate_consumer(&mut self, consumer_name: &str) -> Option<u64> {
        let mut found_id = None;
        for consumer in self.consumers.values() {
            if consumer.consumer_name == consumer_name {
                // if consumer exist and its status is false, then the consumer has disconnected
                // the consumer client may try to reconnect
                // then set the status to true and use the consumer
                if !consumer.get_status().await {
                    consumer.set_status_active().await;
                }
                found_id = Some(consumer.consumer_id);
                break;
            }
        }
        if found_id.is_some() {
            self.mark_active();
        }
        found_id
    }

    pub(crate) fn is_exclusive(&self) -> bool {
        if self.subscription_type == 0 {
            return true;
        }
        return false;
    }
}
