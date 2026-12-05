use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use dashmap::DashMap;
use metrics::gauge;
use tonic::Status;
use tracing::{debug, error, info, warn};

use crate::broker_metrics::{TOPIC_ACTIVE_CONSUMERS, TOPIC_ACTIVE_PRODUCERS};
use crate::danube_service::metrics_collector::MetricsCollector;
use crate::replicator::Replicator;
use crate::resources::BASE_TOPICS_PATH;
use crate::utils::join_path;
use crate::{
    broker_metrics::BROKER_TOPICS_OWNED,
    consumer::Consumer,
    resources::Resources,
    subscription::{SubscriptionOptions, CONSUMER_EXPIRY, SUBSCRIPTION_IDLE_GRACE},
    topic::Topic,
    topic_registry::TopicRegistry,
};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_persistent_storage::StorageFactory;
use danube_schema::ValidationPolicy;

/// Manages topics and their associated producers and consumers.
#[derive(Debug, Clone)]
pub(crate) struct TopicManager {
    /// Broker identifier for metrics and logging.
    pub(crate) broker_id: u64,
    /// Topic registry for local topics hosted by this broker.
    pub(crate) topic_registry: Arc<TopicRegistry>,
    /// Factory for building per-topic WAL storage (reliable mode).
    pub(crate) storage_factory: StorageFactory,
    /// Shared access to metadata resources (Raft state machine).
    pub(crate) resources: Arc<Resources>,
    /// Index of producer_id -> topic_name.
    pub(crate) producers: ProducerRegistry,
    /// Index of consumer_id -> (topic_name, subscription_name).
    pub(crate) consumers: ConsumerRegistry,
    /// Metrics collector for dual-tracking
    pub(crate) metrics_collector: Arc<MetricsCollector>,
    /// Shared broker-level Replicator
    pub(crate) replicator: Arc<Replicator>,
    /// Cluster-wide default for max_unacked_messages (from dispatch config)
    pub(crate) default_max_unacked_messages: usize,
}

impl TopicManager {
    /// Constructs a new TopicManager bound to this broker's topic registry and resources.
    pub(crate) fn new(
        broker_id: u64,
        topic_registry: Arc<TopicRegistry>,
        storage_factory: StorageFactory,
        resources: Arc<Resources>,
        producers: ProducerRegistry,
        consumers: ConsumerRegistry,
        metrics_collector: Arc<MetricsCollector>,
        replicator: Arc<Replicator>,
        default_max_unacked_messages: usize,
    ) -> Self {
        Self {
            broker_id,
            topic_registry,
            storage_factory,
            resources,
            producers,
            consumers,
            metrics_collector,
            replicator,
            default_max_unacked_messages,
        }
    }

    /// Spawns a background task that removes consumers that are gone (#261): no
    /// stream and no health check for `CONSUMER_EXPIRY`. A fail-over standby then
    /// takes over, an exclusive subscription accepts a new consumer, and the consumer
    /// limits and metrics stop counting them. Subscriptions and their progress stay.
    pub(crate) fn start_consumer_expiry(&self) {
        let topic_registry = Arc::clone(&self.topic_registry);
        let consumer_registry = self.consumers.clone();
        let metrics_collector = Arc::clone(&self.metrics_collector);
        let interval = CONSUMER_EXPIRY_CHECK_INTERVAL;

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                for topic in topic_registry.all_topics() {
                    let removed = topic.remove_expired_consumers(CONSUMER_EXPIRY).await;
                    forget_consumers(&consumer_registry, &metrics_collector, &topic, &removed)
                        .await;
                }
            }
        });

        info!(
            expiry_secs = CONSUMER_EXPIRY.as_secs(),
            interval_secs = interval.as_secs(),
            "consumer expiry service started"
        );
    }

    /// Remove one consumer at its client's request (`CloseConsumer`). Returns false
    /// when the consumer is not registered here.
    pub(crate) async fn close_consumer(&self, consumer_id: u64) -> Result<bool> {
        let Some((topic_name, subscription_name)) = self.consumers.get(consumer_id) else {
            return Ok(false);
        };
        let Some(topic) = self.topic_registry.get_topic(&topic_name) else {
            self.consumers.remove(&consumer_id);
            return Ok(false);
        };
        let removed = {
            let mut subs = topic.subscriptions.write().await;
            match subs.get_mut(&subscription_name) {
                Some(sub) => sub.remove_consumer(consumer_id).await?,
                None => false,
            }
        };
        if removed {
            forget_consumers(
                &self.consumers,
                &self.metrics_collector,
                &topic,
                &[consumer_id],
            )
            .await;
        } else {
            self.consumers.remove(&consumer_id);
        }
        Ok(removed)
    }

    /// Remove the expired consumers of one topic now, before a subscribe checks the
    /// exclusive rule and the consumer limits.
    pub(crate) async fn reap_expired_consumers(&self, topic_name: &str) {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            let removed = topic.remove_expired_consumers(CONSUMER_EXPIRY).await;
            forget_consumers(&self.consumers, &self.metrics_collector, &topic, &removed).await;
        }
    }

    /// Spawns a background task that periodically removes idle non-reliable subscriptions.
    /// The check interval is half the grace period (worst-case delay = 1.5× grace).
    /// Also cleans up ConsumerRegistry entries for removed consumers.
    pub(crate) fn start_subscription_removal(&self) {
        let topic_registry = Arc::clone(&self.topic_registry);
        let consumer_registry = self.consumers.clone();
        let interval = SUBSCRIPTION_IDLE_GRACE / 2;

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let topics = topic_registry.all_non_reliable_topics();
                for topic in topics {
                    let removed = topic
                        .remove_idle_subscriptions(SUBSCRIPTION_IDLE_GRACE)
                        .await;
                    for cid in removed {
                        debug!(consumer_id = %cid, topic = %topic.topic_name, "reaper: removed stale consumer from registry");
                        consumer_registry.remove(&cid);
                    }
                }
            }
        });

        info!(
            grace_secs = SUBSCRIPTION_IDLE_GRACE.as_secs(),
            interval_secs = interval.as_secs(),
            "subscription idle removal service started"
        );
    }

    /// Ensures a topic exists locally by materializing it from metadata store.
    /// Returns the configured dispatch strategy and optional schema subject.
    /// Idempotent: returns early if the topic is already in the registry.
    pub(crate) async fn ensure_local(
        &self,
        topic_name: &str,
    ) -> Result<(ConfigDispatchStrategy, Option<String>)> {
        // If already loaded (e.g. by the watch), return existing config
        if self.topic_registry.contains_topic(topic_name) {
            let dispatch_strategy = self
                .resources
                .topic
                .get_dispatch_strategy(topic_name)
                .await
                .ok_or_else(|| anyhow!("topic exists locally but dispatch strategy is missing"))?;
            let schema_subject = self.resources.topic.get_schema_subject(topic_name).await;
            return Ok((dispatch_strategy, schema_subject));
        }

        //get retention strategy from store
        let dispatch_strategy = self.resources.topic.get_dispatch_strategy(topic_name).await;
        if dispatch_strategy.is_none() {
            return Err(anyhow!(
                "Unable to create topic without a valid dispatch strategy"
            ));
        }

        let dispatch_strategy = dispatch_strategy.unwrap();

        // Apply persisted intent + storage_mode settings before initializing local storage
        let topic_intent = self.resources.topic.get_topic_intent(topic_name).await;
        let persisted_storage_mode = self
            .resources
            .topic
            .get_topic_storage_mode(topic_name)
            .await;

        match persisted_storage_mode.as_deref() {
            Some("cloud_tiered") | Some("cloud-tiered") | Some("object_store") => {
                if let Err(err) = self
                    .storage_factory
                    .enable_cloud_tiering_for_topic(topic_name)
                    .await
                {
                    warn!(
                        topic = %topic_name,
                        error = %err,
                        "cloud_tiered requested for topic but cluster object store is not ready yet"
                    );
                }
            }
            Some("local") => {
                self.storage_factory
                    .disable_cloud_tiering_for_topic(topic_name);
            }
            _ => {}
        }

        let wal_sync_mode = topic_intent.as_ref().and_then(|intent| {
            match intent.wal_sync_mode.trim().to_ascii_lowercase().as_str() {
                "async" => Some(danube_persistent_storage::WalSyncMode::Async),
                "os_cache_flush" => Some(danube_persistent_storage::WalSyncMode::OsCacheFlush),
                "fsync_batch" => Some(danube_persistent_storage::WalSyncMode::FsyncBatch),
                _ => None,
            }
        });

        // Build per-topic storage via the factory
        let storage = if dispatch_strategy == ConfigDispatchStrategy::Reliable {
            Some(
                self.storage_factory
                    .for_topic_with_sync_mode(topic_name, wal_sync_mode)
                    .await?,
            )
        } else {
            None
        };

        let mut new_topic = Topic::new(
            topic_name,
            dispatch_strategy.clone(),
            storage,
            self.resources.topic.clone(),
            self.resources.schema.clone(),
            self.metrics_collector.clone(),
            self.replicator.clone(),
            self.default_max_unacked_messages,
        );

        // get policies from store
        let policies = self.resources.topic.get_policies(topic_name).await;

        if let Some(with_policies) = policies {
            let _ = new_topic.policies_update(with_policies);
        } else {
            // get namespace policies
            let parts: Vec<_> = topic_name.split('/').collect();
            let ns_name = format!("/{}", parts[1]);

            let ns_policies = self.resources.namespace.get_policies(&ns_name).await;
            if let Ok(ns_policies) = ns_policies {
                let _ = new_topic.policies_update(ns_policies);
            }
        }

        // Load schema configuration if it exists
        let schema_config = self
            .resources
            .topic
            .get_schema_config(topic_name)
            .await
            .ok()
            .flatten();

        if let Some(config) = schema_config {
            info!(
                topic = %topic_name,
                subject = %config.subject,
                policy = ?config.validation_policy,
                "loading persisted schema config for topic"
            );

            // Apply schema configuration to the topic
            if let Err(e) = new_topic
                .set_schema_ref(danube_core::proto::SchemaReference {
                    subject: config.subject.clone(),
                    version_ref: None,
                })
                .await
            {
                warn!(
                    topic = %topic_name,
                    subject = %config.subject,
                    error = %e,
                    "Failed to apply persisted schema subject to topic"
                );
            }

            new_topic
                .configure_schema_validation(
                    config.validation_policy,
                    config.enable_payload_validation,
                )
                .await;
        }

        // Wrap topic in Arc for concurrent access
        let new_topic_arc = Arc::new(new_topic);

        // Add topic to the registry (single source of truth)
        self.topic_registry
            .add_topic(topic_name.to_string(), new_topic_arc.clone());

        gauge!(BROKER_TOPICS_OWNED.name).increment(1);

        // Get schema subject from metadata if topic has one
        let schema_subject = self.resources.topic.get_schema_subject(topic_name).await;

        Ok((dispatch_strategy, schema_subject))
    }

    /// Get schema information for logging (from Raft state machine)
    pub(crate) async fn get_schema_info(&self, topic_name: &str) -> Option<(String, u64, String)> {
        // Get schema subject from topic metadata
        let schema_subject = self.resources.topic.get_schema_subject(topic_name).await?;

        // Get schema details from registry
        let schema_details = self
            .resources
            .schema
            .get_schema_by_subject(&schema_subject)
            .await?;

        Some((
            schema_subject,
            schema_details.schema_id,
            schema_details.schema_type,
        ))
    }

    /// Seal persistent storage after flushing hot state and draining background workers.
    pub(crate) async fn seal_persistent_storage(&self, topic_name: &str) -> Result<()> {
        self.storage_factory
            .seal(topic_name, self.broker_id)
            .await
            .map(|_| ())
            .map_err(|e| anyhow!("seal failed: {}", e))
    }

    /// Delete ETCD storage metadata for a reliable topic.
    pub(crate) async fn delete_storage_metadata(&self, topic_name: &str) -> Result<()> {
        self.storage_factory
            .delete_storage_metadata(topic_name)
            .await
            .map_err(|e| anyhow!("delete_storage_metadata failed: {}", e))
    }

    /// Removes a topic from this broker, disconnects producers/consumers, and updates indices.
    pub(crate) async fn delete_local(&self, topic_name: &str) -> Result<Arc<Topic>> {
        // First check if topic exists
        if !self.topic_registry.contains_topic(topic_name) {
            return Err(anyhow!(
                "The topic {} does not exist on the broker {}",
                topic_name,
                self.broker_id
            ));
        }

        // Mark topic as unavailable to reject new publishes during deletion
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            topic.unavailable_topic().await;
        }

        // Remove from the registry (single source of truth) to prevent new operations, and
        // disconnect producers and consumers WITHOUT persisting progress. A persisting close
        // (or a dispatcher heartbeat) would write the cursors back after they are deleted
        // below, and a topic recreated with the same subscription would resume from the
        // deleted topic's offset.
        let topic = self
            .topic_registry
            .remove_topic(topic_name)
            .ok_or_else(|| anyhow!("Failed to remove topic from registry"))?;
        let (producers, consumers) = topic.close_with(false).await?;
        for producer_id in producers {
            self.producers.remove(&producer_id);
        }
        for consumer_id in consumers {
            self.consumers.remove(&consumer_id);
        }

        // If reliable, ensure persistent storage is sealed and storage metadata removed
        let is_reliable = self
            .resources
            .topic
            .get_dispatch_strategy(topic_name)
            .await
            .map(|ds| matches!(ds, ConfigDispatchStrategy::Reliable))
            .unwrap_or(false);
        if is_reliable {
            if let Err(e) = self.seal_persistent_storage(topic_name).await {
                error!(
                    topic = %topic_name,
                    error = %e,
                    "seal failed during delete"
                );
            }
            if let Err(e) = self.delete_storage_metadata(topic_name).await {
                error!(
                    topic = %topic_name,
                    error = %e,
                    "delete_storage_metadata failed during delete"
                );
            }

            // Remove subscription cursors under /topics/<ns>/<topic>/subscriptions/*/cursor
            let subs = self
                .resources
                .topic
                .get_subscription_for_topic(topic_name)
                .await;
            // Build correct path: /topics/<ns>/<topic>/subscriptions/<sub>/cursor
            let tp = danube_core::topic_path::TopicPath::parse(topic_name)
                .map_err(|e| anyhow!("invalid topic path: {}", e))?;
            let ns = tp.namespace();
            let topic_short = tp.topic();
            for sub in subs {
                let cursor_path = join_path(&[
                    BASE_TOPICS_PATH,
                    ns,
                    topic_short,
                    "subscriptions",
                    &sub,
                    "cursor",
                ]);
                if let Err(e) = self.resources.topic.delete(&cursor_path).await {
                    warn!(
                        namespace = %ns,
                        topic = %topic_short,
                        subscription = %sub,
                        path = %cursor_path,
                        error = %e,
                        "failed to delete reliable cursor"
                    );
                }
            }
        }

        gauge!(BROKER_TOPICS_OWNED.name).decrement(1);

        Ok(topic)
    }

    /// Unload a topic from this broker, preserving required metadata so it can be reassigned.
    /// - Non-reliable: keep delivery, schema, namespace; delete producer metadata (optionally subscriptions)
    /// - Reliable: flush cursors, seal storage, delete producer metadata; keep subscriptions/cursors/storage
    pub(crate) async fn unload_topic(&self, topic_name: &str) -> Result<()> {
        if !self.topic_registry.contains_topic(topic_name) {
            return Err(anyhow!(
                "The topic {} does not exist on the broker {}",
                topic_name,
                self.broker_id
            ));
        }

        let is_reliable = self
            .resources
            .topic
            .get_dispatch_strategy(topic_name)
            .await
            .map(|ds| matches!(ds, ConfigDispatchStrategy::Reliable))
            .unwrap_or(false);

        // Re-check right before sealing: the move must still be this broker's pending
        // unload or rebalance. If this broker was paused and the leader has reassigned
        // the topic meanwhile, sealing would write over the new owner's state.
        let still_ours = self
            .resources
            .cluster
            .get_unassigned_marker(topic_name)
            .await
            .map(|m| {
                crate::resources::cluster::marker_is_pending_move(&m)
                    && crate::resources::cluster::marker_from_broker(&m) == Some(self.broker_id)
            })
            .unwrap_or(false);
        if !still_ours {
            warn!(
                topic = %topic_name,
                broker_id = %self.broker_id,
                "unload marker changed before sealing, releasing the topic without handing it over"
            );
            return self.release_local(topic_name).await;
        }

        if is_reliable {
            self.unload_reliable_topic(topic_name).await?;
        } else {
            self.unload_non_reliable_topic(topic_name).await?;
        }
        let handed_over = self
            .resources
            .cluster
            .mark_topic_unload_ready(topic_name, self.broker_id)
            .await?;
        if !handed_over {
            warn!(
                topic = %topic_name,
                broker_id = %self.broker_id,
                "unload marker changed while sealing, the topic was not handed over by this broker"
            );
        }
        Ok(())
    }

    /// Stop serving a topic that now belongs to another broker, without writing anything.
    ///
    /// No seal, no export, no cursor flush, no metadata change: this broker's view is out
    /// of date (for example it was paused past its registration TTL and the topic failed
    /// over). Local files are kept: they may hold the only copy of messages that were never
    /// exported.
    pub(crate) async fn release_local(&self, topic_name: &str) -> Result<()> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            topic.unavailable_topic().await;
        }
        let topic = match self.topic_registry.remove_topic(topic_name) {
            Some(t) => t,
            None => {
                // Not loaded here, but storage may still be open from an earlier lookup.
                let _ = self.storage_factory.close_topic(topic_name).await;
                return Ok(());
            }
        };
        let (producers, consumers) = topic.close_with(false).await?;
        for producer_id in producers {
            self.producers.remove(&producer_id);
        }
        for consumer_id in consumers {
            self.consumers.remove(&consumer_id);
        }
        if let Err(e) = self.storage_factory.close_topic(topic_name).await {
            warn!(topic = %topic_name, error = %e, "closing local storage of a released topic failed");
        }
        warn!(
            topic = %topic_name,
            broker_id = %self.broker_id,
            "released topic owned by another broker, local files kept"
        );
        gauge!(BROKER_TOPICS_OWNED.name).decrement(1);
        Ok(())
    }

    /// Stop serving all local topics for a shutdown that keeps them on this broker.
    ///
    /// Stops new publishes, waits for every reliable subscription to flush its cursor,
    /// then closes local storage without sealing. Ownership and metadata are unchanged,
    /// so after a restart this broker serves the same topics from the same WAL.
    pub(crate) async fn shutdown_keep_topics(&self) {
        let topics = self.topic_registry.get_all_topics();
        for topic_name in &topics {
            if let Some(topic) = self.topic_registry.get_topic(topic_name) {
                topic.unavailable_topic().await;
            }
        }
        // Bound each flush so one slow metadata write cannot use the whole shutdown
        // budget: storage is closed for every topic either way.
        const FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
        for topic_name in &topics {
            match tokio::time::timeout(FLUSH_TIMEOUT, self.flush_subscription_cursors(topic_name))
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    warn!(topic = %topic_name, error = %e, "cursor flush on shutdown failed")
                }
                Err(_) => warn!(topic = %topic_name, "cursor flush on shutdown timed out"),
            }
            if let Err(e) = self.storage_factory.close_topic(topic_name).await {
                warn!(topic = %topic_name, error = %e, "closing storage on shutdown failed");
            }
        }
        info!(
            broker_id = %self.broker_id,
            topics = topics.len(),
            "topics kept on this broker, progress saved"
        );
    }

    /// Delete the stored data of a topic that is not loaded on this broker.
    /// Used to finish an explicit `topic delete` addressed to this broker.
    pub(crate) async fn delete_storage_only(&self, topic_name: &str) -> Result<()> {
        self.delete_storage_metadata(topic_name).await
    }

    async fn unload_non_reliable_topic(&self, topic_name: &str) -> Result<()> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            topic.unavailable_topic().await;
        }

        let topic = self
            .topic_registry
            .remove_topic(topic_name)
            .ok_or_else(|| anyhow!("Failed to remove topic from registry"))?;
        let (producers, consumers) = topic.close().await?;

        for producer_id in producers {
            self.producers.remove(&producer_id);
        }
        for consumer_id in consumers {
            self.consumers.remove(&consumer_id);
        }

        // Delete producer metadata; keep delivery/schema/namespace; optionally cleanup subscriptions
        let _ = self.resources.topic.delete_all_producers(topic_name).await;
        let _ = self
            .resources
            .topic
            .delete_all_subscriptions(topic_name)
            .await;

        gauge!(BROKER_TOPICS_OWNED.name).decrement(1);
        Ok(())
    }

    async fn unload_reliable_topic(&self, topic_name: &str) -> Result<()> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            topic.unavailable_topic().await;
        }

        let _ = self.flush_subscription_cursors(topic_name).await;
        self.seal_persistent_storage(topic_name).await?;

        let topic = self
            .topic_registry
            .remove_topic(topic_name)
            .ok_or_else(|| anyhow!("Failed to remove topic from registry"))?;
        let (producers, consumers) = topic.close().await?;

        for producer_id in producers {
            self.producers.remove(&producer_id);
        }
        for consumer_id in consumers {
            self.consumers.remove(&consumer_id);
        }

        // Delete only producer metadata
        let _ = self.resources.topic.delete_all_producers(topic_name).await;

        gauge!(BROKER_TOPICS_OWNED.name).decrement(1);
        Ok(())
    }

    /// Best-effort flush of all subscription cursors for a topic (reliable only).
    async fn flush_subscription_cursors(&self, topic_name: &str) -> Result<()> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            let subscriptions = topic.subscriptions.read().await;
            for (sub_name, subscription) in subscriptions.iter() {
                if let Some(dispatcher) = &subscription.dispatcher {
                    if let Err(e) = dispatcher.flush_progress_now().await {
                        warn!(topic = %topic_name, subscription = %sub_name, error = %e, "cursor flush failed");
                    }
                }
            }
        }
        Ok(())
    }

    //======================== Producer Ops ========================
    /// Creates and registers a producer on the given topic and updates metadata/metrics.
    pub(crate) async fn create_producer(
        &self,
        producer_name: &str,
        producer_id: u64,
        producer_access_mode: i32,
        topic_name: &str,
    ) -> Result<u64> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            let producer_config = topic
                .create_producer(producer_id, producer_name, producer_access_mode)
                .await?;

            self.producers.insert(producer_id, topic_name.to_string());

            gauge!(TOPIC_ACTIVE_PRODUCERS.name, "topic" => topic_name.to_string()).increment(1);

            // Dual-track producer count
            let producer_count = topic.get_producer_count().await;
            self.metrics_collector
                .set_producer_count(topic_name, producer_count)
                .await;

            self.resources
                .topic
                .create_producer(producer_id, topic_name, producer_config)
                .await?;
        } else {
            return Err(anyhow!("Unable to find the topic: {}", topic_name));
        }

        Ok(producer_id)
    }

    /// Locates the topic managed by `producer_id`, if available.
    pub(crate) fn find_topic_by_producer(&self, producer_id: u64) -> Option<Arc<Topic>> {
        if let Some(topic_name) = self.producers.get_topic(producer_id) {
            self.topic_registry.get_topic(&topic_name)
        } else {
            None
        }
    }

    /// Returns true if the producer is healthy according to its topic state.
    pub(crate) async fn health_producer(&self, producer_id: u64) -> bool {
        if let Some(topic) = self.find_topic_by_producer(producer_id) {
            return topic.get_producer_status(producer_id).await;
        }
        false
    }

    //======================== Consumer Ops ========================
    /// Subscribes to a topic, registers the consumer, persists subscription and updates metrics.
    pub(crate) async fn subscribe(
        &self,
        topic_name: String,
        subscription_options: SubscriptionOptions,
    ) -> Result<u64> {
        // Consumers that are gone must not block an exclusive subscription or fill
        // the consumer limits.
        self.reap_expired_consumers(&topic_name).await;

        let consumer_id = self
            .topic_registry
            .subscribe_async(topic_name.clone(), subscription_options.clone())
            .await?;

        let sub_name_clone = subscription_options.subscription_name.clone();
        self.consumers
            .insert(consumer_id, topic_name.clone(), sub_name_clone);

        gauge!(TOPIC_ACTIVE_CONSUMERS.name, "topic" => topic_name.clone()).increment(1);

        // Dual-track consumer count
        if let Some(topic) = self.topic_registry.get_topic(&topic_name) {
            let consumer_count = topic.get_consumer_count().await;
            self.metrics_collector
                .set_consumer_count(&topic_name, consumer_count)
                .await;
        }

        let sub_options = serde_json::to_value(&subscription_options)?;
        self.resources
            .topic
            .create_subscription(
                &subscription_options.subscription_name,
                &topic_name,
                sub_options,
            )
            .await?;

        if let Some(topic) = self.topic_registry.get_topic(&topic_name) {
            let failure_policy = {
                let subscriptions = topic.subscriptions.read().await;
                subscriptions
                    .get(&subscription_options.subscription_name)
                    .map(|subscription| subscription.failure_policy.clone())
            };

            if let Some(failure_policy) = failure_policy {
                self.resources
                    .topic
                    .set_subscription_failure_policy(
                        &subscription_options.subscription_name,
                        &topic_name,
                        &failure_policy,
                    )
                    .await?;
            }
        }

        Ok(consumer_id)
    }

    /// Finds consumer by id via the consumer index and topic subscriptions.
    pub(crate) async fn find_consumer_by_id(&self, consumer_id: u64) -> Option<Consumer> {
        if let Some((topic_name, subscription_name)) = self.consumers.get(consumer_id) {
            if let Some(topic) = self.topic_registry.get_topic(&topic_name) {
                if let Some(subscription) = topic.subscriptions.read().await.get(&subscription_name)
                {
                    return subscription.get_consumer(consumer_id);
                }
            }
        }
        None
    }

    /// Finds consumer by id for streaming operations.
    /// The consumer contains session (with rx_cons) needed for message streaming.
    /// This is an alias for find_consumer_by_id but makes the streaming use-case explicit.
    pub(crate) async fn find_consumer_for_streaming(&self, consumer_id: u64) -> Option<Consumer> {
        self.find_consumer_by_id(consumer_id).await
    }

    /// Returns true if the consumer is still registered. A health check is a sign of
    /// life that keeps the consumer from expiring.
    pub(crate) async fn health_consumer(&self, consumer_id: u64) -> bool {
        match self.find_consumer_by_id(consumer_id).await {
            Some(consumer) => {
                consumer.touch();
                true
            }
            None => false,
        }
    }

    /// Returns the consumer_id if a consumer with the given name exists on the subscription.
    pub(crate) async fn check_if_consumer_exist(
        &self,
        consumer_name: &str,
        subscription_name: &str,
        topic_name: &str,
    ) -> Option<u64> {
        let topic = self.topic_registry.get_topic(topic_name)?;
        topic
            .validate_consumer(subscription_name, consumer_name)
            .await
    }

    /// Signals subscription dispatch to resume when a consumer reconnects (reliable mode).
    /// A consumer's stream attached: put a Key-Shared consumer back in its dispatcher's
    /// ring (it may have been evicted while disconnected). Call only on connect, never
    /// on disconnect. No-op for other subscription types.
    pub(crate) async fn reattach_consumer(&self, consumer_id: u64) {
        let Some((topic_name, subscription_name)) = self.consumers.get(consumer_id) else {
            return;
        };
        let Some(topic) = self.topic_registry.get_topic(&topic_name) else {
            return;
        };
        let subscriptions = topic.subscriptions.read().await;
        if let Some(subscription) = subscriptions.get(&subscription_name) {
            if let Err(e) = subscription.reattach_key_shared(consumer_id).await {
                tracing::warn!(consumer_id = %consumer_id, error = %e, "failed to re-add Key-Shared consumer");
            }
        }
    }

    /// Store the key filters sent by a consumer that reconnects under the same name.
    pub(crate) async fn update_consumer_key_filters(&self, consumer_id: u64, filters: Vec<String>) {
        let Some((topic_name, subscription_name)) = self.consumers.get(consumer_id) else {
            return;
        };
        let Some(topic) = self.topic_registry.get_topic(&topic_name) else {
            return;
        };
        let mut subscriptions = topic.subscriptions.write().await;
        if let Some(subscription) = subscriptions.get_mut(&subscription_name) {
            subscription.update_key_filters(consumer_id, filters);
        }
    }

    pub(crate) async fn trigger_dispatcher_on_reconnect(&self, consumer_id: u64) {
        if let Some((topic_name, subscription_name)) = self.consumers.get(consumer_id) {
            if let Some(topic) = self.topic_registry.get_topic(&topic_name) {
                let dispatcher = {
                    let subscriptions = topic.subscriptions.read().await;
                    subscriptions
                        .get(&subscription_name)
                        .and_then(|subscription| subscription.dispatcher.clone())
                };

                if let Some(dispatcher) = dispatcher {
                    if let Err(e) = dispatcher.reset_pending(consumer_id).await {
                        tracing::warn!(consumer_id = %consumer_id, error = %e, "failed to reset pending state");
                    }
                    if let Err(e) = dispatcher.wake_dispatch() {
                        tracing::warn!(consumer_id = %consumer_id, error = %e, "failed to wake dispatcher");
                    }
                }
            } else {
                tracing::warn!(
                    consumer_id = %consumer_id,
                    "topic not found when trying to trigger dispatcher"
                );
            }
        } else {
            tracing::warn!(
                consumer_id = %consumer_id,
                "consumer not found in consumer registry when trying to trigger dispatcher"
            );
        }
    }

    /// Unsubscribes from a topic if there are no active consumers and removes the subscription from metadata.
    pub(crate) async fn unsubscribe(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<()> {
        if let Some(topic) = self.topic_registry.get_topic(topic_name) {
            if let Some(value) = topic.check_subscription(subscription_name).await {
                if value == false {
                    topic.unsubscribe(subscription_name).await;
                    let _ = self
                        .resources
                        .topic
                        .delete_subscription(subscription_name, topic_name)
                        .await;
                    return Ok(());
                }
            }
        }

        Err(anyhow!(
            "Unable to unsubscribe as the subscription {} has active consumers",
            subscription_name
        ))
    }

    // ===== Schema Configuration Operations (Admin) =====

    /// Configure schema settings for a topic (admin-only).
    ///
    /// This allows administrators to assign or change a topic's schema subject
    /// and validation settings, overriding first producer's assignment.
    pub(crate) async fn configure_topic_schema(
        &self,
        topic_name: &str,
        schema_subject: String,
        validation_policy: ValidationPolicy,
        enable_payload_validation: bool,
    ) -> Result<String, Status> {
        info!(
            topic = %topic_name,
            subject = %schema_subject,
            policy = ?validation_policy,
            "configuring schema for topic"
        );

        // Get the topic from the registry
        let topic = self.topic_registry.get_topic(topic_name).ok_or_else(|| {
            Status::not_found(format!("Topic '{}' not found on this broker", topic_name))
        })?;

        // Set schema subject for the topic
        topic
            .set_schema_ref(danube_core::proto::SchemaReference {
                subject: schema_subject.clone(),
                version_ref: None,
            })
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "Failed to set schema subject '{}': {}",
                    schema_subject, e
                ))
            })?;

        // Configure validation settings
        topic
            .configure_schema_validation(validation_policy, enable_payload_validation)
            .await;

        // Persist configuration to store
        let config = crate::resources::TopicSchemaConfig {
            subject: schema_subject.clone(),
            validation_policy,
            enable_payload_validation,
        };
        self.resources
            .topic
            .store_schema_config(topic_name, &config)
            .await
            .map_err(|e| Status::internal(format!("Failed to persist schema config: {}", e)))?;

        info!(
            topic = %topic_name,
            subject = %schema_subject,
            "successfully configured topic with schema (persisted to ETCD)"
        );

        Ok(format!(
            "Topic '{}' configured with schema '{}', validation policy '{:?}', payload validation {}",
            topic_name,
            schema_subject,
            validation_policy,
            if enable_payload_validation { "enabled" } else { "disabled" }
        ))
    }

    /// Update validation policy for a topic (admin-only).
    ///
    /// This allows administrators to adjust validation strictness without
    /// changing the schema subject.
    pub(crate) async fn update_topic_validation_policy(
        &self,
        topic_name: &str,
        validation_policy: ValidationPolicy,
        enable_payload_validation: bool,
    ) -> Result<String, Status> {
        info!(
            topic = %topic_name,
            policy = ?validation_policy,
            "updating validation policy for topic"
        );

        // Get the topic from the registry
        let topic = self.topic_registry.get_topic(topic_name).ok_or_else(|| {
            Status::not_found(format!("Topic '{}' not found on this broker", topic_name))
        })?;

        // Update validation settings
        topic
            .configure_schema_validation(validation_policy, enable_payload_validation)
            .await;

        // Get current schema subject (required for ETCD storage)
        let schema_subject = topic.get_schema_subject().await.ok_or_else(|| {
            Status::failed_precondition(format!(
                "Topic '{}' has no schema subject configured. Use ConfigureTopicSchema first.",
                topic_name
            ))
        })?;

        // Persist updated configuration to store
        let config = crate::resources::TopicSchemaConfig {
            subject: schema_subject,
            validation_policy,
            enable_payload_validation,
        };
        self.resources
            .topic
            .store_schema_config(topic_name, &config)
            .await
            .map_err(|e| Status::internal(format!("Failed to persist validation policy: {}", e)))?;

        info!(
            topic = %topic_name,
            "successfully updated validation policy (persisted to ETCD)"
        );

        Ok(format!(
            "Validation policy updated to '{:?}', payload validation {}",
            validation_policy,
            if enable_payload_validation {
                "enabled"
            } else {
                "disabled"
            }
        ))
    }

    /// Get current schema configuration for a topic.
    ///
    /// Returns the schema subject, validation policy, payload validation setting,
    /// and subject's schema_id (base ID for the subject, not version-specific).
    /// Note: Topics can have messages with multiple schema versions from the same subject.
    pub(crate) async fn get_topic_schema_config(
        &self,
        topic_name: &str,
    ) -> Result<(String, ValidationPolicy, bool, u64), Status> {
        info!(topic = %topic_name, "getting schema config for topic");

        // Get the topic from registry
        let topic = self.topic_registry.get_topic(topic_name).ok_or_else(|| {
            Status::not_found(format!("Topic '{}' not found on this broker", topic_name))
        })?;

        // Get schema subject
        let schema_subject = topic
            .get_schema_subject()
            .await
            .unwrap_or_else(|| String::from(""));

        // Get validation policy
        let validation_policy = topic.get_validation_policy().await;

        // Get payload validation setting
        let enable_payload_validation = topic.get_payload_validation_enabled().await;

        // Get subject's schema_id (base ID for the subject, not version-specific)
        let schema_id = topic.get_subject_schema_id().await.unwrap_or(0);

        info!(
            topic = %topic_name,
            subject = %schema_subject,
            policy = ?validation_policy,
            subject_schema_id = %schema_id,
            "topic schema config"
        );

        Ok((
            schema_subject,
            validation_policy,
            enable_payload_validation,
            schema_id,
        ))
    }
}

#[derive(Debug, Clone)]
/// In-memory registry for producers: producer_id -> topic_name.
pub(crate) struct ProducerRegistry(Arc<DashMap<u64, String>>);

impl ProducerRegistry {
    /// Creates an empty producer registry.
    pub(crate) fn new() -> Self {
        Self(Arc::new(DashMap::new()))
    }

    /// Inserts/updates the mapping for `producer_id`.
    pub(crate) fn insert(&self, producer_id: u64, topic_name: String) {
        self.0.insert(producer_id, topic_name);
    }

    /// Removes a producer mapping if present.
    pub(crate) fn remove(&self, producer_id: &u64) {
        self.0.remove(producer_id);
    }

    /// Returns true if a `producer_id` is registered.
    #[allow(dead_code)]
    pub(crate) fn contains(&self, producer_id: u64) -> bool {
        self.0.contains_key(&producer_id)
    }

    /// Returns the topic name for `producer_id`, if registered.
    pub(crate) fn get_topic(&self, producer_id: u64) -> Option<String> {
        self.0.get(&producer_id).map(|r| r.value().clone())
    }
}

#[derive(Debug, Clone)]
/// In-memory registry for consumers: consumer_id -> (topic_name, subscription_name).
pub(crate) struct ConsumerRegistry(Arc<DashMap<u64, (String, String)>>);

impl ConsumerRegistry {
    /// Creates an empty consumer registry.
    pub(crate) fn new() -> Self {
        Self(Arc::new(DashMap::new()))
    }

    /// Inserts/updates the mapping for `consumer_id`.
    pub(crate) fn insert(&self, consumer_id: u64, topic_name: String, subscription_name: String) {
        self.0.insert(consumer_id, (topic_name, subscription_name));
    }

    /// Removes a consumer mapping if present.
    pub(crate) fn remove(&self, consumer_id: &u64) {
        self.0.remove(consumer_id);
    }

    /// Returns the (topic, subscription) pair for `consumer_id`, if registered.
    pub(crate) fn get(&self, consumer_id: u64) -> Option<(String, String)> {
        self.0.get(&consumer_id).map(|e| e.value().clone())
    }
}

/// How often the consumer expiry service looks for consumers that are gone.
const CONSUMER_EXPIRY_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Keep the consumer registry, the topic gauge and the load report in step after
/// consumers were removed from a topic.
async fn forget_consumers(
    registry: &ConsumerRegistry,
    metrics_collector: &MetricsCollector,
    topic: &Topic,
    removed: &[u64],
) {
    if removed.is_empty() {
        return;
    }
    for consumer_id in removed {
        registry.remove(consumer_id);
    }
    gauge!(TOPIC_ACTIVE_CONSUMERS.name, "topic" => topic.topic_name.clone())
        .decrement(removed.len() as f64);
    let count = topic.get_consumer_count().await;
    metrics_collector
        .set_consumer_count(&topic.topic_name, count)
        .await;
    info!(
        topic = %topic.topic_name,
        removed = removed.len(),
        "removed consumers that were gone"
    );
}
