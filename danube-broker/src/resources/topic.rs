use crate::metadata_storage::MetadataStorage;
use anyhow::{anyhow, Result};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::{MetaOptions, MetadataStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    policies::Policies, resources::BASE_TOPICS_PATH, subscription::SubscriptionFailurePolicy,
    utils::join_path,
};
use danube_schema::ValidationPolicy;

#[derive(Debug, Clone)]
pub(crate) struct TopicResources {
    store: MetadataStorage,
}

impl TopicResources {
    pub(crate) fn new(store: MetadataStorage) -> Self {
        TopicResources { store }
    }
    pub(crate) async fn topic_exists(&self, topic_name: &str) -> Result<bool> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name]);
        let topic = self.store.get(&path, MetaOptions::None).await?;
        if topic.is_none() {
            return Ok(false);
        }

        Ok(true)
    }

    pub(crate) async fn create(&self, path: &str, data: Value) -> Result<()> {
        self.store.put(path, data, MetaOptions::None).await?;
        Ok(())
    }

    pub(crate) async fn delete(&self, path: &str) -> Result<()> {
        let _prev_value = self.store.delete(path).await?;
        Ok(())
    }

    pub(crate) async fn add_topic_policy(
        &self,
        topic_name: &str,
        policies: Policies,
    ) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "policy"]);
        let data = serde_json::to_value(policies).unwrap();
        self.create(&path, data).await?;

        Ok(())
    }

    pub(crate) async fn add_topic_delivery(
        &self,
        topic_name: &str,
        dispatch_strategy: ConfigDispatchStrategy,
    ) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "delivery"]);
        let data = serde_json::to_value(dispatch_strategy).unwrap();
        self.create(&path, data).await?;

        Ok(())
    }

    pub(crate) async fn set_topic_intent(&self, topic_name: &str, intent: Value) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "intent"]);
        self.create(&path, intent).await
    }

    pub(crate) async fn get_topic_intent(
        &self,
        topic_name: &str,
    ) -> Option<crate::stream_intent::ExpandedStreamSettings> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "intent"]);
        let value = self
            .store
            .get(&path, MetaOptions::None)
            .await
            .ok()
            .flatten()?;
        serde_json::from_value::<crate::stream_intent::ExpandedStreamSettings>(value).ok()
    }

    pub(crate) async fn set_topic_storage_mode(&self, topic_name: &str, mode: &str) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "storage_mode"]);
        self.create(&path, serde_json::json!({ "mode": mode }))
            .await
    }

    pub(crate) async fn get_topic_storage_mode(&self, topic_name: &str) -> Option<String> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "storage_mode"]);
        let value = self
            .store
            .get(&path, MetaOptions::None)
            .await
            .ok()
            .flatten()?;
        value
            .get("mode")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    }

    pub(crate) async fn get_topic_producers(&self, topic_name: &str) -> Vec<String> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "producers"]);
        self.store.get_childrens(&path).await.unwrap_or_default()
    }

    /// Delete the topic's schema config. For a partition this is the base topic's key,
    /// so deleting a partitioned topic (all its partitions) leaves nothing behind.
    pub(crate) async fn delete_topic_schema(&self, topic_name: &str) -> Result<()> {
        self.store.delete(&schema_config_path(topic_name)).await?;
        Ok(())
    }

    pub(crate) async fn delete_topic_delivery(&self, topic_name: &str) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "delivery"]);
        self.delete(&path).await?;
        Ok(())
    }

    pub(crate) async fn delete_topic_policy(&self, topic_name: &str) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "policy"]);
        self.delete(&path).await?;
        Ok(())
    }

    pub(crate) async fn delete_all_producers(&self, topic_name: &str) -> Result<()> {
        let prefix = join_path(&[BASE_TOPICS_PATH, topic_name, "producers"]);
        let keys = self.store.get_childrens(&prefix).await.unwrap_or_default();
        for key in keys {
            // delete each producer key
            self.delete(&key).await?;
        }
        // also delete the producers directory marker if present
        let _ = self.delete(&prefix).await;
        Ok(())
    }

    pub(crate) async fn delete_all_subscriptions(&self, topic_name: &str) -> Result<()> {
        let prefix = join_path(&[BASE_TOPICS_PATH, topic_name, "subscriptions"]);
        let keys = self.store.get_childrens(&prefix).await.unwrap_or_default();
        for key in keys {
            self.delete(&key).await?;
        }
        let _ = self.delete(&prefix).await;
        Ok(())
    }

    pub(crate) async fn delete_topic_root(&self, topic_name: &str) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name]);
        self.delete(&path).await?;
        Ok(())
    }

    pub(crate) async fn create_topic(&self, topic_name: &str, num_partitions: usize) -> Result<()> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name]);

        //TODO! figure out how to support the partitions
        self.create(&path, num_partitions.into()).await?;

        Ok(())
    }

    pub(crate) async fn create_producer(
        &self,
        producer_id: u64,
        topic_name: &str,
        producer_config: Value,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "producers",
            &producer_id.to_string(),
        ]);

        self.create(&path, producer_config).await?;

        Ok(())
    }

    pub(crate) async fn create_subscription(
        &self,
        subscription_name: &str,
        topic_name: &str,
        sub_options: Value,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
        ]);

        self.create(&path, sub_options).await?;

        Ok(())
    }

    pub(crate) async fn delete_subscription(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<()> {
        let cursor_path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "cursor",
        ]);
        let failure_policy_path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "failure_policy",
        ]);
        let dispatch_config_path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "dispatch_config",
        ]);
        let checkpoints_path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "checkpoints",
        ]);
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
        ]);

        let _ = self.delete(&cursor_path).await;
        let _ = self.delete(&failure_policy_path).await;
        let _ = self.delete(&dispatch_config_path).await;
        let _ = self.delete(&checkpoints_path).await;
        self.delete(&path).await?;

        Ok(())
    }

    pub(crate) async fn get_dispatch_strategy(
        &self,
        topic_name: &str,
    ) -> Option<ConfigDispatchStrategy> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "delivery"]);
        let value = self.store.get(&path, MetaOptions::None).await.ok()??;
        serde_json::from_value(value).ok()
    }

    pub(crate) async fn get_policies(&self, topic_name: &str) -> Option<Policies> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "policy"]);
        let value = self.store.get(&path, MetaOptions::None).await.ok()??;
        serde_json::from_value(value).ok()
    }

    //return the list of subscriptions and their respective type
    pub(crate) async fn get_subscription_for_topic(&self, topic_name: &str) -> Vec<String> {
        let path = join_path(&[BASE_TOPICS_PATH, topic_name, "subscriptions"]);

        let mut subscriptions = Vec::new();

        let paths = self.store.get_childrens(&path).await.unwrap_or_default();

        for key in paths {
            let suffix = key.strip_prefix(&path).unwrap_or(&key);
            let sub = suffix.trim_start_matches('/').split('/').next();
            if let Some(subscription) = sub.filter(|s| !s.is_empty()) {
                // A subscription owns several child keys (metadata, cursor,
                // failure_policy, ...); list each subscription name once.
                if !subscriptions.iter().any(|s| s == subscription) {
                    subscriptions.push(subscription.to_string());
                }
            }
        }

        subscriptions
    }

    // Cursor helpers
    pub(crate) async fn set_subscription_cursor(
        &self,
        subscription_name: &str,
        topic_name: &str,
        offset: u64,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "cursor",
        ]);
        let value = Value::from(offset);
        self.create(&path, value).await
    }

    pub(crate) async fn set_subscription_next_offset(
        &self,
        subscription_name: &str,
        topic_name: &str,
        next_offset: u64,
    ) -> Result<()> {
        self.set_subscription_checkpoints(
            subscription_name,
            topic_name,
            &std::collections::HashMap::new(),
        )
        .await?;
        self.set_subscription_start(subscription_name, topic_name, next_offset)
            .await
    }

    /// Persist the next offset a subscription should read, without touching its
    /// checkpoints. `next_offset` 0 means "from the first message".
    pub(crate) async fn set_subscription_start(
        &self,
        subscription_name: &str,
        topic_name: &str,
        next_offset: u64,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "cursor",
        ]);
        let value = if next_offset > 0 {
            Value::from(next_offset - 1)
        } else {
            serde_json::json!({ "next_offset": 0 })
        };
        self.create(&path, value).await
    }

    pub(crate) async fn get_subscription_cursor(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<u64>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "cursor",
        ]);
        let maybe = self.store.get(&path, MetaOptions::None).await?;
        if let Some(val) = maybe {
            if let Some(off) = val.as_u64() {
                return Ok(Some(off));
            }
            if let Some(next) = val.get("next_offset").and_then(|v| v.as_u64()) {
                return Ok(if next == 0 { None } else { Some(next - 1) });
            }
        }
        Ok(None)
    }

    pub(crate) async fn get_subscription_start_offset(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<u64>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "cursor",
        ]);
        let maybe = self.store.get(&path, MetaOptions::None).await?;
        if let Some(val) = maybe {
            if let Some(off) = val.as_u64() {
                return Ok(Some(off.saturating_add(1)));
            }
            if let Some(next) = val.get("next_offset").and_then(|v| v.as_u64()) {
                return Ok(Some(next));
            }
        }
        Ok(None)
    }

    pub(crate) async fn set_subscription_checkpoints(
        &self,
        subscription_name: &str,
        topic_name: &str,
        checkpoints: &std::collections::HashMap<u64, String>,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "checkpoints",
        ]);
        if checkpoints.is_empty() {
            let _ = self.store.delete(&path).await;
            return Ok(());
        }
        let string_map: std::collections::HashMap<String, &String> = checkpoints
            .iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        let data = serde_json::to_value(string_map)?;
        self.store.put(&path, data, MetaOptions::None).await?;
        Ok(())
    }

    pub(crate) async fn get_subscription_checkpoints(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<std::collections::HashMap<u64, String>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "checkpoints",
        ]);
        match self.store.get(&path, MetaOptions::None).await? {
            Some(value) => {
                let raw: std::collections::HashMap<String, String> =
                    serde_json::from_value(value).unwrap_or_default();
                let mut parsed = std::collections::HashMap::with_capacity(raw.len());
                for (k, v) in raw {
                    if let Ok(off) = k.parse::<u64>() {
                        parsed.insert(off, v);
                    }
                }
                Ok(parsed)
            }
            None => Ok(std::collections::HashMap::new()),
        }
    }

    pub(crate) async fn set_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
        failure_policy: &SubscriptionFailurePolicy,
    ) -> Result<()> {
        failure_policy.validate()?;
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "failure_policy",
        ]);
        let data = serde_json::to_value(failure_policy)?;
        self.store.put(&path, data, MetaOptions::None).await?;
        Ok(())
    }

    pub(crate) async fn get_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<SubscriptionFailurePolicy>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "failure_policy",
        ]);

        match self.store.get(&path, MetaOptions::None).await? {
            Some(value) => {
                let policy: SubscriptionFailurePolicy =
                    serde_json::from_value(value).map_err(|e| {
                        anyhow!("Failed to deserialize subscription failure policy: {}", e)
                    })?;
                Ok(Some(policy))
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn get_subscription_options(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<Value>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
        ]);
        self.store
            .get(&path, MetaOptions::None)
            .await
            .map_err(|e| anyhow::anyhow!(e))
    }

    pub(crate) async fn ensure_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<SubscriptionFailurePolicy> {
        match self
            .get_subscription_failure_policy(subscription_name, topic_name)
            .await?
        {
            Some(policy) => {
                policy.validate()?;
                Ok(policy)
            }
            None => {
                let mut policy = SubscriptionFailurePolicy::new(topic_name);
                if let Some(intent) = self.get_topic_intent(topic_name).await {
                    policy.max_redelivery_count = intent.max_retries;
                    policy.base_redelivery_delay_ms = intent.backoff_ms;
                    if let Some(ref suffix) = intent.dlq_suffix {
                        if !suffix.trim().is_empty() {
                            policy.poison_policy =
                                crate::subscription::SubscriptionPoisonPolicy::DeadLetter;
                            policy.dead_letter_topic = Some(format!("{}{}", topic_name, suffix));
                        }
                    }
                }
                policy.validate()?;
                self.set_subscription_failure_policy(subscription_name, topic_name, &policy)
                    .await?;
                Ok(policy)
            }
        }
    }

    /// Store per-subscription dispatch config override (max_unacked_messages).
    pub(crate) async fn set_subscription_dispatch_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
        max_unacked_messages: usize,
    ) -> Result<()> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "dispatch_config",
        ]);
        let data = serde_json::to_value(
            serde_json::json!({ "max_unacked_messages": max_unacked_messages }),
        )?;
        self.store.put(&path, data, MetaOptions::None).await?;
        Ok(())
    }

    /// Get per-subscription dispatch config override.
    pub(crate) async fn get_subscription_dispatch_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<usize>> {
        let path = join_path(&[
            BASE_TOPICS_PATH,
            topic_name,
            "subscriptions",
            subscription_name,
            "dispatch_config",
        ]);
        match self.store.get(&path, MetaOptions::None).await? {
            Some(value) => {
                let max = value
                    .get("max_unacked_messages")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as usize);
                Ok(max)
            }
            None => Ok(None),
        }
    }

    // ========== Topic schema binding ==========
    //
    // One key per topic, under its own prefix: `/schema_bindings/{topic}`. A partition
    // reads and writes the key of its base topic, so a partitioned topic is configured
    // once, atomically. The prefix holds nothing else, so the owner's watch and the
    // in-use scan only ever see bindings.

    /// Store the schema config of a topic (of its base topic, for a partition).
    pub(crate) async fn store_schema_config(
        &self,
        topic_name: &str,
        config: &TopicSchemaConfig,
    ) -> Result<()> {
        let data = serde_json::to_value(config)?;
        self.store
            .put(&schema_config_path(topic_name), data, MetaOptions::None)
            .await?;
        Ok(())
    }

    /// The schema config of a topic (of its base topic, for a partition).
    pub(crate) async fn get_schema_config(
        &self,
        topic_name: &str,
    ) -> Result<Option<TopicSchemaConfig>> {
        match self
            .store
            .get(&schema_config_path(topic_name), MetaOptions::None)
            .await?
        {
            Some(value) => {
                let config: TopicSchemaConfig = serde_json::from_value(value)
                    .map_err(|e| anyhow!("Failed to deserialize schema config: {}", e))?;
                Ok(Some(config))
            }
            None => Ok(None),
        }
    }

    /// Topics (base names) whose schema config binds `subject`.
    pub(crate) async fn topics_using_subject(&self, subject: &str) -> Result<Vec<String>> {
        let mut topics = Vec::new();
        for key in self.store.get_childrens(SCHEMA_BINDINGS_PREFIX).await? {
            let Some(topic) = topic_from_schema_config_key(&key) else {
                continue;
            };
            if let Ok(Some(config)) = self.get_schema_config(topic).await {
                if config.subject == subject {
                    topics.push(topic.to_string());
                }
            }
        }
        Ok(topics)
    }
}

/// Raft prefix of topic schema bindings: `/schema_bindings/{namespace}/{topic}`.
pub(crate) const SCHEMA_BINDINGS_PREFIX: &str = "/schema_bindings/";

/// The topic whose key holds the schema config: the base topic for a partition.
pub(crate) fn schema_config_topic(topic_name: &str) -> &str {
    crate::resources::partition_base(topic_name).unwrap_or(topic_name)
}

fn schema_config_path(topic_name: &str) -> String {
    let topic = schema_config_topic(topic_name);
    format!(
        "{}{}",
        SCHEMA_BINDINGS_PREFIX,
        topic.strip_prefix('/').unwrap_or(topic)
    )
}

/// Topic name (`/namespace/topic`) from a `/schema_bindings/...` key, if it is one.
pub(crate) fn topic_from_schema_config_key(key: &str) -> Option<&str> {
    key.strip_prefix(SCHEMA_BINDINGS_PREFIX)
        .filter(|t| !t.is_empty())
        .map(|_| &key[SCHEMA_BINDINGS_PREFIX.len() - 1..])
}

/// Kind of per-subscription configuration key stored under `/topics/.../subscriptions/{sub}/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubscriptionConfigKind {
    FailurePolicy,
    DispatchConfig,
}

/// Parse `/topics/{ns}/{topic}/subscriptions/{sub}/(failure_policy|dispatch_config)`
/// into `(topic_with_leading_slash, subscription_name, kind)`.
pub(crate) fn parse_subscription_config_key(
    key: &str,
) -> Option<(String, &str, SubscriptionConfigKind)> {
    let rest = key.strip_prefix(BASE_TOPICS_PATH)?.strip_prefix('/')?;
    let (rest, kind) = if let Some(prefix) = rest.strip_suffix("/failure_policy") {
        (prefix, SubscriptionConfigKind::FailurePolicy)
    } else if let Some(prefix) = rest.strip_suffix("/dispatch_config") {
        (prefix, SubscriptionConfigKind::DispatchConfig)
    } else {
        return None;
    };
    let (topic, sub) = rest.rsplit_once("/subscriptions/")?;
    if topic.is_empty() || sub.is_empty() || sub.contains('/') {
        return None;
    }
    Some((format!("/{}", topic), sub, kind))
}

/// Schema binding of a topic: subject plus validation settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TopicSchemaConfig {
    /// Schema subject assigned to this topic
    pub subject: String,
    /// Validation policy (None/Warn/Enforce) - topic-level
    pub validation_policy: ValidationPolicy,
    /// Enable deep payload validation - topic-level
    pub enable_payload_validation: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use danube_core::metadata::MemoryStore;

    #[test]
    fn schema_binding_keys_round_trip() {
        assert_eq!(
            schema_config_path("/default/orders"),
            "/schema_bindings/default/orders"
        );
        // A partition shares its base topic's key.
        assert_eq!(
            schema_config_path("/default/orders-part-2"),
            "/schema_bindings/default/orders"
        );
        assert_eq!(
            topic_from_schema_config_key("/schema_bindings/default/orders"),
            Some("/default/orders")
        );
        assert_eq!(topic_from_schema_config_key("/schema_bindings/"), None);
        assert_eq!(
            topic_from_schema_config_key("/topics/default/orders/schema_config"),
            None
        );
    }

    #[tokio::test]
    async fn topics_using_subject_scans_only_bindings() {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let resources = TopicResources::new(store);
        let config = |subject: &str| TopicSchemaConfig {
            subject: subject.to_string(),
            validation_policy: ValidationPolicy::Enforce,
            enable_payload_validation: false,
        };
        resources
            .store_schema_config("/default/a-part-0", &config("orders"))
            .await
            .unwrap();
        resources
            .store_schema_config("/default/b", &config("users"))
            .await
            .unwrap();
        assert_eq!(
            resources.topics_using_subject("orders").await.unwrap(),
            vec!["/default/a".to_string()]
        );
    }

    #[tokio::test]
    async fn get_subscription_cursor_handles_next_offset_and_numeric() {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let resources = TopicResources::new(store);

        resources
            .set_subscription_start("sub-earliest", "/ns/t1", 0)
            .await
            .unwrap();
        assert_eq!(
            resources
                .get_subscription_cursor("sub-earliest", "/ns/t1")
                .await
                .unwrap(),
            None
        );

        resources
            .set_subscription_start("sub-mid", "/ns/t1", 3)
            .await
            .unwrap();
        assert_eq!(
            resources
                .get_subscription_cursor("sub-mid", "/ns/t1")
                .await
                .unwrap(),
            Some(2)
        );

        resources
            .set_subscription_cursor("sub-acked", "/ns/t1", 5)
            .await
            .unwrap();
        assert_eq!(
            resources
                .get_subscription_cursor("sub-acked", "/ns/t1")
                .await
                .unwrap(),
            Some(5)
        );
    }

    #[test]
    fn parse_subscription_config_key_parses_only_policy_and_dispatch_config() {
        assert_eq!(
            parse_subscription_config_key(
                "/topics/default/orders/subscriptions/sub-a/failure_policy"
            ),
            Some((
                "/default/orders".to_string(),
                "sub-a",
                SubscriptionConfigKind::FailurePolicy
            ))
        );
        assert_eq!(
            parse_subscription_config_key(
                "/topics/default/orders-part-0/subscriptions/workers/dispatch_config"
            ),
            Some((
                "/default/orders-part-0".to_string(),
                "workers",
                SubscriptionConfigKind::DispatchConfig
            ))
        );
        assert_eq!(
            parse_subscription_config_key("/topics/default/orders/subscriptions/sub-a/cursor"),
            None
        );
        assert_eq!(
            parse_subscription_config_key("/topics/default/orders/producers/p1"),
            None
        );
        assert_eq!(
            parse_subscription_config_key("/topics/default/orders/subscriptions//failure_policy"),
            None
        );
        assert_eq!(
            parse_subscription_config_key(
                "/topics/default/orders/subscriptions/a/b/failure_policy"
            ),
            None
        );
        assert_eq!(
            parse_subscription_config_key("/topics//subscriptions/sub-a/failure_policy"),
            None
        );
    }
}
