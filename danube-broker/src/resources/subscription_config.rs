//! Per-subscription settings an operator can change while the subscription runs.
//!
//! One key per setting, under its own prefix:
//!
//! - `/subscription_configs/{ns}/{topic}/{sub}/failure_policy`
//! - `/subscription_configs/{ns}/{topic}/{sub}/dispatch_config`
//!
//! The prefix holds nothing else, so the owning broker can watch it without seeing
//! the cursor and producer traffic under `/topics/` (as with `/schema_bindings/`,
//! ADR 0011). Clusters created before this layout kept both settings under
//! `/topics/{ns}/{topic}/subscriptions/{sub}/`: those keys are still read when the new
//! key is missing, and the next write moves the setting to the new prefix.

use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataStore};
use serde_json::Value;

use super::topic::TopicResources;
use crate::resources::BASE_TOPICS_PATH;
use crate::subscription::{SubscriptionFailurePolicy, SubscriptionPoisonPolicy};
use crate::utils::join_path;

/// Root of the per-subscription settings.
pub(crate) const SUBSCRIPTION_CONFIGS_PREFIX: &str = "/subscription_configs/";

/// Which setting a `/subscription_configs/` key holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubscriptionConfigKind {
    FailurePolicy,
    DispatchConfig,
}

impl SubscriptionConfigKind {
    const ALL: [SubscriptionConfigKind; 2] = [Self::FailurePolicy, Self::DispatchConfig];

    fn key_name(self) -> &'static str {
        match self {
            Self::FailurePolicy => "failure_policy",
            Self::DispatchConfig => "dispatch_config",
        }
    }

    fn from_key_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.key_name() == name)
    }
}

/// `/subscription_configs/{ns}/{topic}/{sub}/{kind}`.
fn config_path(topic_name: &str, subscription_name: &str, kind: SubscriptionConfigKind) -> String {
    format!(
        "{}{}/{}/{}",
        SUBSCRIPTION_CONFIGS_PREFIX,
        topic_name.trim_start_matches('/'),
        subscription_name,
        kind.key_name()
    )
}

/// The key used before `/subscription_configs/`, read as a fallback.
fn legacy_config_path(
    topic_name: &str,
    subscription_name: &str,
    kind: SubscriptionConfigKind,
) -> String {
    join_path(&[
        BASE_TOPICS_PATH,
        topic_name,
        "subscriptions",
        subscription_name,
        kind.key_name(),
    ])
}

/// `/subscription_configs/{ns}/{topic}/`: every setting of every subscription of a
/// topic. The trailing `/` keeps `orders` from matching `orders-dlq`.
fn topic_configs_prefix(topic_name: &str) -> String {
    format!(
        "{}{}/",
        SUBSCRIPTION_CONFIGS_PREFIX,
        topic_name.trim_start_matches('/')
    )
}

/// Parse `/subscription_configs/{ns}/{topic}/{sub}/{kind}` into
/// `(topic_with_leading_slash, subscription_name, kind)`.
pub(crate) fn parse_subscription_config_key(
    key: &str,
) -> Option<(String, &str, SubscriptionConfigKind)> {
    let rest = key.strip_prefix(SUBSCRIPTION_CONFIGS_PREFIX)?;
    let mut parts = rest.split('/');
    let (namespace, topic, sub, kind) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || [namespace, topic, sub].iter().any(|p| p.is_empty()) {
        return None;
    }
    let kind = SubscriptionConfigKind::from_key_name(kind)?;
    Some((format!("/{namespace}/{topic}"), sub, kind))
}

impl TopicResources {
    /// The stored value of a setting: the `/subscription_configs/` key, else the
    /// legacy key under `/topics/`.
    async fn get_subscription_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
        kind: SubscriptionConfigKind,
    ) -> Result<Option<Value>> {
        let current = config_path(topic_name, subscription_name, kind);
        if let Some(value) = self.store.get(&current, MetaOptions::None).await? {
            return Ok(Some(value));
        }
        let legacy = legacy_config_path(topic_name, subscription_name, kind);
        Ok(self.store.get(&legacy, MetaOptions::None).await?)
    }

    /// Write a setting to `/subscription_configs/` and drop its legacy key, if any.
    async fn put_subscription_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
        kind: SubscriptionConfigKind,
        value: Value,
    ) -> Result<()> {
        let path = config_path(topic_name, subscription_name, kind);
        self.store.put(&path, value, MetaOptions::None).await?;
        self.delete_legacy_config(subscription_name, topic_name, kind)
            .await;
        Ok(())
    }

    async fn delete_legacy_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
        kind: SubscriptionConfigKind,
    ) {
        let legacy = legacy_config_path(topic_name, subscription_name, kind);
        if let Ok(Some(_)) = self.store.get(&legacy, MetaOptions::None).await {
            let _ = self.store.delete(&legacy).await;
        }
    }

    pub(crate) async fn set_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
        failure_policy: &SubscriptionFailurePolicy,
    ) -> Result<()> {
        failure_policy.validate()?;
        let data = serde_json::to_value(failure_policy)?;
        self.put_subscription_config(
            subscription_name,
            topic_name,
            SubscriptionConfigKind::FailurePolicy,
            data,
        )
        .await
    }

    pub(crate) async fn get_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<SubscriptionFailurePolicy>> {
        let value = self
            .get_subscription_config(
                subscription_name,
                topic_name,
                SubscriptionConfigKind::FailurePolicy,
            )
            .await?;
        value
            .map(|value| {
                serde_json::from_value(value).map_err(|e| {
                    anyhow!("Failed to deserialize subscription failure policy: {}", e)
                })
            })
            .transpose()
    }

    /// The subscription's failure policy. A subscription without one gets the
    /// defaults (with the topic intent's retries, backoff and DLQ), stored with a
    /// create-if-absent write: when an operator's policy lands first, that one wins
    /// and is returned.
    pub(crate) async fn ensure_subscription_failure_policy(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<SubscriptionFailurePolicy> {
        if let Some(policy) = self
            .get_subscription_failure_policy(subscription_name, topic_name)
            .await?
        {
            policy.validate()?;
            return Ok(policy);
        }

        let policy = self.default_failure_policy(topic_name).await;
        policy.validate()?;
        let path = config_path(
            topic_name,
            subscription_name,
            SubscriptionConfigKind::FailurePolicy,
        );
        let created = self
            .store
            .compare_and_swap(&path, None, serde_json::to_value(&policy)?)
            .await?;
        if created {
            return Ok(policy);
        }
        self.get_subscription_failure_policy(subscription_name, topic_name)
            .await?
            .ok_or_else(|| anyhow!("failure policy of {topic_name}/{subscription_name} vanished"))
    }

    /// Defaults for a new subscription, with the topic intent's settings applied.
    async fn default_failure_policy(&self, topic_name: &str) -> SubscriptionFailurePolicy {
        let mut policy = SubscriptionFailurePolicy::new(topic_name);
        if let Some(intent) = self.get_topic_intent(topic_name).await {
            policy.max_redelivery_count = intent.max_retries;
            policy.base_redelivery_delay_ms = intent.backoff_ms;
            if let Some(suffix) = intent.dlq_suffix.filter(|s| !s.trim().is_empty()) {
                policy.poison_policy = SubscriptionPoisonPolicy::DeadLetter;
                policy.dead_letter_topic = Some(format!("{}{}", topic_name, suffix));
            }
        }
        policy
    }

    /// Store per-subscription dispatch config override (max_unacked_messages).
    pub(crate) async fn set_subscription_dispatch_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
        max_unacked_messages: usize,
    ) -> Result<()> {
        let data = serde_json::json!({ "max_unacked_messages": max_unacked_messages });
        self.put_subscription_config(
            subscription_name,
            topic_name,
            SubscriptionConfigKind::DispatchConfig,
            data,
        )
        .await
    }

    /// Get per-subscription dispatch config override.
    pub(crate) async fn get_subscription_dispatch_config(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) -> Result<Option<usize>> {
        let value = self
            .get_subscription_config(
                subscription_name,
                topic_name,
                SubscriptionConfigKind::DispatchConfig,
            )
            .await?;
        Ok(value
            .and_then(|v| v.get("max_unacked_messages").and_then(|m| m.as_u64()))
            .map(|v| v as usize))
    }

    /// Delete every setting of one subscription, new and legacy keys.
    pub(crate) async fn delete_subscription_configs(
        &self,
        subscription_name: &str,
        topic_name: &str,
    ) {
        for kind in SubscriptionConfigKind::ALL {
            let _ = self
                .store
                .delete(&config_path(topic_name, subscription_name, kind))
                .await;
            self.delete_legacy_config(subscription_name, topic_name, kind)
                .await;
        }
    }

    /// Delete the settings of every subscription of a topic. Legacy keys live under
    /// `/topics/{topic}/subscriptions/` and go with that prefix.
    pub(crate) async fn delete_topic_subscription_configs(&self, topic_name: &str) {
        let prefix = topic_configs_prefix(topic_name);
        let listed = self
            .store
            .get_childrens(prefix.trim_end_matches('/'))
            .await
            .unwrap_or_default();
        for key in listed.into_iter().filter(|key| key.starts_with(&prefix)) {
            let _ = self.store.delete(&key).await;
        }
    }
}

#[cfg(test)]
#[path = "subscription_config_test.rs"]
mod tests;
