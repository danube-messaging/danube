//! Edge registration with the cloud, and what the edge does without it.
//!
//! An edge must keep accepting MQTT while the WAN is down, including after a
//! reboot during the outage. So:
//!
//! - **Background retry**: if `RegisterEdge` fails at boot, the heartbeat loop
//!   retries it with backoff until it succeeds, and registers again whenever
//!   the cloud no longer knows the edge (heartbeat `NotFound`).
//! - **Local readiness cache**: each successful registration (and schema
//!   change from a heartbeat) is saved in the edge's own metadata store under
//!   `/edge/local_readiness/{topic}`. Booting without the cloud, topics are made
//!   ready from it. A topic without a schema needs nothing from the cloud, so
//!   it is ready offline even without a cache entry; a schema topic needs its
//!   cached schema (to validate and stamp messages).
//!
//! Ready offline means MQTT goes into the local WAL. Replication of a topic
//! starts only once a registration has succeeded (the cloud client gates it),
//! so nothing reaches the cloud before the cloud has confirmed the topic.
//! A cloud rejection is authoritative: the topic becomes not ready and its
//! cache entry is removed.

use std::collections::HashMap;
use std::sync::Arc;

use danube_core::metadata::{MetaOptions, MetadataStore};
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};

use crate::edge_service::{
    EdgeChangeType, HeartbeatChange, RegisterEdgeResult, ResolvedSchemaInfo,
};
use crate::readiness::{CachedSchema, TopicReadiness};

const CACHE_PREFIX: &str = "/edge/local_readiness";

/// One topic's last confirmed registration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct CacheEntry {
    /// The resolved schema, or `None` for a raw-bytes topic.
    schema: Option<CachedSchema>,
}

/// Registration results kept on the edge, in its local metadata store.
pub struct ReadinessCache {
    store: Arc<dyn MetadataStore>,
}

impl ReadinessCache {
    pub fn new(store: Arc<dyn MetadataStore>) -> Self {
        Self { store }
    }

    fn key(topic: &str) -> String {
        format!("{CACHE_PREFIX}{topic}")
    }

    async fn save(&self, topic: &str, schema: Option<CachedSchema>) {
        let entry = CacheEntry { schema };
        let value = match serde_json::to_value(&entry) {
            Ok(v) => v,
            Err(e) => {
                warn!(topic = %topic, error = %e, "cannot encode readiness cache entry");
                return;
            }
        };
        // Skip the write when nothing changed (every registration rewrites).
        if self.load(topic).await.as_ref() == Some(&entry) {
            return;
        }
        if let Err(e) = self
            .store
            .put(&Self::key(topic), value, MetaOptions::None)
            .await
        {
            warn!(topic = %topic, error = %e, "cannot save readiness cache entry");
        }
    }

    async fn load(&self, topic: &str) -> Option<CacheEntry> {
        match self.store.get(&Self::key(topic), MetaOptions::None).await {
            Ok(Some(value)) => serde_json::from_value(value).ok(),
            _ => None,
        }
    }

    async fn remove(&self, topic: &str) {
        if self.load(topic).await.is_some() {
            if let Err(e) = self.store.delete(&Self::key(topic)).await {
                warn!(topic = %topic, error = %e, "cannot remove readiness cache entry");
            }
        }
    }
}

/// How a topic is configured on this edge.
#[derive(Debug, Clone)]
pub struct TopicPolicy {
    pub schema_subject: Option<String>,
    /// Validate payloads against the schema (`validation_policy: enforce`).
    pub enforce: bool,
}

/// Applies registration results, heartbeat changes and offline hydration to
/// the readiness tracker and the local cache.
pub struct Registrar {
    readiness: TopicReadiness,
    cache: ReadinessCache,
    policies: HashMap<String, TopicPolicy>,
}

fn cached(s: &ResolvedSchemaInfo) -> CachedSchema {
    CachedSchema {
        subject: s.subject.clone(),
        schema_id: s.schema_id,
        schema_version: s.schema_version,
        schema_type: s.schema_type.clone(),
        fingerprint: s.fingerprint.clone(),
        schema_definition: s.schema_definition.clone(),
    }
}

impl Registrar {
    pub fn new(
        readiness: TopicReadiness,
        cache: ReadinessCache,
        policies: HashMap<String, TopicPolicy>,
    ) -> Self {
        Self {
            readiness,
            cache,
            policies,
        }
    }

    fn enforce(&self, topic: &str) -> bool {
        self.policies.get(topic).is_some_and(|p| p.enforce)
    }

    /// Apply a successful `RegisterEdge` response.
    pub async fn apply_registration(&self, result: &RegisterEdgeResult) {
        for topic in &result.topics {
            let name = &topic.topic_name;
            if !topic.error.is_empty() {
                error!(topic = %name, error = %topic.error, "cluster rejected topic registration, topic NOT READY");
                self.readiness.mark_cluster_unregistered(name).await;
                self.cache.remove(name).await;
                continue;
            }
            self.readiness.mark_cluster_registered(name).await;
            if topic.schema_resolved {
                let schema = topic.schema.as_ref().map(cached);
                self.readiness
                    .mark_schema_resolved(name, schema.clone(), self.enforce(name))
                    .await;
                self.cache.save(name, schema).await;
            } else {
                warn!(topic = %name, "schema not resolved on cluster, topic NOT READY");
                self.readiness.mark_schema_unresolved(name).await;
                self.cache.remove(name).await;
            }
            info!(
                topic = %name,
                created = topic.topic_created,
                schema_resolved = topic.schema_resolved,
                "topic registered on cluster"
            );
        }
    }

    /// The cloud is unreachable: make topics ready from the local cache, and
    /// raw-bytes topics without one. Returns the topics left not ready.
    pub async fn hydrate_offline(&self) -> Vec<String> {
        let mut not_ready = Vec::new();
        for (name, policy) in &self.policies {
            let schema = match self.cache.load(name).await {
                Some(entry) => entry.schema,
                None if policy.schema_subject.is_none() => None,
                None => {
                    warn!(topic = %name, subject = ?policy.schema_subject, "cloud unreachable and no cached schema: topic NOT READY until registration succeeds");
                    not_ready.push(name.clone());
                    continue;
                }
            };
            self.readiness.mark_cluster_registered(name).await;
            self.readiness
                .mark_schema_resolved(name, schema, policy.enforce)
                .await;
            info!(topic = %name, "cloud unreachable: topic ready from the local cache, replication waits for registration");
        }
        not_ready
    }

    /// Apply the changes reported by a heartbeat.
    pub async fn apply_heartbeat_changes(&self, changes: &[HeartbeatChange]) {
        for change in changes {
            let name = &change.topic_name;
            match change.change_type {
                EdgeChangeType::SchemaUpdated => {
                    if let Some(schema) = change.schema.as_ref().map(cached) {
                        // Also resolves a topic whose schema was missing at
                        // registration or removed since: it becomes ready.
                        self.readiness
                            .mark_schema_resolved(name, Some(schema.clone()), self.enforce(name))
                            .await;
                        self.cache.save(name, Some(schema)).await;
                    }
                }
                EdgeChangeType::SchemaRemoved => {
                    warn!(topic = %name, "schema removed on cluster, topic NOT READY");
                    self.readiness.mark_schema_unresolved(name).await;
                    self.cache.remove(name).await;
                }
                EdgeChangeType::TopicRemoved => {
                    warn!(topic = %name, "topic removed from cluster, topic NOT READY");
                    self.readiness.mark_schema_unresolved(name).await;
                    self.cache.remove(name).await;
                }
            }
            debug!(topic = %name, change = ?change.change_type, "heartbeat change applied");
        }
    }
}

#[cfg(test)]
#[path = "registration_test.rs"]
mod tests;
