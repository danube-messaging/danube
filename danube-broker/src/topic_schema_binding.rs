//! Topic schema binding: which subject a topic uses and how it is validated.
//!
//! The binding lives in Raft at `/schema_bindings/{namespace}/{topic}` (the base topic
//! for a partitioned topic), so any broker can read and change it. The broker that owns
//! a topic applies changes through a watch on that prefix, without a restart. The prefix
//! holds only bindings, so the watch never sees cursor or producer traffic.

use std::time::Duration;

use danube_core::metadata::{MetadataStore, WatchEvent, WatchStream};

use crate::metadata_storage::MetadataStorage;
use danube_schema::ValidationPolicy;
use futures::StreamExt;
use tonic::Status;
use tracing::{info, warn};

use crate::resources::{
    partition_base, schema_config_topic, topic_from_schema_config_key, TopicSchemaConfig,
    SCHEMA_BINDINGS_PREFIX,
};
use crate::topic_control::TopicManager;

impl TopicManager {
    /// Bind `topic` to `subject` with a validation policy. Works from any broker and
    /// on the base name of a partitioned topic (one key covers every partition).
    pub(crate) async fn configure_topic_schema(
        &self,
        topic_name: &str,
        subject: String,
        validation_policy: ValidationPolicy,
        enable_payload_validation: bool,
    ) -> Result<String, Status> {
        self.require_configurable_topic(topic_name).await?;
        let config = TopicSchemaConfig {
            subject,
            validation_policy,
            enable_payload_validation,
        };
        self.store_and_apply(topic_name, &config).await?;
        Ok(format!(
            "topic '{}' bound to schema subject '{}', validation policy '{}', payload validation {}",
            topic_name,
            config.subject,
            config.validation_policy,
            on_off(config.enable_payload_validation)
        ))
    }

    /// Change the validation policy of a topic that already has a subject.
    pub(crate) async fn update_topic_validation_policy(
        &self,
        topic_name: &str,
        validation_policy: ValidationPolicy,
        enable_payload_validation: bool,
    ) -> Result<String, Status> {
        self.require_configurable_topic(topic_name).await?;
        let current = self.read_schema_config(topic_name).await?.ok_or_else(|| {
            Status::failed_precondition(format!(
                "topic '{}' has no schema subject; bind one first with `danube topic schema configure`",
                topic_name
            ))
        })?;
        let config = TopicSchemaConfig {
            validation_policy,
            enable_payload_validation,
            ..current
        };
        self.store_and_apply(topic_name, &config).await?;
        Ok(format!(
            "topic '{}': validation policy '{}', payload validation {}",
            topic_name,
            validation_policy,
            on_off(enable_payload_validation)
        ))
    }

    /// The topic's schema config from Raft (any broker, partitions resolve to the base).
    pub(crate) async fn get_topic_schema_config(
        &self,
        topic_name: &str,
    ) -> Result<Option<TopicSchemaConfig>, Status> {
        if !self.topic_exists_in_cluster(topic_name).await {
            return Err(Status::not_found(format!(
                "topic '{}' not found",
                topic_name
            )));
        }
        self.read_schema_config(topic_name).await
    }

    /// Re-read the config of `topic_name` from Raft and apply it to every locally
    /// owned topic that shares its key (the topic itself, or all its partitions).
    pub(crate) async fn apply_schema_config_locally(&self, topic_name: &str) {
        let key_topic = schema_config_topic(topic_name).to_string();
        let config = match self.resources.topic.get_schema_config(&key_topic).await {
            Ok(c) => c,
            Err(e) => {
                warn!(topic = %key_topic, error = %e, "failed to read topic schema config");
                return;
            }
        };
        for local in self.topic_registry.get_all_topics() {
            if schema_config_topic(&local) == key_topic {
                if let Some(topic) = self.topic_registry.get_topic(&local) {
                    topic.apply_schema_config(config.as_ref());
                }
            }
        }
    }

    async fn store_and_apply(
        &self,
        topic_name: &str,
        config: &TopicSchemaConfig,
    ) -> Result<(), Status> {
        self.resources
            .topic
            .store_schema_config(topic_name, config)
            .await
            .map_err(|e| Status::internal(format!("failed to store topic schema config: {}", e)))?;
        info!(
            topic = %topic_name,
            subject = %config.subject,
            policy = %config.validation_policy,
            payload_validation = config.enable_payload_validation,
            "topic schema config stored"
        );
        // The watch applies it on the owner too; applying here makes a local owner
        // see it before this call returns.
        self.apply_schema_config_locally(topic_name).await;
        Ok(())
    }

    async fn read_schema_config(
        &self,
        topic_name: &str,
    ) -> Result<Option<TopicSchemaConfig>, Status> {
        self.resources
            .topic
            .get_schema_config(topic_name)
            .await
            .map_err(|e| Status::internal(format!("failed to read topic schema config: {}", e)))
    }

    /// A topic can be configured by its own name, or by the base name of a
    /// partitioned topic. A single partition cannot: its key is the base topic's.
    async fn require_configurable_topic(&self, topic_name: &str) -> Result<(), Status> {
        if let Some(base) = partition_base(topic_name) {
            return Err(Status::invalid_argument(format!(
                "'{}' is a partition; configure the schema of the base topic '{}'",
                topic_name, base
            )));
        }
        if !self.topic_exists_in_cluster(topic_name).await {
            return Err(Status::not_found(format!(
                "topic '{}' not found",
                topic_name
            )));
        }
        Ok(())
    }

    async fn topic_exists_in_cluster(&self, topic_name: &str) -> bool {
        let Some(ns) = topic_name.split('/').nth(1) else {
            return false;
        };
        let namespace = &self.resources.namespace;
        namespace.check_if_topic_exist(ns, topic_name).await
            || !namespace
                .get_topic_partitions(ns, schema_config_topic(topic_name))
                .await
                .is_empty()
    }
}

fn on_off(enabled: bool) -> &'static str {
    if enabled {
        "enabled"
    } else {
        "disabled"
    }
}

/// Apply `/schema_bindings/` changes to locally owned topics.
///
/// The watch is opened before this returns: call it before the broker loads its
/// topics, so a change written while they load is not missed. The watch covers all
/// of `/topics`, so most events (subscription cursors, producers) are skipped by
/// key. If the stream lags or has to be reopened, every local topic is re-read.
pub(crate) async fn start_topic_schema_watcher(meta_store: MetadataStorage, manager: TopicManager) {
    let first = meta_store.watch(SCHEMA_BINDINGS_PREFIX).await;
    tokio::spawn(async move {
        let mut watch = first;
        loop {
            match watch {
                Ok(stream) => {
                    run_watch(stream, &manager).await;
                    warn!("topic schema config watch ended; reopening");
                }
                Err(e) => warn!(error = %e, "failed to watch topic schema configs; retrying"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            watch = meta_store.watch(SCHEMA_BINDINGS_PREFIX).await;
            if watch.is_ok() {
                resync_local_topics(&manager).await;
            }
        }
    });
}

async fn resync_local_topics(manager: &TopicManager) {
    for topic in manager.topic_registry.get_all_topics() {
        manager.apply_schema_config_locally(&topic).await;
    }
}

async fn run_watch(mut watch: WatchStream, manager: &TopicManager) {
    while let Some(event) = watch.next().await {
        match event {
            Ok(WatchEvent::Put { key, .. }) | Ok(WatchEvent::Delete { key, .. }) => {
                let key = String::from_utf8_lossy(&key);
                if let Some(topic) = topic_from_schema_config_key(&key) {
                    manager.apply_schema_config_locally(topic).await;
                }
            }
            Err(e) => {
                warn!(error = %e, "topic schema config watch error; re-reading local topics");
                resync_local_topics(manager).await;
            }
        }
    }
}
