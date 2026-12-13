//! Edge replicator orchestrator.
//!
//! Manages per-topic replication tasks. The broker calls `add_topic()` when
//! a new topic is created on the edge, and the orchestrator spawns a
//! `TopicReplicator` task that tails the local WAL and streams batches
//! to the cloud cluster.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use danube_persistent_storage::StorageFactory;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::replicator::batch::BatchLimits;
use crate::replicator::checkpoint::CheckpointStore;
use crate::replicator::cluster_client::EdgeCloudClient;
use crate::replicator::topic_replicator::TopicReplicator;

/// Configuration for the edge replicator (see `replicator::batch`).
pub struct EdgeReplicatorConfig {
    /// Most messages per batch.
    pub batch_size: usize,
    /// Longest wait of a batch's oldest message before it is sent.
    pub batch_timeout: Duration,
    /// Approximate maximum batch size in bytes.
    pub max_batch_bytes: usize,
}

impl Default for EdgeReplicatorConfig {
    fn default() -> Self {
        Self {
            batch_size: 1000,
            batch_timeout: Duration::from_millis(2000),
            max_batch_bytes: 1024 * 1024,
        }
    }
}

/// Edge replicator orchestrator.
///
/// Manages the lifecycle of per-topic `TopicReplicator` tasks. Each topic
/// gets its own background task that tails the WAL and streams to the cloud.
pub struct EdgeReplicator {
    cloud_client: Arc<EdgeCloudClient>,
    storage_factory: StorageFactory,
    config: EdgeReplicatorConfig,
    checkpoint: Arc<CheckpointStore>,
    tasks: Mutex<HashMap<String, JoinHandle<()>>>,
}

impl std::fmt::Debug for EdgeReplicator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeReplicator").finish_non_exhaustive()
    }
}

impl EdgeReplicator {
    /// Create a new edge replicator.
    ///
    /// Checkpoint state is persisted in Raft via the provided `CheckpointStore`.
    pub fn new(
        cloud_client: Arc<EdgeCloudClient>,
        storage_factory: StorageFactory,
        checkpoint: Arc<CheckpointStore>,
        config: EdgeReplicatorConfig,
    ) -> Self {
        Self {
            cloud_client,
            storage_factory,
            config,
            checkpoint,
            tasks: Mutex::new(HashMap::new()),
        }
    }

    /// Start replicating a topic to the cloud.
    ///
    /// Spawns a background `TopicReplicator` task that:
    /// 1. Obtains the WAL handle via `StorageFactory`
    /// 2. Tails from the last checkpointed offset
    /// 3. Batches and sends messages to the cloud with retry
    ///
    /// Idempotent: if the topic is already being replicated, this is a no-op.
    pub async fn add_topic(&self, topic_name: &str) {
        let mut tasks = self.tasks.lock().await;

        if tasks.contains_key(topic_name) {
            info!(
                topic = %topic_name,
                "topic already being replicated, skipping"
            );
            return;
        }

        // Get storage for this topic
        let storage = match self.storage_factory.for_topic(topic_name).await {
            Ok(ws) => ws,
            Err(e) => {
                warn!(
                    topic = %topic_name,
                    error = %e,
                    "failed to get storage for topic replication"
                );
                return;
            }
        };

        let topic = topic_name.to_string();
        let client = self.cloud_client.clone();
        let checkpoint = self.checkpoint.clone();
        let limits = BatchLimits {
            max_messages: self.config.batch_size,
            max_bytes: self.config.max_batch_bytes,
            max_wait: self.config.batch_timeout,
        };

        let handle = tokio::spawn(async move {
            TopicReplicator::run(topic, storage, client, checkpoint, limits).await;
        });

        tasks.insert(topic_name.to_string(), handle);
        info!(topic = %topic_name, "started topic replication");
    }

    /// Stop replicating a topic.
    ///
    /// Aborts the background task. The last checkpoint is preserved in Raft,
    /// so replication can resume later from where it left off.
    pub async fn remove_topic(&self, topic_name: &str) {
        let mut tasks = self.tasks.lock().await;
        if let Some(handle) = tasks.remove(topic_name) {
            handle.abort();
            info!(topic = %topic_name, "stopped topic replication");
        }
    }

    /// Get the list of topics currently being replicated.
    pub async fn active_topics(&self) -> Vec<String> {
        let tasks = self.tasks.lock().await;
        tasks.keys().cloned().collect()
    }

    /// Get a reference to the checkpoint store.
    pub fn checkpoint_store(&self) -> &Arc<CheckpointStore> {
        &self.checkpoint
    }

    /// Get a reference to the cloud client.
    pub fn cloud_client(&self) -> &Arc<EdgeCloudClient> {
        &self.cloud_client
    }
}
