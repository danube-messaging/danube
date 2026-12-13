//! Replication checkpoint persistence via Raft metadata store.
//!
//! Tracks the last successfully replicated WAL offset per topic so the edge
//! can resume from the correct position after restart.
//!
//! Checkpoints are stored in Raft under `/edge/checkpoints/{topic_name}`.

use anyhow::Result;
use std::sync::Arc;
use tracing::debug;

use danube_core::metadata::{MetaOptions, MetadataStore};

/// Base path for edge replication checkpoints in the metadata store.
const CHECKPOINT_PREFIX: &str = "/edge/checkpoints";

/// Checkpoint store backed by the Raft metadata store.
///
/// Thread-safe via the underlying `MetadataStore` implementation.
pub struct CheckpointStore {
    store: Arc<dyn MetadataStore>,
}

impl CheckpointStore {
    /// Create a new checkpoint store using the given metadata store.
    pub fn new(store: Arc<dyn MetadataStore>) -> Self {
        Self { store }
    }

    /// Get the last replicated offset for a topic.
    pub async fn load(&self, topic_name: &str) -> Option<u64> {
        let key = Self::key_for(topic_name);
        match self.store.get(&key, MetaOptions::None).await {
            Ok(Some(value)) => value.as_u64(),
            _ => None,
        }
    }

    /// Save a checkpoint for a topic: `offset` is the last replicated offset.
    pub async fn save(&self, topic_name: &str, offset: u64) -> Result<()> {
        let key = Self::key_for(topic_name);
        let value = serde_json::Value::from(offset);
        self.store
            .put(&key, value, MetaOptions::None)
            .await
            .map_err(|e| anyhow::anyhow!("checkpoint save failed: {}", e))?;

        debug!(topic = %topic_name, offset, "saved replication checkpoint");
        // With `edge_wal_head_offset`: unreplicated messages = head - this.
        metrics::gauge!("edge_replicated_offset", "topic" => topic_name.to_string())
            .set(offset as f64);
        Ok(())
    }

    /// First WAL offset to replicate: the one after the checkpoint, or `0`
    /// when nothing was replicated yet. `Some(0)` means offset 0 is already
    /// in the cloud, so it is not sent again.
    pub fn resume_offset(last_replicated: Option<u64>) -> u64 {
        last_replicated.map_or(0, |o| o + 1)
    }

    /// Build the metadata store key for a topic checkpoint.
    ///
    /// E.g., topic `/edge1/sensors` → key `/edge/checkpoints/edge1/sensors`
    fn key_for(topic_name: &str) -> String {
        format!("{}{}", CHECKPOINT_PREFIX, topic_name)
    }
}

/// WAL retention on the edge: a WAL file may be removed once all of its
/// messages are replicated (at or below the checkpoint). Unreplicated
/// messages are never removed.
#[async_trait::async_trait]
impl danube_persistent_storage::RetentionFloor for CheckpointStore {
    async fn removable_up_to(&self, topic_path: &str) -> Option<u64> {
        // Storage paths have no leading '/'; checkpoints use topic names.
        self.load(&format!("/{}", topic_path.trim_start_matches('/')))
            .await
    }
}

impl std::fmt::Debug for CheckpointStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CheckpointStore")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use danube_core::metadata::MemoryStore;

    #[tokio::test]
    async fn the_retention_floor_is_the_checkpoint_of_the_storage_path() {
        use danube_persistent_storage::RetentionFloor;
        let store = CheckpointStore::new(Arc::new(MemoryStore::new().await.unwrap()));
        assert_eq!(store.removable_up_to("edge1/ingest").await, None);
        store.save("/edge1/ingest", 41).await.unwrap();
        assert_eq!(store.removable_up_to("edge1/ingest").await, Some(41));
        assert_eq!(store.removable_up_to("/edge1/ingest").await, Some(41));
        assert_eq!(store.removable_up_to("edge1/other").await, None);
    }

    #[tokio::test]
    async fn offset_zero_is_a_real_checkpoint() {
        let store = CheckpointStore::new(Arc::new(MemoryStore::new().await.unwrap()));
        let topic = "/edge1/raw";

        // Nothing replicated: start at the first offset.
        assert_eq!(store.load(topic).await, None);
        assert_eq!(CheckpointStore::resume_offset(store.load(topic).await), 0);

        // Only offset 0 replicated: resume at 1, not resend 0.
        store.save(topic, 0).await.unwrap();
        assert_eq!(store.load(topic).await, Some(0));
        assert_eq!(CheckpointStore::resume_offset(store.load(topic).await), 1);

        store.save(topic, 41).await.unwrap();
        assert_eq!(CheckpointStore::resume_offset(store.load(topic).await), 42);
    }
}
