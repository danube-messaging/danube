//! Drain on boot: a removed mapping never strands messages.
//!
//! When a mapping is removed (an edited `--edge-config` and a restart), MQTT
//! no longer writes to its topic, but the topic's WAL may still hold messages
//! that were not replicated yet. At boot the edge finds such topics on its
//! disk, keeps them registered with the cloud, and replicates them until the
//! checkpoint reaches the end they had at boot; then their replication stops.
//! Nothing is deleted: the WAL trims them like any replicated topic.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use danube_persistent_storage::StorageFactory;
use tokio::sync::watch;
use tracing::{info, warn};

use super::checkpoint::CheckpointStore;
use super::replicator::EdgeReplicator;

/// How often a draining topic's checkpoint is checked.
const DRAIN_CHECK_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};

/// A topic with no mapping and unreplicated messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backlog {
    pub topic: String,
    /// The WAL's next offset at boot: drained once replicated up to here.
    pub end: u64,
}

/// Topics of edge `edge_name` on the WAL disk that are not in `mapped` and
/// still hold messages past their replication checkpoint.
pub async fn unmapped_backlogs(
    wal_dir: &Path,
    edge_name: &str,
    mapped: &HashSet<String>,
    storage: &StorageFactory,
    checkpoint: &CheckpointStore,
) -> Vec<Backlog> {
    let mut backlogs = Vec::new();
    for topic in topics_on_disk(wal_dir, edge_name) {
        if mapped.contains(&topic) {
            continue;
        }
        let end = match next_offset(storage, &topic).await {
            Ok(end) => end,
            Err(e) => {
                warn!(topic = %topic, error = %e, "cannot open the WAL of an unmapped topic, not draining it");
                continue;
            }
        };
        let resume = CheckpointStore::resume_offset(checkpoint.load(&topic).await);
        if end > resume {
            backlogs.push(Backlog { topic, end });
        }
    }
    backlogs
}

async fn next_offset(storage: &StorageFactory, topic: &str) -> anyhow::Result<u64> {
    storage.for_topic(topic).await?;
    Ok(storage.commit_info(topic).await?.next_offset)
}

/// Topic names under `wal_dir/{edge_name}`: every directory that holds WAL
/// files (`wal.*`) is a topic, named by its path (`/plant-7/a/b`).
pub fn topics_on_disk(wal_dir: &Path, edge_name: &str) -> Vec<String> {
    let mut topics = Vec::new();
    let mut stack = vec![wal_dir.join(edge_name)];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        let mut holds_wal = false;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if entry.file_name().to_string_lossy().starts_with("wal") {
                holds_wal = true;
            }
        }
        if holds_wal {
            if let Ok(rel) = dir.strip_prefix(wal_dir) {
                topics.push(format!("/{}", rel.to_string_lossy().replace('\\', "/")));
            }
        }
    }
    topics.sort();
    topics
}

/// Replicates each backlog topic and stops its replication once its
/// checkpoint reaches the backlog's end.
pub fn spawn_drain(
    backlogs: Vec<Backlog>,
    replicator: Arc<EdgeReplicator>,
    mut shutdown: watch::Receiver<bool>,
) {
    if backlogs.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let checkpoint = replicator.checkpoint_store().clone();
        let mut pending = backlogs;
        for b in &pending {
            info!(topic = %b.topic, until_offset = b.end, "draining a topic whose mapping was removed");
            replicator.add_topic(&b.topic).await;
        }
        while !pending.is_empty() {
            tokio::select! {
                _ = tokio::time::sleep(DRAIN_CHECK_INTERVAL) => {}
                _ = shutdown.wait_for(|stop| *stop) => return,
            }
            let mut still = Vec::new();
            for b in pending {
                let resume = CheckpointStore::resume_offset(checkpoint.load(&b.topic).await);
                if resume >= b.end {
                    replicator.remove_topic(&b.topic).await;
                    info!(topic = %b.topic, "unmapped topic drained, its replication stops");
                } else {
                    still.push(b);
                }
            }
            pending = still;
        }
    });
}

#[cfg(test)]
#[path = "drain_test.rs"]
mod tests;
