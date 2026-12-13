//! How far a node may trim a topic's WAL when no durable segment covers it.
//!
//! In a cluster, a rotated WAL file may be removed once a durable segment
//! (shared filesystem or object store) holds its messages. An edge node has
//! no durable segments: its messages are safe once the replicator has sent
//! them to the cloud. The edge installs a [`RetentionFloor`] that reports its
//! replication checkpoint, and the deleter uses it instead.

use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

/// The last offset of a topic that is kept somewhere else.
#[async_trait]
pub trait RetentionFloor: Send + Sync + Debug {
    /// The highest offset of `topic_path` (normalized, no leading `/`) that
    /// is safe elsewhere, so files ending at or below it may be removed.
    /// `None`: nothing is safe yet, keep everything.
    async fn removable_up_to(&self, topic_path: &str) -> Option<u64>;
}

/// The floor shared by a storage factory and its deleters. Read at every
/// retention cycle, so a floor installed after a topic opened still applies.
pub(crate) type RetentionFloorSlot = Arc<RwLock<Option<Arc<dyn RetentionFloor>>>>;
