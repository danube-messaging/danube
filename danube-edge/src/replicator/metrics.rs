//! Replicator metrics: is the cloud reachable, and how many batches go out.
//!
//! The `topic` label is a Danube topic of this edge (a fixed set from its
//! mappings). With `edge_wal_head_offset - edge_replicated_offset` (the
//! backlog) they show whether replication keeps up.

use metrics::{counter, gauge};

/// A batch was acknowledged by the cloud: the topic replicates.
pub(crate) fn batch_sent(topic: &str, messages: usize) {
    counter!("edge_replicator_batches_sent_total", "topic" => topic.to_string()).increment(1);
    counter!("edge_replicator_messages_sent_total", "topic" => topic.to_string())
        .increment(messages as u64);
    gauge!("edge_replicator_connected", "topic" => topic.to_string()).set(1.0);
}

/// One attempt to send a batch failed (it is retried, then resent from the
/// checkpoint). The topic counts as disconnected until a batch goes through.
pub(crate) fn batch_failed(topic: &str) {
    counter!("edge_replicator_batch_errors_total", "topic" => topic.to_string()).increment(1);
    gauge!("edge_replicator_connected", "topic" => topic.to_string()).set(0.0);
}
