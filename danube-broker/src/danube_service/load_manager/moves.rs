//! One topic move from start to finish, and the memory of recent moves.
//!
//! A move is a metadata change: a `rebalance` marker plus the removal of the source
//! assignment. The source broker seals the topic and marks it `ready`, then the leader
//! assigns the target. If the leader changes, the reconciler finishes the move.

use std::collections::VecDeque;
use std::time::{Duration, SystemTime};

use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataStore};
use metrics::counter;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, Instant};
use tracing::{info, warn};

use super::LoadManager;
use crate::broker_metrics::{REBALANCING_FAILURES_TOTAL, REBALANCING_MOVES_TOTAL};
use crate::metadata_storage::MetadataStorage;
use crate::resources::cluster::new_marker_id;
use crate::resources::{BASE_BROKER_PATH, BASE_UNASSIGNED_PATH};
use crate::utils::join_path;

const HANDOVER_CHECK_INTERVAL: Duration = Duration::from_millis(200);

/// Represents a single topic rebalancing move
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RebalancingMove {
    pub(crate) topic_name: String,
    pub(crate) from_broker: u64,
    pub(crate) to_broker: u64,
    pub(crate) reason: RebalancingReason,
    /// Estimated load score of the topic
    pub(crate) estimated_load: f64,
    /// When the move was planned (Unix seconds)
    pub(crate) timestamp: u64,
}

impl RebalancingMove {
    pub(crate) fn new(
        topic_name: String,
        from_broker: u64,
        to_broker: u64,
        reason: RebalancingReason,
        estimated_load: f64,
    ) -> Self {
        Self {
            topic_name,
            from_broker,
            to_broker,
            reason,
            estimated_load,
            timestamp: now_secs(),
        }
    }
}

/// Reason for rebalancing a topic
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) enum RebalancingReason {
    /// Cluster-wide load imbalance detected
    LoadImbalance,
}

/// The last moves, for the hourly limit and the cooldown per topic.
pub(super) struct RebalancingHistory {
    moves: VecDeque<RebalancingMove>,
    max_size: usize,
}

impl RebalancingHistory {
    pub(super) fn new(max_size: usize) -> Self {
        Self {
            moves: VecDeque::new(),
            max_size,
        }
    }

    pub(super) fn record_move(&mut self, mv: RebalancingMove) {
        if self.moves.len() >= self.max_size {
            self.moves.pop_front();
        }
        self.moves.push_back(mv);
    }

    pub(super) fn count_moves_in_last_hour(&self) -> usize {
        let one_hour_ago = now_secs().saturating_sub(3600);
        self.moves
            .iter()
            .filter(|m| m.timestamp >= one_hour_ago)
            .count()
    }

    /// True when the topic moved less than `cooldown_seconds` ago.
    pub(super) fn was_topic_recently_moved(&self, topic_name: &str, cooldown_seconds: u64) -> bool {
        let threshold = now_secs().saturating_sub(cooldown_seconds);
        self.moves
            .iter()
            .any(|m| m.topic_name == topic_name && m.timestamp >= threshold)
    }
}

impl LoadManager {
    /// Start a move, count it and record it in `/cluster/rebalancing_history`.
    pub(super) async fn start_move(&self, mv: &RebalancingMove) -> Result<()> {
        info!(
            topic = %mv.topic_name,
            from = %mv.from_broker,
            to = %mv.to_broker,
            estimated_load = %mv.estimated_load,
            "moving topic"
        );
        if let Err(e) = post_move(&self.meta_store, mv).await {
            counter!(REBALANCING_FAILURES_TOTAL.name).increment(1);
            return Err(e);
        }
        counter!(REBALANCING_MOVES_TOTAL.name, "reason" => format!("{:?}", mv.reason)).increment(1);
        log_move(&self.meta_store, mv).await;
        Ok(())
    }

    /// Wait until the topic has an owner again. `false` when `time_limit` passes first.
    pub(super) async fn wait_for_handover(&self, topic_name: &str, time_limit: Duration) -> bool {
        let deadline = Instant::now() + time_limit;
        while self.topic_owner(topic_name).await.is_none() {
            if Instant::now() >= deadline {
                return false;
            }
            sleep(HANDOVER_CHECK_INTERVAL).await;
        }
        true
    }
}

/// Post the `rebalance` marker, then remove the source assignment, which makes the source
/// broker unload the topic. `ready: false` until that broker has sealed it: the leader
/// only assigns the target after that.
async fn post_move(meta_store: &MetadataStorage, mv: &RebalancingMove) -> Result<()> {
    let marker = serde_json::json!({
        "reason": "rebalance",
        "from_broker": mv.from_broker,
        "to_broker": mv.to_broker,
        "ready": false,
        "id": new_marker_id(),
        "timestamp": mv.timestamp,
    });
    let marker_path = join_path(&[BASE_UNASSIGNED_PATH, &mv.topic_name]);
    if !meta_store
        .compare_and_swap(&marker_path, None, marker)
        .await?
    {
        return Err(anyhow!(
            "topic {} is already being moved or assigned",
            mv.topic_name
        ));
    }
    let assignment = join_path(&[
        BASE_BROKER_PATH,
        &mv.from_broker.to_string(),
        &mv.topic_name,
    ]);
    meta_store.delete(&assignment).await?;
    Ok(())
}

async fn log_move(meta_store: &MetadataStorage, mv: &RebalancingMove) {
    let key = format!("/cluster/rebalancing_history/{}", mv.timestamp);
    let event = serde_json::json!({
        "topic": mv.topic_name,
        "from_broker": mv.from_broker,
        "to_broker": mv.to_broker,
        "reason": format!("{:?}", mv.reason),
        "estimated_load": mv.estimated_load,
        "timestamp": mv.timestamp,
    });
    if let Err(e) = meta_store.put(&key, event, MetaOptions::None).await {
        warn!(error = %e, topic = %mv.topic_name, "failed to record the move (non-critical)");
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
#[path = "moves_test.rs"]
mod tests;
