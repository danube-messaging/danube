//! One topic move.
//!
//! A move is a metadata change: a `rebalance` marker plus the removal of the source
//! assignment. The source broker seals the topic and marks it `ready`, then the leader
//! assigns the target and removes the marker. If the leader changes, the reconciler
//! finishes the move.

use anyhow::Result;
use danube_core::metadata::{MetaOptions, MetadataStore};
use tracing::info;

use super::planner::PlannedMove;
use super::LoadManager;
use crate::resources::cluster::{new_marker_id, BrokerState};
use crate::resources::{BASE_BROKER_PATH, BASE_REGISTER_PATH, BASE_UNASSIGNED_PATH};
use crate::utils::join_path;

#[derive(Debug, PartialEq)]
pub(super) enum StartedMove {
    Started,
    /// The cluster changed since the plan was made. Nothing was done.
    Outdated(&'static str),
}

impl LoadManager {
    /// Start a move, if it still makes sense.
    pub(super) async fn start_move(&self, mv: &PlannedMove) -> Result<StartedMove> {
        let assignment = join_path(&[BASE_BROKER_PATH, &mv.from.to_string(), &mv.topic]);
        let assigned = self.meta_store.get(&assignment, MetaOptions::None).await?;
        if assigned.is_none() {
            return Ok(StartedMove::Outdated("the topic left its broker"));
        }
        if !self.accepts_topics(mv.to).await? {
            return Ok(StartedMove::Outdated("the target no longer accepts topics"));
        }

        // `ready: false` until the source has sealed the topic: the leader only assigns
        // the target after that.
        let marker = serde_json::json!({
            "reason": "rebalance",
            "from_broker": mv.from,
            "to_broker": mv.to,
            "ready": false,
            "id": new_marker_id(),
        });
        let queued = self
            .meta_store
            .compare_and_swap(&marker_path(&mv.topic), None, marker)
            .await?;
        if !queued {
            return Ok(StartedMove::Outdated("the topic is already moving"));
        }
        self.meta_store.delete(&assignment).await?;
        info!(topic = %mv.topic, from = mv.from, to = mv.to, cost = mv.cost, "moving topic");
        Ok(StartedMove::Started)
    }

    /// True when a broker has taken the topic over.
    pub(super) async fn has_finished_moving(&self, topic: &str) -> Result<bool> {
        let marker = self
            .meta_store
            .get(&marker_path(topic), MetaOptions::None)
            .await?;
        Ok(marker.is_none())
    }

    async fn accepts_topics(&self, broker_id: u64) -> Result<bool> {
        let id = broker_id.to_string();
        let registration = join_path(&[BASE_REGISTER_PATH, &id]);
        let state = join_path(&[BASE_BROKER_PATH, &id, "state"]);
        let registered = self
            .meta_store
            .get(&registration, MetaOptions::None)
            .await?
            .is_some();
        let state = self.meta_store.get(&state, MetaOptions::None).await?;
        Ok(registered && state.map_or(true, |s| BrokerState::parse(&s).accepts_topics()))
    }
}

fn marker_path(topic: &str) -> String {
    join_path(&[BASE_UNASSIGNED_PATH, topic])
}
