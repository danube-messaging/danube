//! Placement: give the topic of an `/cluster/unassigned` marker to a broker, and put the
//! topics of a dead broker back in that queue.

use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataStore};
use metrics::counter;
use serde_json::Value;
use tracing::{error, info, warn};

use super::view::ClusterView;
use super::LoadManager;
use crate::broker_metrics::BROKER_ASSIGNMENTS_TOTAL;
use crate::resources::cluster::{
    broker_and_topic_of_assignment, marker_from_broker, marker_reason, match_broker_for_topic_path,
    new_marker_id,
};
use crate::resources::{BASE_BROKER_PATH, BASE_REGISTER_PATH, BASE_UNASSIGNED_PATH};
use crate::utils::join_path;

/// Result of [`LoadManager::try_assign_marker`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AssignOutcome {
    /// No marker at that key (already handled).
    NoMarker,
    /// The topic already has an owner; the leader scan decides about the marker.
    HasOwner,
    /// An unload or rebalance is still sealing on its source broker.
    Waiting,
    /// No registered and active broker to assign to.
    NoBroker,
    /// Another claim or a newer marker won.
    ClaimLost,
    /// Assigned to this broker.
    Assigned(u64),
}

/// Where the topic of a marker should go.
#[derive(Debug, PartialEq)]
enum Target {
    Broker(u64),
    /// The source broker has not finished sealing the topic.
    NotYet,
    Nowhere,
}

impl LoadManager {
    /// Assign the topic of one `/cluster/unassigned/{topic}` marker, if it has no owner
    /// and the marker allows it.
    ///
    /// Claim, then assign: the marker is first swapped (compare-and-swap) to
    /// `{"reason": "assigning", "to_broker": ...}`, ownership is checked again, and only
    /// then is `/cluster/brokers/{id}/{topic}` written and the marker removed. A deposed
    /// leader, a stale event or a broker reclaiming its topic can then never give the
    /// topic two owners: only one claim wins, and finishing a claim always writes the
    /// same target. A leader paused between the final check and its write is the one
    /// window left; closing it needs an assign-if-unowned command in Raft.
    pub(crate) async fn try_assign_marker(&self, key: &str) -> Result<AssignOutcome> {
        let topic_name = key
            .strip_prefix(BASE_UNASSIGNED_PATH)
            .ok_or_else(|| anyhow!("not an unassigned marker key: {}", key))?;
        let Some(marker) = self.meta_store.get(key, MetaOptions::None).await? else {
            return Ok(AssignOutcome::NoMarker);
        };
        if self.topic_owner(topic_name).await.is_some() {
            return Ok(AssignOutcome::HasOwner);
        }
        // `done` is the short-lived value the reconciler writes just before deleting a
        // leftover marker. It never means "assign": the topic may not even exist.
        if marker_reason(&marker) == Some("done") {
            return Ok(AssignOutcome::NoMarker);
        }

        let target = match self.target_of_marker(&self.view().await?, &marker) {
            Target::Broker(id) => id,
            Target::NotYet => return Ok(AssignOutcome::Waiting),
            Target::Nowhere => {
                warn!(topic = %topic_name, "no active broker to assign the topic to");
                return Ok(AssignOutcome::NoBroker);
            }
        };

        let Some(claim) = self.claim_marker(key, marker, target).await? else {
            return Ok(AssignOutcome::ClaimLost);
        };
        if self.topic_owner(topic_name).await.is_some() {
            return Ok(AssignOutcome::HasOwner);
        }
        if self.meta_store.get(key, MetaOptions::None).await? != Some(claim) {
            return Ok(AssignOutcome::ClaimLost);
        }
        self.write_assignment(key, topic_name, target).await?;
        Ok(AssignOutcome::Assigned(target))
    }

    fn target_of_marker(&self, view: &ClusterView, marker: &Value) -> Target {
        let from = marker_from_broker(marker);
        let to = marker
            .get("to_broker")
            .and_then(|v| v.as_u64())
            .filter(|t| view.is_active(*t));
        let ready = marker.get("ready").and_then(|v| v.as_bool()) == Some(true);

        let broker = match marker_reason(marker) {
            // Finish a claim with the same target, or claim again if that broker is gone.
            Some("assigning") => to.or_else(|| self.pick_broker(view, None, from)),
            // Still sealing on its source broker: wait. If the source is no longer
            // registered, the move was interrupted.
            Some("unload") | Some("rebalance") if !ready => {
                if from.map_or(false, |f| view.is_registered(f)) {
                    return Target::NotYet;
                }
                self.pick_broker(view, from, None)
            }
            Some("rebalance") => to.or_else(|| self.pick_broker(view, from, None)),
            // The source broker restarted during its unload: give it back.
            Some("reclaim") => self.pick_broker(view, None, from),
            // `unload` ready, `drain_redirect`, `null` (new topic, failover): any active
            // broker but the source, or the source if it is the only one.
            _ => self.pick_broker(view, from, None),
        };
        broker.map_or(Target::Nowhere, Target::Broker)
    }

    /// Swap the marker to a claim for `target`. `None` when another claim won.
    async fn claim_marker(&self, key: &str, marker: Value, target: u64) -> Result<Option<Value>> {
        let id = marker
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(new_marker_id);
        let claim = serde_json::json!({
            "reason": "assigning",
            "to_broker": target,
            "from_broker": marker_from_broker(&marker),
            "id": id,
        });
        let claimed = marker == claim
            || self
                .meta_store
                .compare_and_swap(key, Some(marker), claim.clone())
                .await?;
        Ok(claimed.then_some(claim))
    }

    async fn write_assignment(&self, key: &str, topic_name: &str, target: u64) -> Result<()> {
        let path = join_path(&[BASE_BROKER_PATH, &target.to_string(), topic_name]);
        self.meta_store
            .put(&path, Value::Null, MetaOptions::None)
            .await?;
        info!(
            topic = %topic_name,
            broker_id = %target,
            "the topic was successfully assigned to broker"
        );
        counter!(
            BROKER_ASSIGNMENTS_TOTAL.name,
            "broker_id" => target.to_string(),
            "action" => "assign"
        )
        .increment(1);
        if let Err(err) = self.meta_store.delete(key).await {
            warn!(key = %key, error = %err, "failed to delete unassigned entry after assignment");
        }
        Ok(())
    }

    /// Choose an active broker: `prefer` if it is active, otherwise the best one but
    /// `exclude`, otherwise `exclude` itself when it is the only active broker.
    pub(super) fn pick_broker(
        &self,
        view: &ClusterView,
        exclude: Option<u64>,
        prefer: Option<u64>,
    ) -> Option<u64> {
        if let Some(preferred) = prefer.filter(|p| view.is_active(*p)) {
            return Some(preferred);
        }
        let ranked: Vec<(u64, usize)> = self
            .rankings(view)
            .into_iter()
            .filter(|(id, _)| view.is_active(*id) && Some(*id) != exclude)
            .collect();
        least_loaded(view, &ranked).or_else(|| exclude.filter(|e| view.is_active(*e)))
    }

    /// Broker ids with a registration under `/cluster/register`.
    pub(crate) async fn registered_brokers(&self) -> Result<Vec<u64>> {
        Ok(self
            .meta_store
            .get_childrens(BASE_REGISTER_PATH)
            .await?
            .iter()
            .filter_map(|path| path.rsplit('/').next()?.parse().ok())
            .collect())
    }

    /// The broker that owns `topic_name` (with its leading `/`), if any.
    pub(crate) async fn topic_owner(&self, topic_name: &str) -> Option<u64> {
        self.meta_store
            .get_childrens(BASE_BROKER_PATH)
            .await
            .unwrap_or_default()
            .iter()
            .find_map(|path| match_broker_for_topic_path(path, topic_name)?.parse().ok())
    }

    /// Failover: remove the assignments of a dead broker and queue its topics for the
    /// others. Only `/cluster/brokers/{id}/...` keys are deleted. Topic metadata and
    /// stored messages are untouched.
    pub(crate) async fn delete_topic_allocation(&self, broker_id: u64) -> Result<()> {
        let path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string()]);
        for assignment in self.meta_store.get_childrens(&path).await? {
            let Some((_, topic)) = broker_and_topic_of_assignment(&assignment) else {
                continue;
            };
            if let Err(e) = self.meta_store.delete(&assignment).await {
                // Still assigned: the reconciler tries again.
                error!(path = %assignment, error = %e, "failed to delete broker assignment");
                continue;
            }
            counter!(
                BROKER_ASSIGNMENTS_TOTAL.name,
                "broker_id" => broker_id.to_string(),
                "action" => "unassign"
            )
            .increment(1);

            // Never overwrite an existing marker (a move or assignment in progress).
            let marker = join_path(&[BASE_UNASSIGNED_PATH, topic]);
            if let Err(e) = self
                .meta_store
                .compare_and_swap(&marker, None, Value::Null)
                .await
            {
                warn!(path = %marker, error = %e, "failed to create unassigned entry");
            }
        }
        Ok(())
    }
}

/// Among the brokers with about the lowest score, the one with the fewest topics.
///
/// Scores are coarse and change slowly, so always taking the first would send a burst of
/// new topics to one broker. `ranked` is sorted by score, lowest first.
fn least_loaded(view: &ClusterView, ranked: &[(u64, usize)]) -> Option<u64> {
    let lowest = ranked.first()?.1;
    let similar = if lowest < 10 {
        lowest
    } else {
        lowest + (lowest / 10).max(1)
    };
    ranked
        .iter()
        .take_while(|(_, score)| *score <= similar)
        .min_by_key(|(id, _)| view.topic_count(*id))
        .map(|(id, _)| *id)
}

#[cfg(test)]
#[path = "assignment_test.rs"]
mod tests;
