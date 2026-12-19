//! Cluster background tasks: leader election, the load manager and its
//! rebalancing loop, load reports, the topic assignment watcher, the dead node
//! reaper and the object store credential refresh.

use std::sync::Arc;

use anyhow::Result;
use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_raft::leadership::LeadershipHandle;
use danube_raft::Raft;
use tokio::time::{self, Duration};
use tracing::{debug, info, warn};

use super::{load_report, storage_apply, ClusterServices, DanubeService, LoadReport};
use crate::{
    broker_service::BrokerService, metadata_storage::MetadataStorage,
    resources::BASE_BROKER_LOAD_PATH, utils::join_path, watchers,
};

impl DanubeService {
    /// Starts the cluster orchestration background tasks:
    /// leader election, load manager, rebalancing, load reports, broker watcher.
    pub(super) async fn start_orchestration_services(
        &self,
        cluster: &mut ClusterServices,
    ) -> Result<()> {
        // Leader election
        let leader_check_interval = time::interval(Duration::from_secs(10));
        let mut leader_election_cloned = cluster.leader_election.clone();
        tokio::spawn(async move {
            leader_election_cloned.start(leader_check_interval).await;
        });
        info!("leader election service started");

        // Load manager
        let rx_event = cluster.load_manager.bootstrap(self.broker_id).await?;
        let mut load_manager_cloned = cluster.load_manager.clone();
        let broker_id = self.broker_id;
        let leader_election_cloned = cluster.leader_election.clone();
        tokio::spawn(async move {
            load_manager_cloned
                .start(rx_event, broker_id, leader_election_cloned)
                .await
        });
        info!("load manager service started");

        // Automated rebalancing loop (always spawned so live LoadManager config updates via Raft activate immediately)
        let lm_config = cluster.load_manager.current_config();
        info!(
            enabled = lm_config.rebalancing.enabled,
            check_interval_seconds = lm_config.rebalancing.check_interval_seconds,
            aggressiveness = ?lm_config.rebalancing.aggressiveness,
            max_moves_per_hour = lm_config.rebalancing.max_moves_per_hour,
            "starting automated rebalancing monitor"
        );
        let load_manager = cluster.load_manager.clone();
        let rebalancing_config = lm_config.rebalancing;
        let leader_election = cluster.leader_election.clone();
        tokio::spawn(async move {
            let _handle = load_manager.start_rebalancing_loop(rebalancing_config, leader_election);
        });

        // Periodic load reports (dynamically tracks LoadManager's interval handle)
        let load_report_interval = cluster.load_manager.load_report_interval_handle();
        let broker_service = Arc::clone(&self.broker);
        let meta_store = self.meta_store.clone();
        tokio::spawn(async move {
            post_broker_load_report(broker_service, meta_store, load_report_interval).await
        });

        // Broker watcher (watches for topic assignment/unload events)
        let broker_service = Arc::clone(&self.broker);
        let meta_store = self.meta_store.clone();
        watchers::watch_topic_assignments(meta_store, broker_service, self.broker_id).await;

        Ok(())
    }
}

/// Periodically publishes broker load reports to the metadata store.
///
/// The LoadManager uses these reports for load balancing decisions across
/// the cluster. Published at `/cluster/load/{broker_id}`.
async fn post_broker_load_report(
    broker_service: Arc<BrokerService>,
    meta_store: MetadataStorage,
    interval_seconds: Arc<std::sync::atomic::AtomicU64>,
) {
    let mut first_tick = true;
    loop {
        if !first_tick {
            let mut elapsed = 0u64;
            while elapsed
                < interval_seconds
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .max(1)
            {
                time::sleep(Duration::from_secs(1)).await;
                elapsed += 1;
            }
        }
        first_tick = false;
        let topics = broker_service.get_topics();
        let broker_id = broker_service.broker_id;
        let load_report: LoadReport = load_report::generate_load_report(
            broker_id,
            topics,
            broker_service.metrics_collector(),
        )
        .await;
        if let Ok(value) = serde_json::to_value(&load_report) {
            let path = join_path(&[BASE_BROKER_LOAD_PATH, &broker_id.to_string()]);
            match meta_store.put(&path, value, MetaOptions::None).await {
                Ok(_) => debug!(
                    broker_id = %broker_id,
                    "broker posted a new load report: {:?}",
                    &load_report
                ),
                Err(err) => debug!(
                    broker_id = %broker_id,
                    error = %err,
                    "unable to post load report"
                ),
            }
        }
    }
}

const DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS: u64 = 3600;
const MIN_QUORUM_VOTERS_FLOOR: usize = 3;

/// Returns `true` when an absent Raft node has exceeded the grace period and
/// removing it does not drop the cluster voter count below `MIN_QUORUM_VOTERS_FLOOR`.
pub(crate) fn should_reap_dead_node(
    missing_for_secs: u64,
    grace_period_secs: u64,
    is_voter: bool,
    current_voter_count: usize,
) -> bool {
    if missing_for_secs < grace_period_secs {
        return false;
    }
    if is_voter && current_voter_count <= MIN_QUORUM_VOTERS_FLOOR {
        return false;
    }
    true
}

/// Leader background loop that tracks missing registrations and only reaps dead
/// nodes from Raft membership after `DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS` (3600s),
/// while never dropping below 3 voters.
pub(super) fn spawn_dead_node_reaper(
    raft: Raft<danube_raft::typ::TypeConfig>,
    leadership: LeadershipHandle,
    meta_store: MetadataStorage,
) {
    tokio::spawn(async move {
        let mut missing_since: std::collections::HashMap<u64, std::time::Instant> =
            std::collections::HashMap::new();
        let mut interval = time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if !leadership.is_leader() {
                missing_since.clear();
                continue;
            }
            let registered: std::collections::HashSet<u64> = meta_store
                .get_childrens(crate::resources::BASE_REGISTER_PATH)
                .await
                .unwrap_or_default()
                .into_iter()
                .filter_map(|p| p.rsplit('/').next().and_then(|s| s.parse::<u64>().ok()))
                .collect();

            let metrics = raft.metrics().borrow().clone();
            let voters: std::collections::BTreeSet<u64> = metrics
                .membership_config
                .membership()
                .get_joint_config()
                .first()
                .cloned()
                .unwrap_or_default();
            let all_nodes: Vec<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .collect();

            missing_since.retain(|id, _| all_nodes.contains(id) && !registered.contains(id));

            let now = std::time::Instant::now();
            for node_id in all_nodes {
                if registered.contains(&node_id) {
                    continue;
                }
                let first_seen = *missing_since.entry(node_id).or_insert(now);
                let elapsed = now.duration_since(first_seen).as_secs();
                let is_voter = voters.contains(&node_id);
                if should_reap_dead_node(
                    elapsed,
                    DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS,
                    is_voter,
                    voters.len(),
                ) {
                    let mut next_voters = voters.clone();
                    next_voters.remove(&node_id);
                    if !next_voters.is_empty() {
                        if let Err(err) = raft.change_membership(next_voters, false).await {
                            warn!(node_id, error = %err, "failed to reap dead Raft node");
                        } else {
                            warn!(
                                node_id,
                                missing_secs = elapsed,
                                "reaped dead Raft node after grace period"
                            );
                            storage_apply::forget_broker(&meta_store, node_id).await;
                            missing_since.remove(&node_id);
                        }
                    }
                }
            }
        }
    });
}

pub(super) fn spawn_object_store_credential_refresher(
    storage_factory: danube_persistent_storage::StorageFactory,
) {
    tokio::spawn(async move {
        let mut interval = time::interval(Duration::from_secs(1800));
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(err) = storage_factory.refresh_object_store_credentials() {
                warn!(error = %err, "proactive object store credential refresh failed");
            }
        }
    });
}

#[cfg(test)]
#[path = "orchestration_test.rs"]
mod tests;
