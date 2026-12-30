//! Rebalancing runs: the automatic loop on the leader and the manual run of
//! `danube broker rebalance`. Both look at the cluster again after each move.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::{MetaOptions, MetadataStore};
use metrics::{gauge, histogram};
use tokio::time::{sleep, Instant};
use tracing::{error, info, warn};

use super::config::RebalancingConfig;
use super::imbalance::{may_move, select_move, ImbalanceMetrics};
use super::moves::{RebalancingHistory, RebalancingMove};
use super::view::ClusterView;
use super::LoadManager;
use crate::broker_metrics::{CLUSTER_IMBALANCE_CV, REBALANCING_CYCLE_DURATION_SECONDS};
use crate::danube_service::leader_election::{LeaderElection, LeaderElectionState};
use crate::resources::BASE_TOPICS_PATH;
use crate::utils::join_path;

const HISTORY_SIZE: usize = 1000;
/// How often the loop looks at its settings while automatic rebalancing is off.
const DISABLED_CHECK_SECONDS: u64 = 5;
const BALANCE_METRIC_INTERVAL: Duration = Duration::from_secs(10);
/// A manual run stops when a topic has no owner again after this long.
const HANDOVER_TIME_LIMIT: Duration = Duration::from_secs(60);

/// Permission to run a manual rebalance. Only one exists at a time.
#[derive(Debug)]
pub(crate) struct ManualRun(Arc<AtomicBool>);

impl Drop for ManualRun {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl LoadManager {
    /// The imbalance of `view`. Also updates the `danube_cluster_imbalance_cv` metric.
    pub(crate) fn imbalance(&self, view: &ClusterView) -> ImbalanceMetrics {
        let metrics = ImbalanceMetrics::of(view, &self.rankings(view));
        gauge!(CLUSTER_IMBALANCE_CV.name).set(metrics.coefficient_of_variation);
        metrics
    }

    /// The first move a rebalance would make now, if any.
    pub(crate) fn first_move(
        &self,
        view: &ClusterView,
        metrics: &ImbalanceMetrics,
        config: &RebalancingConfig,
    ) -> Option<RebalancingMove> {
        let history = RebalancingHistory::new(0);
        select_move(view, &self.rankings(view), metrics, |topic| {
            may_move(topic, config, &history)
        })
    }

    /// Keep the `danube_cluster_imbalance_cv` metric current on the leader, whether or not
    /// automatic rebalancing is on. The other brokers report 0, so the highest value of
    /// all brokers is the one of the cluster.
    pub(crate) async fn publish_balance(self, leader_election: LeaderElection) {
        loop {
            sleep(BALANCE_METRIC_INTERVAL).await;
            if leader_election.get_state().await != LeaderElectionState::Leading {
                gauge!(CLUSTER_IMBALANCE_CV.name).set(0.0);
                continue;
            }
            match self.view().await {
                Ok(view) => {
                    self.imbalance(&view);
                }
                Err(e) => warn!(error = %e, "cannot read the cluster state for the balance metric"),
            }
        }
    }

    // ----- Manual -----

    /// `None` when a manual run is already in progress.
    pub(crate) fn start_manual_run(&self) -> Option<ManualRun> {
        self.manual_run
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| ManualRun(Arc::clone(&self.manual_run)))
    }

    /// Move topics until the cluster is balanced, `max_moves` is reached or nothing more
    /// can move. Each handover finishes before the next move is chosen. A topic that
    /// cannot move is skipped for the rest of the run, so the run always ends.
    pub(crate) async fn run_manual(
        &self,
        _run: ManualRun,
        config: RebalancingConfig,
        max_moves: Option<usize>,
        is_leader: impl Fn() -> bool,
    ) -> usize {
        let mut history = RebalancingHistory::new(HISTORY_SIZE);
        let mut failed: HashSet<String> = HashSet::new();
        let mut moved = 0usize;

        while max_moves.map_or(true, |max| moved < max) {
            if !is_leader() {
                warn!(
                    moved,
                    "rebalance stopped: this broker is no longer the leader"
                );
                return moved;
            }
            let mv = match self.next_manual_move(&config, &history, &failed).await {
                Ok(Some(mv)) => mv,
                Ok(None) => break,
                Err(e) => {
                    warn!(moved, error = %e, "rebalance stopped: cannot read the cluster state");
                    return moved;
                }
            };
            if let Err(e) = self.start_move(&mv).await {
                warn!(topic = %mv.topic_name, error = %e, "topic skipped, it could not be moved");
                failed.insert(mv.topic_name);
                continue;
            }
            if !self
                .wait_for_handover(&mv.topic_name, HANDOVER_TIME_LIMIT)
                .await
            {
                warn!(topic = %mv.topic_name, moved, "rebalance stopped: handover takes too long");
                return moved;
            }
            moved += 1;
            history.record_move(mv);
            if max_moves.map_or(true, |max| moved < max) {
                sleep(Duration::from_secs(config.cooldown_seconds)).await;
            }
        }
        info!(moved, skipped = failed.len(), "rebalance finished");
        moved
    }

    async fn next_manual_move(
        &self,
        config: &RebalancingConfig,
        history: &RebalancingHistory,
        failed: &HashSet<String>,
    ) -> Result<Option<RebalancingMove>> {
        let view = self.view().await?;
        let metrics = self.imbalance(&view);
        if !metrics.needs_rebalancing(config.aggressiveness.threshold()) {
            return Ok(None);
        }
        Ok(select_move(
            &view,
            &self.rankings(&view),
            &metrics,
            |topic| may_move(topic, config, history) && !failed.contains(topic),
        ))
    }

    // ----- Automatic -----

    /// Move one topic per check interval while automatic rebalancing is on and this broker
    /// is the leader. Settings are read again each time, so changes apply at once.
    pub(crate) async fn run_automatic(self, leader_election: LeaderElection) {
        let mut history = RebalancingHistory::new(HISTORY_SIZE);
        loop {
            let config = self.rebalancing_config();
            if config.enabled && leader_election.get_state().await == LeaderElectionState::Leading {
                if let Err(e) = self.automatic_cycle(&config, &mut history).await {
                    error!(error = %e, "rebalancing cycle failed");
                }
            }
            self.wait_for_next_cycle().await;
        }
    }

    async fn wait_for_next_cycle(&self) {
        let mut waited = 0u64;
        loop {
            let config = self.rebalancing_config();
            let interval = if config.enabled {
                config.check_interval_seconds.max(1)
            } else {
                DISABLED_CHECK_SECONDS
            };
            if waited >= interval {
                return;
            }
            sleep(Duration::from_secs(1)).await;
            waited += 1;
        }
    }

    async fn automatic_cycle(
        &self,
        config: &RebalancingConfig,
        history: &mut RebalancingHistory,
    ) -> Result<()> {
        let started = Instant::now();
        let view = self.view().await?;
        if view.active_brokers().len() < config.min_brokers_for_rebalance {
            return Ok(());
        }
        let metrics = self.imbalance(&view);
        if !metrics.needs_rebalancing(config.aggressiveness.threshold()) {
            return Ok(());
        }
        if history.count_moves_in_last_hour() >= config.max_moves_per_hour {
            warn!(
                limit = config.max_moves_per_hour,
                "cluster is imbalanced, but the hourly move limit is reached"
            );
            return Ok(());
        }

        // Automatic rebalancing never moves a reliable topic whose stored messages would
        // stay behind (local cluster storage): it only improves load.
        let node_bound = self.node_bound_topics(&view).await;
        let next = select_move(&view, &self.rankings(&view), &metrics, |topic| {
            may_move(topic, config, history) && !node_bound.contains(topic)
        });
        let Some(mv) = next else {
            warn!(
                cv = %metrics.coefficient_of_variation,
                overloaded_brokers = ?metrics.overloaded_brokers,
                "cluster is imbalanced, but no topic can move"
            );
            return Ok(());
        };
        self.start_move(&mv).await?;
        history.record_move(mv);
        histogram!(REBALANCING_CYCLE_DURATION_SECONDS.name).record(started.elapsed().as_secs_f64());
        Ok(())
    }

    /// Reliable topics that would leave their stored messages behind. Empty when cluster
    /// storage is shared.
    async fn node_bound_topics(&self, view: &ClusterView) -> HashSet<String> {
        let mut node_bound = HashSet::new();
        if self.has_shared_storage() {
            return node_bound;
        }
        for topic in view.topic_names() {
            let path = join_path(&[BASE_TOPICS_PATH, topic, "delivery"]);
            let strategy = self.meta_store.get(&path, MetaOptions::None).await;
            let reliable = strategy
                .ok()
                .flatten()
                .and_then(|v| serde_json::from_value::<ConfigDispatchStrategy>(v).ok())
                .map_or(false, |d| matches!(d, ConfigDispatchStrategy::Reliable));
            if reliable {
                node_bound.insert(topic.to_string());
            }
        }
        node_bound
    }
}

#[cfg(test)]
#[path = "rebalancing_test.rs"]
mod tests;
