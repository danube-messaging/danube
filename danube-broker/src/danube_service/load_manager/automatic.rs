//! What the leader does on its own: publish the balance metric, and rebalance when
//! automatic rebalancing is on and the imbalance lasts.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::{MetaOptions, MetadataStore};
use metrics::gauge;
use tokio::time::{sleep, Instant};
use tracing::{info, warn};

use super::balance::Balance;
use super::config::{LoadManagerConfig, Mode, LOAD_REPORT_INTERVAL};
use super::executor::{RunStatus, Trigger};
use super::planner::{plan, Plan, PlannedMove};
use super::view::ClusterView;
use super::LoadManager;
use crate::audit::record_audit_event;
use crate::broker_metrics::CLUSTER_IMBALANCE_CV;
use crate::danube_service::leader_election::LeaderElection;
use crate::resources::BASE_TOPICS_PATH;
use crate::utils::join_path;

const CHECK_INTERVAL: Duration = Duration::from_secs(5);
/// An imbalance must last this many load reports.
const LASTING_REPORTS: u32 = 3;
/// A new leader waits this many load reports for silent brokers.
const WAIT_FOR_REPORTS: u32 = 2;
/// A topic stays at least this long where automatic rebalancing put it.
const TOPIC_COOLDOWN: Duration = Duration::from_secs(600);

/// What the leader remembers between two checks.
#[derive(Debug)]
struct Watch {
    leading_since: Instant,
    imbalanced_since: Option<Instant>,
    active: BTreeSet<u64>,
    /// A broker joined or was activated, and no plan has used it yet.
    grown: bool,
    /// What was logged last, to log each problem once.
    reported: String,
}

impl Watch {
    fn new(view: &ClusterView) -> Self {
        Self {
            leading_since: Instant::now(),
            imbalanced_since: None,
            active: view.active_brokers().into_iter().collect(),
            grown: false,
            reported: String::new(),
        }
    }

    fn report_once(&mut self, problem: String) {
        if !problem.is_empty() && self.reported != problem {
            warn!("{problem}");
        }
        self.reported = problem;
    }
}

impl LoadManager {
    pub(crate) async fn watch_balance(self, leader_election: LeaderElection) {
        let mut watch: Option<Watch> = None;
        loop {
            sleep(CHECK_INTERVAL).await;
            // The other brokers report 0, so the highest value is the one of the cluster.
            if !leader_election.is_leader() {
                gauge!(CLUSTER_IMBALANCE_CV.name).set(0.0);
                watch = None;
                continue;
            }
            let view = match self.view().await {
                Ok(view) => view,
                Err(e) => {
                    warn!(error = %e, "cannot read the cluster state");
                    continue;
                }
            };
            let balance = Balance::of(&view);
            gauge!(CLUSTER_IMBALANCE_CV.name).set(balance.coefficient_of_variation);

            let watch = watch.get_or_insert_with(|| Watch::new(&view));
            let config = self.current_config();
            if let Some(moves) = self.due_moves(watch, &view, &balance, &config).await {
                self.spawn_automatic_run(moves, leader_election.clone());
            }
        }
    }

    /// The moves to make now, if any.
    async fn due_moves(
        &self,
        watch: &mut Watch,
        view: &ClusterView,
        balance: &Balance,
        config: &LoadManagerConfig,
    ) -> Option<Vec<PlannedMove>> {
        let active: BTreeSet<u64> = view.active_brokers().into_iter().collect();
        watch.grown |= !active.is_subset(&watch.active);
        watch.active = active;

        let running = self.run_status().map_or(false, |s| s.is_running());
        let auto = config.mode == Mode::Auto;
        if !auto || running || balance.is_even() {
            watch.imbalanced_since = None;
            watch.grown &= auto && running;
            return None;
        }
        let interval = LOAD_REPORT_INTERVAL;
        let silent = view.silent_brokers();
        if !silent.is_empty() && watch.leading_since.elapsed() < interval * WAIT_FOR_REPORTS {
            return None;
        }
        let since = *watch.imbalanced_since.get_or_insert_with(Instant::now);
        let use_new_broker_now = watch.grown && silent.is_empty();
        if !use_new_broker_now && since.elapsed() < interval * LASTING_REPORTS {
            return None;
        }

        let plan = self.automatic_plan(view, config).await;
        let mut problems: Vec<String> = plan.hotspots.iter().map(|h| h.to_string()).collect();
        if !silent.is_empty() {
            problems.push(format!("rebalancing without silent brokers {silent:?}"));
        }
        if plan.moves.is_empty() && plan.hotspots.is_empty() {
            problems.push("the cluster is not balanced, but no topic can move".to_string());
        }
        watch.report_once(problems.join("; "));
        watch.grown = false;
        if plan.moves.is_empty() {
            // Planning again at once finds nothing either: wait for new reports.
            watch.imbalanced_since = Some(Instant::now());
            return None;
        }
        watch.imbalanced_since = None;
        Some(plan.moves)
    }

    /// Leaves out pinned topics, topics that moved lately, and reliable topics whose
    /// stored messages would stay behind.
    async fn automatic_plan(&self, view: &ClusterView, config: &LoadManagerConfig) -> Plan {
        let node_bound = self.node_bound_topics(view).await;
        let moved = self.moved_within(TOPIC_COOLDOWN);
        plan(view, usize::MAX, |topic| {
            !config.is_pinned(topic) && !node_bound.contains(topic) && !moved.contains_key(topic)
        })
    }

    fn spawn_automatic_run(&self, moves: Vec<PlannedMove>, leader_election: LeaderElection) {
        let planned = moves.len();
        let Some(run) = self.start_run(Trigger::Auto, moves) else {
            return;
        };
        info!(planned, "automatic rebalance started");
        let load_manager = self.clone();
        tokio::spawn(async move {
            let details = serde_json::json!({ "planned": planned, "trigger": "auto" });
            load_manager.audit("rebalance_started", details).await;
            let status = load_manager
                .execute(run, || leader_election.is_leader())
                .await;
            load_manager.audit_run_end(status).await;
        });
    }

    /// Record how a run ended.
    pub(crate) async fn audit_run_end(&self, status: RunStatus) {
        let details = serde_json::json!({
            "trigger": status.trigger.name(),
            "planned": status.planned,
            "moved": status.moved,
            "skipped": status.skipped,
            "result": status.message,
        });
        self.audit("rebalance_ended", details).await;
    }

    async fn audit(&self, action: &str, details: serde_json::Value) {
        let store = &self.meta_store;
        let _ = record_audit_event(store, "load-manager", action, "cluster", details).await;
    }

    /// Reliable topics that would leave their stored messages behind. Empty when cluster
    /// storage is shared.
    pub(crate) async fn node_bound_topics(&self, view: &ClusterView) -> HashSet<String> {
        let mut node_bound = HashSet::new();
        if self.has_shared_storage() {
            return node_bound;
        }
        for topic in view.topic_names() {
            if self.is_node_bound(topic).await {
                node_bound.insert(topic.to_string());
            }
        }
        node_bound
    }

    /// True for a reliable topic whose stored messages exist only on its broker.
    pub(super) async fn is_node_bound(&self, topic: &str) -> bool {
        if self.has_shared_storage() {
            return false;
        }
        let path = join_path(&[BASE_TOPICS_PATH, topic, "delivery"]);
        let strategy = self.meta_store.get(&path, MetaOptions::None).await;
        strategy
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_value::<ConfigDispatchStrategy>(v).ok())
            .is_some_and(|d| matches!(d, ConfigDispatchStrategy::Reliable))
    }
}

#[cfg(test)]
#[path = "automatic_test.rs"]
mod tests;
