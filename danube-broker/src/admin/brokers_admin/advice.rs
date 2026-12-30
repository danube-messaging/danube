//! What `broker balance` recommends, and what a rebalance cannot solve.

use std::collections::HashSet;

use danube_core::admin_proto::ClusterBalanceResponse;

use crate::danube_service::load_manager::{
    balance::Balance,
    config::{LoadManagerConfig, Mode},
    executor::RunStatus,
    planner::{plan, Plan},
    view::ClusterView,
    LoadManager,
};

/// A message names at most this many topics.
const MAX_NAMED_TOPICS: usize = 10;

/// The cluster now, and the plan that would even it out.
pub(super) struct Analysis {
    pub(super) balance: Balance,
    pub(super) plan: Plan,
    /// What the plan cannot solve or leaves out.
    pub(super) warnings: Vec<String>,
}

impl Analysis {
    /// `force` also moves reliable topics whose stored messages stay behind.
    pub(super) async fn of(
        load_manager: &LoadManager,
        config: &LoadManagerConfig,
        view: &ClusterView,
        max_moves: usize,
        force: bool,
    ) -> Self {
        let balance = Balance::of(view);
        let node_bound = load_manager.node_bound_topics(view).await;
        let plan = plan(view, max_moves, |topic| {
            !config.is_pinned(topic) && (force || !node_bound.contains(topic))
        });
        let mut warnings: Vec<String> = plan.hotspots.iter().map(|h| h.to_string()).collect();
        let silent = view.silent_brokers();
        if !silent.is_empty() {
            warnings.push(format!(
                "brokers {silent:?} have not reported their load lately and are left out"
            ));
        }
        warnings.extend(node_bound_warning(&balance, &plan, &node_bound, force));
        let mut pinned: Vec<&str> = view.topic_names().collect();
        pinned.retain(|t| config.is_pinned(t));
        if !pinned.is_empty() && !balance.is_even() {
            warnings.push(format!("pinned topics stay: {}", names(pinned)));
        }
        Self {
            balance,
            plan,
            warnings,
        }
    }

    /// The first line is a summary, the others say what limits the plan.
    pub(super) fn advice(
        &self,
        mode: Mode,
        active_brokers: usize,
        run: Option<&RunStatus>,
    ) -> Vec<String> {
        let moves = self.plan.moves.len();
        let summary = if let Some(run) = run.filter(|r| r.is_running()) {
            format!(
                "A rebalance is running, {} of {} topics moved. Follow it with `danube broker rebalance status`",
                run.moved, run.planned
            )
        } else if active_brokers < 2 {
            "Fewer than two brokers take topics, so there is nothing to balance".to_string()
        } else if self.balance.is_even() {
            "The cluster is balanced".to_string()
        } else if moves == 0 {
            "The cluster is not balanced, but no topic can move".to_string()
        } else {
            let what = format!(
                "Moving {moves} topic(s) brings the load variation from {:.0}% to {:.0}%",
                self.balance.coefficient_of_variation * 100.0,
                self.plan.variation_after * 100.0
            );
            match mode {
                Mode::Auto => {
                    format!("{what}. Mode auto moves them when the imbalance lasts")
                }
                Mode::Advise => {
                    format!("{what}. Look at them with `danube broker rebalance --dry-run`")
                }
            }
        };
        let mut advice = vec![summary];
        advice.extend(self.warnings.iter().cloned());
        advice
    }

    /// The numbers, without the brokers and the settings.
    pub(super) fn statistics(&self) -> ClusterBalanceResponse {
        ClusterBalanceResponse {
            coefficient_of_variation: self.balance.coefficient_of_variation,
            mean_load: self.balance.mean,
            max_load: self.balance.max,
            min_load: self.balance.min,
            std_deviation: self.balance.std_deviation,
            balanced: self.balance.is_even(),
            ..Default::default()
        }
    }
}

fn node_bound_warning(
    balance: &Balance,
    plan: &Plan,
    node_bound: &HashSet<String>,
    force: bool,
) -> Option<String> {
    if force {
        let moving = plan.moves.iter().map(|mv| mv.topic.as_str());
        let moving: Vec<&str> = moving.filter(|t| node_bound.contains(*t)).collect();
        (!moving.is_empty()).then(|| {
            format!(
                "stored messages of these reliable topics stay behind (local storage): {}",
                names(moving)
            )
        })
    } else if !node_bound.is_empty() && !balance.is_even() {
        let topics = names(node_bound.iter().map(String::as_str).collect());
        Some(format!(
            "these reliable topics are left out, because their stored messages would stay behind (local storage): {topics}. Use --force to move them anyway"
        ))
    } else {
        None
    }
}

fn names(mut topics: Vec<&str>) -> String {
    topics.sort_unstable();
    let more = topics.len().saturating_sub(MAX_NAMED_TOPICS);
    topics.truncate(MAX_NAMED_TOPICS);
    let mut names = topics.join(", ");
    if more > 0 {
        names.push_str(&format!(" and {more} more"));
    }
    names
}

#[cfg(test)]
#[path = "advice_test.rs"]
mod tests;
