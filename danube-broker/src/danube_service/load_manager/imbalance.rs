//! How uneven the cluster is, and which topic to move next. Pure functions over a view.

use super::config::RebalancingConfig;
use super::moves::{RebalancingHistory, RebalancingMove, RebalancingReason};
use super::view::ClusterView;

/// Statistics about the load scores of the active brokers
#[derive(Debug, Clone, Default)]
pub(crate) struct ImbalanceMetrics {
    /// Standard deviation divided by the mean. 0 is perfectly even.
    pub(crate) coefficient_of_variation: f64,
    pub(crate) mean_load: f64,
    pub(crate) max_load: f64,
    pub(crate) min_load: f64,
    pub(crate) std_deviation: f64,
    pub(crate) overloaded_brokers: Vec<u64>,
    pub(crate) underloaded_brokers: Vec<u64>,
}

impl ImbalanceMetrics {
    pub(crate) fn needs_rebalancing(&self, threshold: f64) -> bool {
        self.coefficient_of_variation >= threshold
    }

    /// Compare the active brokers. Draining and drained ones do not count. With fewer
    /// than two there is nothing to compare, and every value is zero.
    pub(super) fn of(view: &ClusterView, rankings: &[(u64, usize)]) -> Self {
        let scores: Vec<(u64, f64)> = rankings
            .iter()
            .filter(|(id, _)| view.is_active(*id))
            .map(|(id, score)| (*id, *score as f64))
            .collect();
        if scores.len() < 2 {
            return Self::default();
        }

        let count = scores.len() as f64;
        let mean = scores.iter().map(|(_, s)| s).sum::<f64>() / count;
        let variance = scores.iter().map(|(_, s)| (s - mean).powi(2)).sum::<f64>() / count;
        let std_dev = variance.sqrt();
        let cv = if mean > 0.0 { std_dev / mean } else { 0.0 };

        // A larger imbalance flags more brokers, to converge faster. The floor (20% of the
        // mean, at least 2) avoids flagging brokers of an idle or nearly even cluster.
        let sensitivity = if cv > 0.3 { 0.5 } else { 1.0 };
        let margin = std_dev.max((mean * 0.2).max(2.0)) * sensitivity;
        let brokers_where = |flagged: &dyn Fn(f64) -> bool| -> Vec<u64> {
            scores
                .iter()
                .filter(|(_, s)| flagged(*s))
                .map(|(id, _)| *id)
                .collect()
        };

        Self {
            coefficient_of_variation: cv,
            mean_load: mean,
            max_load: scores.iter().map(|(_, s)| *s).fold(f64::MIN, f64::max),
            min_load: scores.iter().map(|(_, s)| *s).fold(f64::MAX, f64::min),
            std_deviation: std_dev,
            overloaded_brokers: brokers_where(&|s| s > mean + margin),
            underloaded_brokers: brokers_where(&|s| s < mean - margin),
        }
    }
}

/// The next move: the lightest movable topic of an overloaded broker, to the least loaded
/// active broker. One at a time: the caller looks at the cluster again after each move.
pub(super) fn select_move(
    view: &ClusterView,
    rankings: &[(u64, usize)],
    metrics: &ImbalanceMetrics,
    movable: impl Fn(&str) -> bool,
) -> Option<RebalancingMove> {
    source_brokers(view, rankings, metrics)
        .into_iter()
        .find_map(|source| {
            let target = rankings
                .iter()
                .map(|(id, _)| *id)
                .find(|id| *id != source && view.is_active(*id))?;
            let (topic, load) = view
                .brokers
                .get(&source)?
                .topics
                .iter()
                .filter(|t| movable(&t.topic_name))
                .map(|t| (t, t.estimated_load_score()))
                .min_by(|(_, a), (_, b)| a.total_cmp(b))?;
            Some(RebalancingMove::new(
                topic.topic_name.clone(),
                source,
                target,
                RebalancingReason::LoadImbalance,
                load,
            ))
        })
}

/// Overloaded brokers. When there are only underloaded ones and the gap is significant
/// (over 10% of the mean, at least 2), every broker above the mean can give topics away.
fn source_brokers(
    view: &ClusterView,
    rankings: &[(u64, usize)],
    metrics: &ImbalanceMetrics,
) -> Vec<u64> {
    if !metrics.overloaded_brokers.is_empty() {
        return metrics.overloaded_brokers.clone();
    }
    let gap = metrics.max_load - metrics.min_load;
    if metrics.underloaded_brokers.is_empty() || gap <= (metrics.mean_load * 0.1).max(2.0) {
        return Vec::new();
    }
    rankings
        .iter()
        .filter(|(id, score)| view.is_active(*id) && *score as f64 > metrics.mean_load)
        .map(|(id, _)| *id)
        .collect()
}

/// True when rebalancing may move the topic: not blacklisted, not moved recently.
pub(super) fn may_move(
    topic_name: &str,
    config: &RebalancingConfig,
    history: &RebalancingHistory,
) -> bool {
    let cooldown = config
        .min_topic_age_seconds
        .max(config.min_topic_age_before_move_secs)
        .max(config.topic_move_cooldown_secs);
    !is_topic_blacklisted(topic_name, &config.blacklist_topics)
        && !history.was_topic_recently_moved(topic_name, cooldown)
}

/// Patterns are an exact topic (`/default/payments`) or a whole namespace (`/system/*`).
pub(crate) fn is_topic_blacklisted(topic_name: &str, blacklist: &[String]) -> bool {
    blacklist
        .iter()
        .any(|pattern| match pattern.strip_suffix('*') {
            Some(namespace) if namespace.ends_with('/') => {
                topic_name.starts_with(namespace) && topic_name.len() > namespace.len()
            }
            _ => pattern == topic_name,
        })
}

#[cfg(test)]
#[path = "imbalance_test.rs"]
mod tests;
