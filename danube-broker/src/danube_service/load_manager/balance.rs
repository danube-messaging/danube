//! How even the load is, for admins, metrics and the decision to rebalance.

use super::view::{ClusterView, IDLE_TOPIC_COST};

/// A broker this far from the average (as a part of it) is not balanced.
const TOLERANCE: f64 = 0.2;
/// In a small idle cluster, one or two topics more are not an imbalance.
const MIN_TOLERANCE: f64 = 1.5 * IDLE_TOPIC_COST;

/// Statistics about the cost of the active brokers.
#[derive(Debug, Clone, Default)]
pub(crate) struct Balance {
    /// Standard deviation divided by the mean. 0 is perfectly even.
    pub(crate) coefficient_of_variation: f64,
    pub(crate) mean: f64,
    pub(crate) max: f64,
    pub(crate) min: f64,
    pub(crate) std_deviation: f64,
    /// Well above the average, or over the CPU or memory limit.
    pub(crate) overloaded: Vec<u64>,
    /// Well below the average.
    pub(crate) underloaded: Vec<u64>,
}

/// How far from the average a broker may be.
pub(super) fn margin(mean: f64) -> f64 {
    (mean * TOLERANCE).max(MIN_TOLERANCE)
}

impl Balance {
    /// Draining and drained brokers do not count. With fewer than two active brokers
    /// there is nothing to compare, and the cluster counts as even.
    pub(crate) fn of(view: &ClusterView) -> Self {
        let costs: Vec<(u64, f64)> = view
            .brokers
            .iter()
            .filter(|(_, b)| b.state.accepts_topics())
            .map(|(id, b)| (*id, b.cost()))
            .collect();
        if costs.is_empty() {
            return Self::default();
        }

        let count = costs.len() as f64;
        let mean = costs.iter().map(|(_, c)| c).sum::<f64>() / count;
        let variance = costs.iter().map(|(_, c)| (c - mean).powi(2)).sum::<f64>() / count;
        let std_deviation = variance.sqrt();
        let margin = margin(mean);
        let strained = |id: &u64| view.brokers[id].pressure() > 1.0;

        Self {
            coefficient_of_variation: if mean > 0.0 {
                std_deviation / mean
            } else {
                0.0
            },
            mean,
            max: costs.iter().map(|(_, c)| *c).fold(0.0, f64::max),
            min: costs.iter().map(|(_, c)| *c).fold(f64::MAX, f64::min),
            std_deviation,
            overloaded: costs
                .iter()
                .filter(|(id, cost)| *cost > mean + margin || strained(id))
                .map(|(id, _)| *id)
                .collect(),
            underloaded: costs
                .iter()
                .filter(|(id, cost)| *cost < mean - margin && !strained(id))
                .map(|(id, _)| *id)
                .collect(),
        }
    }

    pub(crate) fn is_even(&self) -> bool {
        self.overloaded.is_empty() && self.underloaded.is_empty()
    }
}

#[cfg(test)]
#[path = "balance_test.rs"]
mod tests;
