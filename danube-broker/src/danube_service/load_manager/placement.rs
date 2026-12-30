//! Which broker gets a topic that has no owner. Pure functions over a view.

use super::planner::TARGET_PRESSURE;
use super::view::{BrokerView, ClusterView, IDLE_TOPIC_COST};
use crate::resources::partition_base;

/// Partitions of one topic go to different brokers when their costs differ by less than
/// this part of the average.
const SIMILAR: f64 = 0.1;

/// `prefer` when it is active, otherwise the best broker but `exclude`, otherwise
/// `exclude` itself when it is the only active one.
pub(super) fn choose_broker(
    view: &ClusterView,
    topic: &str,
    exclude: Option<u64>,
    prefer: Option<u64>,
) -> Option<u64> {
    if let Some(preferred) = prefer.filter(|id| view.is_active(*id)) {
        return Some(preferred);
    }
    let active: Vec<(u64, &BrokerView)> = view
        .brokers
        .iter()
        .filter(|(id, b)| b.state.accepts_topics() && Some(**id) != exclude)
        .map(|(id, b)| (*id, b))
        .collect();
    // An overloaded broker gets a topic only when all of them are overloaded.
    let relaxed: Vec<_> = active
        .iter()
        .copied()
        .filter(|(_, b)| b.pressure() < TARGET_PRESSURE)
        .collect();
    let candidates = if relaxed.is_empty() { active } else { relaxed };
    cheapest(&candidates, topic).or_else(|| exclude.filter(|id| view.is_active(*id)))
}

/// The broker with the lowest cost. For a partition, the broker with the fewest partitions
/// of the same topic among those with about the lowest cost.
fn cheapest(candidates: &[(u64, &BrokerView)], topic: &str) -> Option<u64> {
    let costs: Vec<(u64, f64, &BrokerView)> = candidates
        .iter()
        .map(|(id, broker)| (*id, broker.cost(), *broker))
        .collect();
    let lowest = costs
        .iter()
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(id, cost, _)| (*id, *cost))?;
    let Some(base) = partition_base(topic) else {
        return Some(lowest.0);
    };

    let mean = costs.iter().map(|(_, cost, _)| cost).sum::<f64>() / costs.len() as f64;
    let similar = lowest.1 + (mean * SIMILAR).max(1.5 * IDLE_TOPIC_COST);
    let siblings = |broker: &BrokerView| {
        let topics = broker.topics.iter();
        topics
            .filter(|t| partition_base(&t.name) == Some(base))
            .count()
    };
    costs
        .iter()
        .filter(|(_, cost, _)| *cost <= similar)
        .map(|(id, cost, broker)| (siblings(broker), *cost, *id))
        .min_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)))
        .map(|(_, _, id)| id)
}

#[cfg(test)]
#[path = "placement_test.rs"]
mod tests;
