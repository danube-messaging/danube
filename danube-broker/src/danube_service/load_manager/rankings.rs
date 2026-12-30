//! Load score per broker, one function per assignment strategy. Pure functions over a view.

use super::config::AssignmentStrategy;
use super::view::{BrokerView, ClusterView};

/// Load score of every registered broker, lowest first. Equal scores are in id order.
pub(super) fn rank(strategy: &AssignmentStrategy, view: &ClusterView) -> Vec<(u64, usize)> {
    let mut scores = match strategy {
        AssignmentStrategy::Fair => rankings_simple(view),
        AssignmentStrategy::Balanced => rankings_composite(view),
        AssignmentStrategy::WeightedLoad => rankings_weighted_load(view),
    };
    scores.sort_by_key(|&(_, score)| score);
    scores
}

/// The number of topics.
fn rankings_simple(view: &ClusterView) -> Vec<(u64, usize)> {
    view.brokers
        .iter()
        .map(|(id, broker)| (*id, broker.topics.len()))
        .collect()
}

/// Topic count and the cost of their traffic.
fn topic_load(broker: &BrokerView) -> f64 {
    broker.topics.len() as f64 * 0.2 + broker.traffic_cost() * 0.3
}

/// Balanced ranking (default): topic load (30%), CPU (35%) and memory (35%).
/// While no broker has reported, only the number of topics counts.
fn rankings_composite(view: &ClusterView) -> Vec<(u64, usize)> {
    if view.brokers.values().all(|b| b.resources.is_none()) {
        return rankings_simple(view);
    }
    view.brokers
        .iter()
        .map(|(id, broker)| {
            let usage = broker.resources.unwrap_or_default();
            let score =
                topic_load(broker) * 0.3 + usage.cpu_percent * 0.35 + usage.memory_percent * 0.35;
            (*id, score as usize)
        })
        .collect()
}

/// Adaptive weighted load ranking (smart strategy)
/// Automatically detects which resources are under pressure and prioritizes them
///
/// Algorithm:
/// 1. Normalize all metrics against cluster max values
/// 2. For each broker, find the highest utilization metric (bottleneck)
/// 3. Prioritize that bottleneck in scoring
///
/// This adapts to workload patterns:
/// - CPU-bound workloads → prioritize CPU in scoring
/// - Throughput-heavy → prioritize bandwidth
/// - Connection-heavy → prioritize connection count
fn rankings_weighted_load(view: &ClusterView) -> Vec<(u64, usize)> {
    // Find max values for normalization
    let max_values = calculate_max_values(view);

    view.brokers
        .iter()
        .map(|(&broker_id, broker)| {
            // Utilization of each metric (0.0 to 1.0) against the busiest broker
            let usage = broker.resources.unwrap_or_default();
            let cpu_util = usage.cpu_percent / max_values.cpu;
            let mem_util = usage.memory_percent / max_values.memory;
            let disk_util = usage.disk_bytes_per_sec as f64 / max_values.disk_io;
            let net_util = usage.network_bytes_per_sec as f64 / max_values.network_io;
            let throughput_util = broker.traffic_cost() / max_values.throughput;
            let topic_util = topic_load(broker) / max_values.topic_load;

            // Find the bottleneck (highest utilization)
            let max_util = cpu_util
                .max(mem_util)
                .max(disk_util)
                .max(net_util)
                .max(throughput_util)
                .max(topic_util);

            // Adaptive scoring: Prioritize bottleneck resource
            // If a resource is >70% utilized, give it extra weight
            let score = if max_util > 0.7 {
                match max_util {
                    util if util == cpu_util => {
                        cpu_util * 0.5 + mem_util * 0.2 + throughput_util * 0.15 + topic_util * 0.15
                    }
                    util if util == mem_util => {
                        mem_util * 0.5 + cpu_util * 0.2 + throughput_util * 0.15 + topic_util * 0.15
                    }
                    util if util == throughput_util => {
                        throughput_util * 0.5 + net_util * 0.2 + cpu_util * 0.15 + mem_util * 0.15
                    }
                    util if util == net_util => {
                        net_util * 0.5 + throughput_util * 0.2 + cpu_util * 0.15 + mem_util * 0.15
                    }
                    _ => topic_util * 0.5 + cpu_util * 0.2 + mem_util * 0.2 + throughput_util * 0.1,
                }
            } else {
                topic_util * 0.25
                    + cpu_util * 0.25
                    + mem_util * 0.25
                    + throughput_util * 0.15
                    + net_util * 0.1
            };

            (broker_id, (score * 100.0) as usize)
        })
        .collect()
}

/// Maximum values across all brokers for normalization
struct MaxValues {
    cpu: f64,
    memory: f64,
    disk_io: f64,
    network_io: f64,
    throughput: f64,
    topic_load: f64, // Weighted topic load (not just count)
}

/// Never below 1.0, so dividing by them is safe.
fn calculate_max_values(view: &ClusterView) -> MaxValues {
    let mut max = MaxValues {
        cpu: 1.0,
        memory: 1.0,
        disk_io: 1.0,
        network_io: 1.0,
        throughput: 1.0,
        topic_load: 1.0,
    };

    for broker in view.brokers.values() {
        let usage = broker.resources.unwrap_or_default();
        max.cpu = max.cpu.max(usage.cpu_percent);
        max.memory = max.memory.max(usage.memory_percent);
        max.disk_io = max.disk_io.max(usage.disk_bytes_per_sec as f64);
        max.network_io = max.network_io.max(usage.network_bytes_per_sec as f64);
        max.throughput = max.throughput.max(broker.traffic_cost());
        max.topic_load = max.topic_load.max(topic_load(broker));
    }

    max
}

#[cfg(test)]
#[path = "rankings_test.rs"]
mod tests;
