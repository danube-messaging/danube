//! Load score per broker, one function per assignment strategy. Pure functions over a view.

use super::config::AssignmentStrategy;
use super::view::ClusterView;
use crate::danube_service::load_report::{ResourceType, TopicLoad};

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

/// Calculate weighted topic load score
/// Combines topic count, throughput, connections, and backlog
fn calculate_weighted_topic_load(topics: &[TopicLoad]) -> f64 {
    if topics.is_empty() {
        return 0.0;
    }

    // Topic count baseline
    let count_score = topics.len() as f64 * 0.2;

    // Throughput score (MB/s)
    let throughput_score: f64 = topics.iter().map(|t| t.byte_rate_mbps).sum::<f64>() * 0.3;

    // Connection score (producers + consumers)
    let connection_score: f64 = topics
        .iter()
        .map(|t| (t.producer_count + t.consumer_count) as f64)
        .sum::<f64>()
        * 0.3;

    // Backlog penalty
    let backlog_score: f64 = topics
        .iter()
        .map(|t| t.backlog_messages as f64)
        .sum::<f64>()
        / 10_000.0
        * 0.2;

    count_score + throughput_score + connection_score + backlog_score
}

/// Balanced ranking algorithm (default)
/// Combines weighted topic load (30%) with system resources (70%)
/// - Topic load: count + throughput + connections + backlog
/// - System: CPU (35%) + Memory (35%)
///
/// When no system resource data is available (early cluster startup or no load reports),
/// falls back to topic-count-based scoring to ensure fair distribution.
fn rankings_composite(view: &ClusterView) -> Vec<(u64, usize)> {
    // First pass: check if ANY broker has CPU/memory data
    // If not, we fall back to topic-count-based scoring
    let has_resource_data = view.brokers.values().any(|broker| {
        broker.resources.iter().any(|sys| {
            matches!(sys.resource, ResourceType::CPU | ResourceType::Memory) && sys.usage > 0.0
        })
    });

    view.brokers
        .iter()
        .map(|(&broker_id, broker)| {
            if !has_resource_data {
                // No system resource data available (early startup, no load reports yet)
                // Fall back to pure topic count for fair distribution
                // This ensures topics are evenly distributed before load reports arrive
                (broker_id, broker.topics.len())
            } else {
                // Normal balanced scoring with system resources
                // Weighted topic load (not just count!)
                let topic_load = calculate_weighted_topic_load(&broker.topics) * 0.3;

                let mut cpu_load = 0.0;
                let mut memory_load = 0.0;

                for system_load in &broker.resources {
                    match system_load.resource {
                        ResourceType::CPU => cpu_load = system_load.usage * 0.35,
                        ResourceType::Memory => memory_load = system_load.usage * 0.35,
                        ResourceType::DiskIO | ResourceType::NetworkIO => {
                            // Reserved for weighted_load strategy
                        }
                    }
                }

                let total_load = (topic_load + cpu_load + memory_load) as usize;
                (broker_id, total_load)
            }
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
            // Calculate utilization for each metric (0.0 to 1.0)
            let mut cpu_util = 0.0;
            let mut mem_util = 0.0;
            let mut disk_util = 0.0;
            let mut net_util = 0.0;

            for sys_load in &broker.resources {
                match sys_load.resource {
                    ResourceType::CPU => {
                        cpu_util = if max_values.cpu > 0.0 {
                            sys_load.usage / max_values.cpu
                        } else {
                            0.0
                        };
                    }
                    ResourceType::Memory => {
                        mem_util = if max_values.memory > 0.0 {
                            sys_load.usage / max_values.memory
                        } else {
                            0.0
                        };
                    }
                    ResourceType::DiskIO => {
                        disk_util = if max_values.disk_io > 0.0 {
                            sys_load.usage / max_values.disk_io
                        } else {
                            0.0
                        };
                    }
                    ResourceType::NetworkIO => {
                        net_util = if max_values.network_io > 0.0 {
                            sys_load.usage / max_values.network_io
                        } else {
                            0.0
                        };
                    }
                }
            }

            // Throughput utilization
            let throughput_util = if max_values.throughput > 0.0 {
                broker.throughput_mbps() / max_values.throughput
            } else {
                0.0
            };

            // Weighted topic load utilization
            let topic_load = calculate_weighted_topic_load(&broker.topics);
            let topic_util = if max_values.topic_load > 0.0 {
                topic_load / max_values.topic_load
            } else {
                0.0
            };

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

/// Calculate maximum values across all brokers for normalization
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
        // Extract system metrics
        for sys_load in &broker.resources {
            match sys_load.resource {
                ResourceType::CPU => max.cpu = max.cpu.max(sys_load.usage),
                ResourceType::Memory => max.memory = max.memory.max(sys_load.usage),
                ResourceType::DiskIO => max.disk_io = max.disk_io.max(sys_load.usage),
                ResourceType::NetworkIO => max.network_io = max.network_io.max(sys_load.usage),
            }
        }

        // Aggregate metrics
        max.throughput = max.throughput.max(broker.throughput_mbps());

        // Weighted topic load
        let topic_load = calculate_weighted_topic_load(&broker.topics);
        max.topic_load = max.topic_load.max(topic_load);
    }

    max
}

#[cfg(test)]
#[path = "rankings_test.rs"]
mod tests;
