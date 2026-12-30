//! What each broker tells the leader about its load, at `/cluster/load/{broker_id}`.
//!
//! A report names only the most expensive topics and sums up the rest, so its size does
//! not grow with the number of topics. Which topics a broker owns is not here: the leader
//! reads that from the assignments.

mod topic_rates;

use std::time::{Instant, SystemTime};

use serde::{Deserialize, Serialize};

use super::resource_monitor::{ResourceMonitor, ResourceUsage};
use crate::topic_traffic::TrafficTotals;
use topic_rates::TopicRates;

/// How many topics a report names.
const MAX_NAMED_TOPICS: usize = 50;
/// Handling one message costs about as much as moving this many bytes.
const MESSAGE_COST_BYTES: f64 = 1_000.0;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct LoadReport {
    pub(crate) broker_id: u64,
    /// Unix time in seconds.
    pub(crate) timestamp: u64,
    pub(crate) resources: ResourceUsage,
    /// The most expensive topics, the first one costs the most. Idle topics are not named.
    pub(crate) top_topics: Vec<TopicLoad>,
    pub(crate) other_topics: OtherTopics,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct TopicLoad {
    pub(crate) topic_name: String,
    #[serde(flatten)]
    pub(crate) traffic: Traffic,
}

/// The topics a report does not name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct OtherTopics {
    pub(crate) count: usize,
    /// All of them together.
    pub(crate) traffic: Traffic,
}

impl OtherTopics {
    /// What one of these topics carries on average.
    pub(crate) fn average(&self) -> Traffic {
        let count = self.count.max(1) as f64;
        Traffic {
            bytes_in: self.traffic.bytes_in / count,
            bytes_out: self.traffic.bytes_out / count,
            messages: self.traffic.messages / count,
        }
    }
}

/// Traffic per second, smoothed over about a minute.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Traffic {
    /// Published by producers.
    pub(crate) bytes_in: f64,
    /// Sent to consumers. Every subscription adds to it.
    pub(crate) bytes_out: f64,
    /// Published plus delivered.
    pub(crate) messages: f64,
}

impl Traffic {
    /// The load of this traffic on a broker. 1.0 is about 1 MB/s of large messages.
    pub(crate) fn cost(&self) -> f64 {
        (self.bytes_in + self.bytes_out + self.messages * MESSAGE_COST_BYTES) / 1_000_000.0
    }

    /// Whole numbers keep the reports short.
    fn rounded(self) -> Self {
        Self {
            bytes_in: self.bytes_in.round(),
            bytes_out: self.bytes_out.round(),
            messages: self.messages.round(),
        }
    }
}

impl std::iter::Sum for Traffic {
    fn sum<I: Iterator<Item = Self>>(traffic: I) -> Self {
        traffic.fold(Self::default(), |sum, t| Self {
            bytes_in: sum.bytes_in + t.bytes_in,
            bytes_out: sum.bytes_out + t.bytes_out,
            messages: sum.messages + t.messages,
        })
    }
}

/// Creates the reports of this broker. Keeps the previous counters to compute rates.
pub(crate) struct LoadReporter {
    broker_id: u64,
    resources: ResourceMonitor,
    topics: TopicRates,
}

impl LoadReporter {
    pub(crate) fn new(broker_id: u64) -> Self {
        Self {
            broker_id,
            resources: ResourceMonitor::new(),
            topics: TopicRates::new(Instant::now()),
        }
    }

    /// Everything since the previous report. `topics` returns the counters of the loaded
    /// topics. Takes a second when the previous report was just made.
    pub(crate) async fn report(
        &mut self,
        topics: impl FnOnce() -> Vec<(String, TrafficTotals)>,
    ) -> LoadReport {
        let resources = self.resources.sample().await;
        let loads = self.topics.update(topics(), Instant::now());
        let (top_topics, other_topics) = split_top(loads);
        LoadReport {
            broker_id: self.broker_id,
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0, |since| since.as_secs()),
            resources,
            top_topics,
            other_topics,
        }
    }
}

/// Name the most expensive topics and sum up the others.
fn split_top(mut loads: Vec<TopicLoad>) -> (Vec<TopicLoad>, OtherTopics) {
    loads.sort_by(|a, b| b.traffic.cost().total_cmp(&a.traffic.cost()));
    let busy = loads.partition_point(|t| t.traffic.rounded().cost() > 0.0);
    let others = loads.split_off(busy.min(MAX_NAMED_TOPICS));
    for topic in &mut loads {
        topic.traffic = topic.traffic.rounded();
    }
    let other_topics = OtherTopics {
        count: others.len(),
        traffic: others.iter().map(|t| t.traffic).sum::<Traffic>().rounded(),
    };
    (loads, other_topics)
}

#[cfg(test)]
#[path = "load_report_test.rs"]
mod tests;
