//! The cluster as the load manager sees it, built from metadata for each decision.
//!
//! Which brokers exist, whether they accept topics and which topics they own come from
//! Raft. Load reports only add numbers, so an old report or a dead broker can never
//! change who owns what.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use danube_core::metadata::{KeyValueVersion, MetadataStore};
use tokio::time::Instant;

use super::config::LOAD_REPORT_INTERVAL;
use super::LoadManager;
use crate::danube_service::{load_report::LoadReport, resource_monitor::ResourceUsage};
use crate::resources::cluster::{broker_and_topic_of_assignment, broker_of_state_key, BrokerState};
use crate::resources::BASE_BROKER_PATH;

/// What a topic costs without any traffic, in the unit of `Traffic::cost`. Small next to
/// real traffic, but it evens out the number of topics when they are idle.
pub(crate) const IDLE_TOPIC_COST: f64 = 0.01;

/// Above these, a broker should give load away.
const MAX_CPU_PERCENT: f64 = 80.0;
const MAX_MEMORY_PERCENT: f64 = 85.0;

/// A load report and when it arrived here.
#[derive(Debug, Clone)]
pub(super) struct ReceivedReport {
    pub(super) report: LoadReport,
    /// `None` when it was already stored before this broker started: its age is unknown.
    pub(super) at: Option<Instant>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ClusterView {
    /// Every registered broker, by id.
    pub(crate) brokers: BTreeMap<u64, BrokerView>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct BrokerView {
    pub(crate) state: BrokerState,
    /// The topics assigned to this broker.
    pub(crate) topics: Vec<TopicView>,
    /// From the last load report. `None` without one.
    pub(crate) resources: Option<ResourceUsage>,
    /// The broker reported lately. The load of a silent broker is a guess.
    pub(crate) reporting: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TopicView {
    pub(crate) name: String,
    /// Traffic plus [`IDLE_TOPIC_COST`].
    pub(crate) cost: f64,
}

impl BrokerView {
    /// The cost of all its topics.
    pub(crate) fn cost(&self) -> f64 {
        self.topics.iter().map(|t| t.cost).sum()
    }

    /// CPU or memory compared with the safety limit. Above 1.0 the broker is overloaded.
    pub(crate) fn pressure(&self) -> f64 {
        self.resources.map_or(0.0, |usage| {
            (usage.cpu_percent / MAX_CPU_PERCENT).max(usage.memory_percent / MAX_MEMORY_PERCENT)
        })
    }
}

impl ClusterView {
    /// `max_age` is how old the report of a broker may be before the broker is silent.
    pub(super) fn build(
        registered: &[u64],
        broker_entries: &[KeyValueVersion],
        reports: &HashMap<u64, ReceivedReport>,
        max_age: Duration,
    ) -> Self {
        let mut brokers: BTreeMap<u64, BrokerView> = registered
            .iter()
            .map(|id| {
                let received = reports.get(id);
                let broker = BrokerView {
                    resources: received.map(|r| r.report.resources),
                    reporting: received
                        .and_then(|r| r.at)
                        .map_or(false, |at| at.elapsed() < max_age),
                    ..Default::default()
                };
                (*id, broker)
            })
            .collect();

        let mut assigned: HashMap<u64, Vec<&str>> = HashMap::new();
        for entry in broker_entries {
            if let Some(id) = broker_of_state_key(&entry.key) {
                let id = id.parse::<u64>().ok();
                if let Some(broker) = id.and_then(|id| brokers.get_mut(&id)) {
                    broker.state = serde_json::from_slice(&entry.value).unwrap_or_default();
                }
            } else if let Some((id, topic)) = broker_and_topic_of_assignment(&entry.key) {
                if let Ok(id) = id.parse::<u64>() {
                    assigned.entry(id).or_default().push(topic);
                }
            }
        }

        let costs = TopicCosts::new(reports);
        for (id, broker) in &mut brokers {
            let topics = assigned.remove(id).unwrap_or_default();
            broker.topics = costs.of_broker(*id, &topics);
        }
        Self { brokers }
    }

    /// Brokers that topics may be placed on, in id order.
    pub(crate) fn active_brokers(&self) -> Vec<u64> {
        self.brokers
            .iter()
            .filter(|(_, b)| b.state.accepts_topics())
            .map(|(id, _)| *id)
            .collect()
    }

    /// Active brokers that have not reported lately.
    pub(crate) fn silent_brokers(&self) -> Vec<u64> {
        self.brokers
            .iter()
            .filter(|(_, b)| b.state.accepts_topics() && !b.reporting)
            .map(|(id, _)| *id)
            .collect()
    }

    pub(crate) fn is_active(&self, broker_id: u64) -> bool {
        self.brokers
            .get(&broker_id)
            .map_or(false, |b| b.state.accepts_topics())
    }

    pub(crate) fn is_registered(&self, broker_id: u64) -> bool {
        self.brokers.contains_key(&broker_id)
    }

    pub(crate) fn topic_names(&self) -> impl Iterator<Item = &str> {
        self.brokers
            .values()
            .flat_map(|b| b.topics.iter().map(|t| t.name.as_str()))
    }
}

/// What each topic costs, from all reports.
struct TopicCosts<'a> {
    reports: &'a HashMap<u64, ReceivedReport>,
    /// The topics that reports name, with the broker that named them.
    named: HashMap<&'a str, Vec<(u64, f64)>>,
    /// The average of all reported topics.
    average: f64,
}

impl<'a> TopicCosts<'a> {
    fn new(reports: &'a HashMap<u64, ReceivedReport>) -> Self {
        let mut named: HashMap<&str, Vec<(u64, f64)>> = HashMap::new();
        let (mut cost, mut count) = (0.0, 0);
        for (broker_id, received) in reports {
            let report = &received.report;
            for topic in &report.top_topics {
                let brokers = named.entry(topic.topic_name.as_str()).or_default();
                brokers.push((*broker_id, topic.traffic.cost()));
                cost += topic.traffic.cost();
            }
            cost += report.other_topics.traffic.cost();
            count += report.top_topics.len() + report.other_topics.count;
        }
        Self {
            reports,
            named,
            average: cost / count.max(1) as f64,
        }
    }

    fn of_broker(&self, broker_id: u64, topics: &[&str]) -> Vec<TopicView> {
        let named: Vec<Option<f64>> = topics.iter().map(|t| self.named(t, broker_id)).collect();
        let unnamed = named.iter().filter(|cost| cost.is_none()).count();
        let unnamed_cost = self.unnamed(broker_id, unnamed);
        topics
            .iter()
            .zip(named)
            .map(|(name, cost)| TopicView {
                name: name.to_string(),
                cost: cost.unwrap_or(unnamed_cost) + IDLE_TOPIC_COST,
            })
            .collect()
    }

    /// What the owner says about the topic. Right after a move the owner has not reported
    /// it yet, so the number of the previous owner is used until then.
    fn named(&self, topic: &str, owner: u64) -> Option<f64> {
        let named = self.named.get(topic)?;
        named
            .iter()
            .find(|(broker_id, _)| *broker_id == owner)
            .or_else(|| named.first())
            .map(|(_, cost)| *cost)
    }

    /// The average cost of the `count` topics of this broker that no report names. The
    /// report sums up most of them. The others are new: each one counts as an average
    /// topic of the cluster, so a burst of new topics does not land on one broker.
    fn unnamed(&self, broker_id: u64, count: usize) -> f64 {
        let (reported, reported_cost) = self.reports.get(&broker_id).map_or((0, 0.0), |r| {
            let others = &r.report.other_topics;
            (others.count, others.traffic.cost())
        });
        let known = count.min(reported);
        let known_cost = known as f64 * reported_cost / reported.max(1) as f64;
        let new_cost = (count - known) as f64 * self.average;
        (known_cost + new_cost) / count.max(1) as f64
    }
}

impl LoadManager {
    /// The cluster now, from this broker's replica of the metadata.
    pub(crate) async fn view(&self) -> anyhow::Result<ClusterView> {
        let registered = self.registered_brokers().await?;
        let broker_entries = self.meta_store.get_bulk(BASE_BROKER_PATH).await?;
        // Three missed reports, plus some time for the last one to arrive.
        let max_age = LOAD_REPORT_INTERVAL * 3 + Duration::from_secs(5);
        let reports = self.reports.read().expect("load reports lock");
        Ok(ClusterView::build(
            &registered,
            &broker_entries,
            &reports,
            max_age,
        ))
    }
}

#[cfg(test)]
#[path = "view_test.rs"]
mod tests;
