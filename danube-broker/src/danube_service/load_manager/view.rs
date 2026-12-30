//! The cluster as the load manager sees it, built from metadata for each decision.
//!
//! Which brokers exist, whether they accept topics and which topics they own come from
//! Raft. Load reports only add numbers, so an old report or a dead broker can never
//! change who owns what.

use std::collections::{BTreeMap, HashMap};

use danube_core::metadata::{KeyValueVersion, MetadataStore};

use super::LoadManager;
use crate::danube_service::{
    load_report::{LoadReport, TopicLoad, Traffic},
    resource_monitor::ResourceUsage,
};
use crate::resources::cluster::{broker_and_topic_of_assignment, broker_of_state_key, BrokerState};
use crate::resources::BASE_BROKER_PATH;

#[derive(Debug, Clone, Default)]
pub(crate) struct ClusterView {
    /// Every registered broker, by id.
    pub(crate) brokers: BTreeMap<u64, BrokerView>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct BrokerView {
    pub(crate) state: BrokerState,
    /// The topics assigned to this broker. Without a report yet, their traffic is zero.
    pub(crate) topics: Vec<TopicLoad>,
    /// CPU, memory, disk and network from the last load report. `None` without one.
    pub(crate) resources: Option<ResourceUsage>,
}

impl BrokerView {
    /// The cost of the traffic of all its topics.
    pub(crate) fn traffic_cost(&self) -> f64 {
        self.topics.iter().map(|t| t.traffic.cost()).sum()
    }
}

impl ClusterView {
    pub(super) fn build(
        registered: &[u64],
        broker_entries: &[KeyValueVersion],
        reports: &HashMap<u64, LoadReport>,
    ) -> Self {
        let mut brokers: BTreeMap<u64, BrokerView> = registered
            .iter()
            .map(|id| {
                let broker = BrokerView {
                    resources: reports.get(id).map(|r| r.resources),
                    ..Default::default()
                };
                (*id, broker)
            })
            .collect();
        let topic_loads = TopicLoads::new(reports);

        for entry in broker_entries {
            if let Some(id) = broker_of_state_key(&entry.key) {
                let id = id.parse::<u64>().ok();
                if let Some(broker) = id.and_then(|id| brokers.get_mut(&id)) {
                    broker.state = serde_json::from_slice(&entry.value).unwrap_or_default();
                }
            } else if let Some((id, topic)) = broker_and_topic_of_assignment(&entry.key) {
                let Ok(id) = id.parse::<u64>() else { continue };
                if let Some(broker) = brokers.get_mut(&id) {
                    broker.topics.push(topic_loads.of(topic, id));
                }
            }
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

    pub(crate) fn is_active(&self, broker_id: u64) -> bool {
        self.brokers
            .get(&broker_id)
            .map_or(false, |b| b.state.accepts_topics())
    }

    pub(crate) fn is_registered(&self, broker_id: u64) -> bool {
        self.brokers.contains_key(&broker_id)
    }

    pub(crate) fn topic_count(&self, broker_id: u64) -> usize {
        self.brokers.get(&broker_id).map_or(0, |b| b.topics.len())
    }

    pub(crate) fn topic_names(&self) -> impl Iterator<Item = &str> {
        self.brokers
            .values()
            .flat_map(|b| b.topics.iter().map(|t| t.topic_name.as_str()))
    }
}

/// The traffic of each topic, from all reports.
struct TopicLoads<'a> {
    reports: &'a HashMap<u64, LoadReport>,
    /// The topics that reports name, with the broker that named them.
    named: HashMap<&'a str, Vec<(u64, Traffic)>>,
}

impl<'a> TopicLoads<'a> {
    fn new(reports: &'a HashMap<u64, LoadReport>) -> Self {
        let mut named: HashMap<&str, Vec<(u64, Traffic)>> = HashMap::new();
        for (broker_id, report) in reports {
            for topic in &report.top_topics {
                let brokers = named.entry(topic.topic_name.as_str()).or_default();
                brokers.push((*broker_id, topic.traffic));
            }
        }
        Self { reports, named }
    }

    /// The first of these that is known:
    /// 1. what the owner says about the topic,
    /// 2. what another broker says: the topic just moved and the owner has not reported yet,
    /// 3. the average of the topics the owner does not name.
    fn of(&self, topic: &str, owner: u64) -> TopicLoad {
        let named = self.named.get(topic).map(Vec::as_slice).unwrap_or_default();
        let traffic = named
            .iter()
            .find(|(broker_id, _)| *broker_id == owner)
            .or_else(|| named.first())
            .map(|(_, traffic)| *traffic)
            .or_else(|| Some(self.reports.get(&owner)?.other_topics.average()))
            .unwrap_or_default();
        TopicLoad {
            topic_name: topic.to_string(),
            traffic,
        }
    }
}

impl LoadManager {
    /// The cluster now, from this broker's replica of the metadata.
    pub(crate) async fn view(&self) -> anyhow::Result<ClusterView> {
        let registered = self.registered_brokers().await?;
        let broker_entries = self.meta_store.get_bulk(BASE_BROKER_PATH).await?;
        let reports = self.reports.read().expect("load reports lock");
        Ok(ClusterView::build(&registered, &broker_entries, &reports))
    }
}

#[cfg(test)]
#[path = "view_test.rs"]
mod tests;
