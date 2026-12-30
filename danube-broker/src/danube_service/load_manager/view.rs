//! The cluster as the load manager sees it, built from metadata for each decision.
//!
//! Which brokers exist, whether they accept topics and which topics they own come from
//! Raft. Load reports only add numbers, so an old report or a dead broker can never
//! change who owns what.

use std::collections::{BTreeMap, HashMap};

use danube_core::metadata::{KeyValueVersion, MetadataStore};

use super::LoadManager;
use crate::danube_service::load_report::{LoadReport, SystemLoad, TopicLoad};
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
    /// The topics assigned to this broker. Without a report yet, their load is zero.
    pub(crate) topics: Vec<TopicLoad>,
    /// CPU, memory, disk and network from the last load report. Empty without one.
    pub(crate) resources: Vec<SystemLoad>,
}

impl BrokerView {
    pub(crate) fn throughput_mbps(&self) -> f64 {
        self.topics.iter().map(|t| t.byte_rate_mbps).sum()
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
                let resources = reports
                    .get(id)
                    .map(|r| r.resources_usage.clone())
                    .unwrap_or_default();
                let broker = BrokerView {
                    resources,
                    ..Default::default()
                };
                (*id, broker)
            })
            .collect();
        let topic_loads = TopicLoads::new(reports);

        for entry in broker_entries {
            if let Some(id) = broker_of_state_key(&entry.key) {
                if let Some(broker) = registered_broker(&mut brokers, id) {
                    broker.state = serde_json::from_slice(&entry.value).unwrap_or_default();
                }
            } else if let Some((id, topic)) = broker_and_topic_of_assignment(&entry.key) {
                if let Some(broker) = registered_broker(&mut brokers, id) {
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

fn registered_broker<'a>(
    brokers: &'a mut BTreeMap<u64, BrokerView>,
    id: &str,
) -> Option<&'a mut BrokerView> {
    brokers.get_mut(&id.parse::<u64>().ok()?)
}

/// Topic loads from all reports. The owner's numbers win. Right after a move the new
/// owner has not reported yet, so the previous owner's numbers are used until it does.
struct TopicLoads<'a>(HashMap<&'a str, Vec<(u64, &'a TopicLoad)>>);

impl<'a> TopicLoads<'a> {
    fn new(reports: &'a HashMap<u64, LoadReport>) -> Self {
        let mut loads: HashMap<&str, Vec<(u64, &TopicLoad)>> = HashMap::new();
        for (broker_id, report) in reports {
            for topic in &report.topics {
                loads
                    .entry(topic.topic_name.as_str())
                    .or_default()
                    .push((*broker_id, topic));
            }
        }
        Self(loads)
    }

    fn of(&self, topic: &str, owner: &str) -> TopicLoad {
        let reported = self.0.get(topic).map(Vec::as_slice).unwrap_or_default();
        reported
            .iter()
            .find(|(broker_id, _)| broker_id.to_string() == owner)
            .or_else(|| reported.first())
            .map(|(_, load)| (*load).clone())
            .unwrap_or_else(|| TopicLoad::unknown(topic))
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
