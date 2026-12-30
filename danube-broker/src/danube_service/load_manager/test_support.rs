//! A cluster in memory for the load manager tests.

use std::time::Duration;

use danube_core::metadata::{MemoryStore, MetaOptions, MetadataStore};
use serde_json::{json, Value};

use super::config::LoadManagerConfig;
use super::view::{BrokerView, ClusterView, TopicView};
use super::LoadManager;
use crate::danube_service::load_report::{LoadReport, TopicLoad, Traffic};
use crate::danube_service::resource_monitor::ResourceUsage;
use crate::metadata_storage::MetadataStorage;
use crate::resources::cluster::{
    marker_from_broker, marker_is_pending_move, ClusterResources, DesiredState,
};
use crate::resources::BASE_UNASSIGNED_PATH;

pub(super) struct TestCluster {
    pub(super) store: MetadataStorage,
    /// The load manager of broker 1.
    pub(super) lm: LoadManager,
}

impl TestCluster {
    pub(super) async fn new(brokers: &[u64]) -> Self {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let cluster = Self {
            lm: LoadManager::new(1, store.clone(), LoadManagerConfig::default()),
            store,
        };
        for id in brokers {
            cluster.register(*id).await;
        }
        cluster
    }

    pub(super) async fn register(&self, broker_id: u64) {
        let info = json!({"broker_url": format!("http://b{broker_id}")});
        self.put(&format!("/cluster/register/{broker_id}"), info)
            .await;
    }

    pub(super) async fn unregister(&self, broker_id: u64) {
        let key = format!("/cluster/register/{broker_id}");
        self.store.delete(&key).await.unwrap();
    }

    pub(super) async fn drain(&self, broker_id: u64) {
        ClusterResources::new(self.store.clone(), None)
            .set_desired_state(&broker_id.to_string(), DesiredState::Drained, "test")
            .await
            .unwrap();
    }

    pub(super) async fn assign(&self, broker_id: u64, topic: &str) {
        self.put(&format!("/cluster/brokers/{broker_id}{topic}"), Value::Null)
            .await;
    }

    /// Assign `/default/{prefix}-0`, `/default/{prefix}-1`, ...
    pub(super) async fn assign_many(&self, broker_id: u64, prefix: &str, count: usize) {
        for i in 0..count {
            self.assign(broker_id, &format!("/default/{prefix}-{i}"))
                .await;
        }
    }

    pub(super) fn report(&self, report: LoadReport) {
        let value = serde_json::to_vec(&report).unwrap();
        self.lm.store_load_report(report.broker_id, Some(&value));
    }

    /// Queue a topic with this marker and return the marker key.
    pub(super) async fn queue(&self, topic: &str, marker: Value) -> String {
        let key = format!("{BASE_UNASSIGNED_PATH}{topic}");
        self.put(&key, marker).await;
        key
    }

    pub(super) async fn put(&self, key: &str, value: Value) {
        self.store.put(key, value, MetaOptions::None).await.unwrap();
    }

    pub(super) async fn get(&self, key: &str) -> Option<Value> {
        self.store.get(key, MetaOptions::None).await.unwrap()
    }

    pub(super) async fn topic_count(&self, broker_id: u64) -> usize {
        self.lm.view().await.unwrap().brokers[&broker_id]
            .topics
            .len()
    }

    /// These brokers are alive and their topics have no traffic.
    pub(super) fn report_idle(&self, brokers: &[u64]) {
        for id in brokers {
            self.report(load_report(*id, 0.0, 0.0, vec![]));
        }
    }

    /// Play the brokers and the leader: seal moving topics, then assign them.
    pub(super) fn spawn_handovers(&self) {
        let (store, lm) = (self.store.clone(), self.lm.clone());
        tokio::spawn(async move {
            let cluster = ClusterResources::new(store.clone(), None);
            loop {
                for key in store.get_childrens(BASE_UNASSIGNED_PATH).await.unwrap() {
                    let topic = key.strip_prefix(BASE_UNASSIGNED_PATH).unwrap();
                    let Some(marker) = cluster.get_unassigned_marker(topic).await else {
                        continue;
                    };
                    if lm.topic_owner(topic).await.is_none() && marker_is_pending_move(&marker) {
                        let from = marker_from_broker(&marker).unwrap();
                        cluster.mark_topic_unload_ready(topic, from).await.unwrap();
                    }
                    lm.try_assign_marker(&key).await.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
    }
}

/// A broker that reports, with topics of these costs, named `/default/{prefix}-{i}`.
pub(super) fn broker_with(prefix: &str, costs: &[f64]) -> BrokerView {
    let topics = costs.iter().enumerate().map(|(i, cost)| TopicView {
        name: format!("/default/{prefix}-{i}"),
        cost: *cost,
    });
    BrokerView {
        topics: topics.collect(),
        resources: Some(ResourceUsage::default()),
        reporting: true,
        ..Default::default()
    }
}

/// Brokers 1, 2, ...
pub(super) fn cluster_of(brokers: Vec<BrokerView>) -> ClusterView {
    ClusterView {
        brokers: (1..).zip(brokers).collect(),
    }
}

/// A topic that receives this many megabytes per second.
pub(super) fn topic_load(name: &str, mb_in: f64) -> TopicLoad {
    TopicLoad {
        topic_name: name.to_string(),
        traffic: Traffic {
            bytes_in: mb_in * 1_000_000.0,
            ..Default::default()
        },
    }
}

pub(super) fn load_report(
    broker_id: u64,
    cpu_percent: f64,
    memory_percent: f64,
    top_topics: Vec<TopicLoad>,
) -> LoadReport {
    LoadReport {
        broker_id,
        resources: ResourceUsage {
            cpu_percent,
            memory_percent,
            ..Default::default()
        },
        top_topics,
        ..Default::default()
    }
}
