//! A cluster in memory for the load manager tests.

use std::time::Duration;

use danube_core::metadata::{MemoryStore, MetaOptions, MetadataStore};
use serde_json::{json, Value};

use super::config::{AssignmentStrategy, LoadManagerConfig};
use super::LoadManager;
use crate::danube_service::load_report::{LoadReport, ResourceType, SystemLoad, TopicLoad};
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
        Self::with_strategy(brokers, AssignmentStrategy::Fair).await
    }

    pub(super) async fn with_strategy(brokers: &[u64], strategy: AssignmentStrategy) -> Self {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let config = LoadManagerConfig {
            assignment_strategy: strategy,
            ..Default::default()
        };
        let cluster = Self {
            lm: LoadManager::new(1, store.clone(), config),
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
        self.lm.view().await.unwrap().topic_count(broker_id)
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

pub(super) fn topic_load(name: &str, mbps: f64) -> TopicLoad {
    TopicLoad {
        byte_rate: (mbps * 1_000_000.0) as u64,
        byte_rate_mbps: mbps,
        ..TopicLoad::unknown(name)
    }
}

pub(super) fn load_report(
    broker_id: u64,
    cpu: f64,
    memory: f64,
    topics: Vec<TopicLoad>,
) -> LoadReport {
    let usage = |resource, usage| SystemLoad { resource, usage };
    LoadReport {
        resources_usage: vec![
            usage(ResourceType::CPU, cpu),
            usage(ResourceType::Memory, memory),
        ],
        topics,
        total_throughput_mbps: 0.0,
        total_message_rate: 0,
        total_lag_messages: 0,
        timestamp: 0,
        broker_id,
    }
}
