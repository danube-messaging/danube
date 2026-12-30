use super::*;
use crate::cli::up::BrokerMode;
use crate::resources::{cluster::DesiredState, Resources};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::{MemoryStore, MetaOptions};
use danube_persistent_storage::{wal::WalConfig, StorageFactory, StorageFactoryConfig};
use serde_json::Value;

struct TestBroker {
    watcher: AssignmentWatcher,
    _wal: tempfile::TempDir,
}

/// Broker 1, with nothing loaded and no events delivered.
async fn broker() -> TestBroker {
    let wal = tempfile::tempdir().unwrap();
    let mem = MemoryStore::new().await.unwrap();
    let store = MetadataStorage::InMemory(mem.clone());
    let config = WalConfig {
        dir: Some(wal.path().join("wal")),
        ..Default::default()
    };
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(config, "/danube", None),
        Arc::new(mem),
    );
    let resources = Resources::new(store.clone(), None, Vec::new());
    let service = BrokerService::new(1, BrokerMode::Cluster, resources, factory, true, None, 10);
    TestBroker {
        watcher: AssignmentWatcher {
            meta_store: store,
            broker_service: Arc::new(service),
            broker_id: 1,
        },
        _wal: wal,
    }
}

impl TestBroker {
    async fn create_and_assign(&self, topic: &str) {
        self.create(topic, ConfigDispatchStrategy::NonReliable)
            .await;
    }

    async fn create(&self, topic: &str, strategy: ConfigDispatchStrategy) {
        let topics = &self.watcher.broker_service.resources.topic;
        topics.add_topic_delivery(topic, strategy).await.unwrap();
        let key = format!("/cluster/brokers/1{topic}");
        self.watcher
            .meta_store
            .put(&key, Value::Null, MetaOptions::None)
            .await
            .unwrap();
    }

    /// What the leader does to move a topic away.
    async fn start_move(&self, topic: &str) {
        let cluster = &self.watcher.broker_service.resources.cluster;
        cluster.mark_topic_for_unload(topic, 1).await.unwrap();
        cluster.schedule_topic_deletion("1", topic).await.unwrap();
    }

    async fn is_sealed(&self, topic: &str) -> bool {
        let key = format!("/danube/storage/topics{topic}/state");
        let state = self.watcher.meta_store.get(&key, MetaOptions::None).await;
        state.unwrap().is_some_and(|s| s["sealed"] == true)
    }

    fn loaded(&self) -> Vec<String> {
        self.watcher.broker_service.get_topics()
    }

    async fn marker(&self, topic: &str) -> Option<Value> {
        let cluster = &self.watcher.broker_service.resources.cluster;
        cluster.get_unassigned_marker(topic).await
    }
}

#[tokio::test]
async fn resync_loads_a_topic_whose_event_was_lost() {
    let b = broker().await;
    b.create_and_assign("/default/a").await;
    assert!(b.loaded().is_empty());

    b.watcher.resync().await;

    assert_eq!(b.loaded(), ["/default/a"]);
}

/// A lost delete used to leave the topic waiting for this broker until it restarted.
#[tokio::test]
async fn resync_hands_over_a_topic_whose_unload_event_was_lost() {
    let b = broker().await;
    b.create_and_assign("/default/a").await;
    b.watcher.resync().await;
    b.start_move("/default/a").await;

    b.watcher.resync().await;

    assert!(b.loaded().is_empty());
    assert_eq!(b.marker("/default/a").await.unwrap()["ready"], true);
}

/// The topic failed over while this broker was paused: another broker may own it, so it
/// is released without touching the metadata.
#[tokio::test]
async fn resync_releases_a_topic_that_failed_over() {
    let b = broker().await;
    b.create_and_assign("/default/a").await;
    b.watcher.resync().await;
    let cluster = &b.watcher.broker_service.resources.cluster;
    cluster
        .schedule_topic_deletion("1", "/default/a")
        .await
        .unwrap();

    b.watcher.resync().await;

    assert!(b.loaded().is_empty());
    assert_eq!(b.marker("/default/a").await, None);
}

#[tokio::test]
async fn resync_changes_nothing_when_all_is_well() {
    let b = broker().await;
    b.create_and_assign("/default/a").await;
    b.watcher.resync().await;
    b.watcher.resync().await;
    assert_eq!(b.loaded(), ["/default/a"]);
    assert_eq!(b.marker("/default/a").await, None);
}

#[tokio::test]
async fn a_drained_broker_sends_new_topics_back() {
    let b = broker().await;
    let cluster = &b.watcher.broker_service.resources.cluster;
    cluster
        .set_desired_state("1", DesiredState::Drained, "admin_unload")
        .await
        .unwrap();
    b.create_and_assign("/default/a").await;

    b.watcher.resync().await;

    assert!(b.loaded().is_empty());
    assert_eq!(cluster.get_broker_for_topic("/default/a").await, None);
    let marker = b.marker("/default/a").await.unwrap();
    assert_eq!(marker["reason"], "drain_redirect");
}

/// The topic was unloaded, but writing `ready` failed. The leader used to wait until this
/// broker restarted.
#[tokio::test]
async fn resync_finishes_a_hand_over_that_was_cut_short() {
    let b = broker().await;
    b.create("/default/a", ConfigDispatchStrategy::Reliable)
        .await;
    b.watcher.resync().await;
    let manager = &b.watcher.broker_service.topic_manager;
    b.start_move("/default/a").await;
    manager.unload_topic("/default/a").await.unwrap();
    // Undo only the last step.
    let mut marker = b.marker("/default/a").await.unwrap();
    marker["ready"] = Value::Bool(false);
    let key = "/cluster/unassigned/default/a";
    let store = &b.watcher.meta_store;
    store.put(key, marker, MetaOptions::None).await.unwrap();

    b.watcher.resync().await;

    assert_eq!(b.marker("/default/a").await.unwrap()["ready"], true);
    assert!(b.is_sealed("/default/a").await);
}

/// Loading it failed or was still to come when the topic was moved away.
#[tokio::test]
async fn a_topic_that_was_never_loaded_is_sealed_and_handed_over() {
    let b = broker().await;
    b.create("/default/a", ConfigDispatchStrategy::Reliable)
        .await;
    b.start_move("/default/a").await;

    b.watcher.topic_unassigned("/default/a").await;

    assert_eq!(b.marker("/default/a").await.unwrap()["ready"], true);
    assert!(b.is_sealed("/default/a").await);
}

/// The marker is written before the assignment is removed: nothing to do yet.
#[tokio::test]
async fn resync_leaves_a_move_that_is_just_starting() {
    let b = broker().await;
    b.create_and_assign("/default/a").await;
    b.watcher.resync().await;
    let cluster = &b.watcher.broker_service.resources.cluster;
    cluster
        .mark_topic_for_unload("/default/a", 1)
        .await
        .unwrap();

    b.watcher.resync().await;

    assert_eq!(b.loaded(), ["/default/a"]);
    assert_eq!(b.marker("/default/a").await.unwrap()["ready"], false);
}
