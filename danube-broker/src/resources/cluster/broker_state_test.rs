use super::*;
use crate::metadata_storage::MetadataStorage;
use danube_core::metadata::MemoryStore;
use serde_json::json;

async fn cluster_with(brokers: &[&str]) -> ClusterResources {
    let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
    for id in brokers {
        let path = format!("/cluster/register/{id}");
        let info = json!({"broker_url": format!("http://b{id}")});
        store.put(&path, info, MetaOptions::None).await.unwrap();
    }
    ClusterResources::new(store, None)
}

#[tokio::test]
async fn an_operator_drain_survives_a_restart() {
    let c = cluster_with(&["1"]).await;
    c.mark_broker_started("1", false).await.unwrap();
    c.set_desired_state("1", DesiredState::Drained, "admin_unload")
        .await
        .unwrap();

    let state = c.mark_broker_started("1", false).await.unwrap();

    assert_eq!(state.desired, DesiredState::Drained);
    assert!(!c.is_broker_active("1").await);
}

#[tokio::test]
async fn a_sigterm_drain_ends_with_the_restart() {
    let c = cluster_with(&["1"]).await;
    c.mark_broker_stopping("1").await.unwrap();
    assert!(!c.is_broker_active("1").await);

    c.mark_broker_started("1", false).await.unwrap();
    assert!(c.is_broker_active("1").await);
}

#[tokio::test]
async fn a_lakehouse_node_never_accepts_topics() {
    let c = cluster_with(&["1"]).await;
    c.mark_broker_started("1", true).await.unwrap();
    c.set_desired_state("1", DesiredState::Active, "admin_activate")
        .await
        .unwrap();
    assert!(!c.is_broker_active("1").await);

    // Started again as a normal broker.
    c.mark_broker_started("1", false).await.unwrap();
    assert!(c.is_broker_active("1").await);
}

#[tokio::test]
async fn status_follows_the_topics_left() {
    let c = cluster_with(&["1", "2", "3"]).await;
    c.create("/cluster/brokers/1/default/a", Value::Null)
        .await
        .unwrap();
    for id in ["1", "2"] {
        c.set_desired_state(id, DesiredState::Drained, "admin_unload")
            .await
            .unwrap();
    }
    let status = c.get_brokers_state().await;
    assert_eq!(status["1"], "draining");
    assert_eq!(status["2"], "drained");
    assert_eq!(status["3"], "active");

    // The assignment is gone, but broker 1 is still sealing the topic.
    c.mark_topic_for_unload("/default/a", 1).await.unwrap();
    c.schedule_topic_deletion("1", "/default/a").await.unwrap();
    assert_eq!(c.get_brokers_state().await["1"], "draining");
    assert!(c.is_handing_over("1").await);

    c.mark_topic_unload_ready("/default/a", 1).await.unwrap();
    assert_eq!(c.get_brokers_state().await["1"], "drained");
    assert!(!c.is_handing_over("1").await);
}

#[tokio::test]
async fn known_brokers_are_registered_or_have_a_state() {
    let c = cluster_with(&["1"]).await;
    c.mark_broker_started("2", false).await.unwrap();
    assert!(c.is_known_broker("1").await);
    assert!(c.is_known_broker("2").await, "offline, but has a state");
    assert!(!c.is_known_broker("3").await);
}

#[test]
fn keys_under_the_broker_path() {
    assert_eq!(broker_of_state_key("/cluster/brokers/7/state"), Some("7"));
    assert_eq!(broker_of_state_key("/cluster/brokers/7/ns/state"), None);
    assert_eq!(
        broker_and_topic_of_assignment("/cluster/brokers/7/iot/sensors/temp"),
        Some(("7", "/iot/sensors/temp"))
    );
    assert_eq!(
        broker_and_topic_of_assignment("/cluster/brokers/7/state"),
        None
    );
}
