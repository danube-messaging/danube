//! Cluster events: what the leader does, and what every broker keeps up to date.

use super::test_support::{load_report, TestCluster};
use super::*;
use serde_json::Value;

fn put(key: &str, value: Value) -> WatchEvent {
    WatchEvent::Put {
        key: key.as_bytes().to_vec(),
        value: serde_json::to_vec(&value).unwrap(),
        mod_revision: None,
        version: None,
    }
}

fn delete(key: &str) -> WatchEvent {
    WatchEvent::Delete {
        key: key.as_bytes().to_vec(),
        mod_revision: None,
        version: None,
    }
}

#[tokio::test]
async fn only_the_leader_assigns_topics() {
    let c = TestCluster::new(&[1, 2]).await;
    let key = c.queue("/default/t", Value::Null).await;

    c.lm.handle_event(put(&key, Value::Null), false).await;
    assert_eq!(c.lm.topic_owner("/default/t").await, None);

    c.lm.handle_event(put(&key, Value::Null), true).await;
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(1));
}

/// Followers keep the reports too, so a new leader starts with them.
#[tokio::test]
async fn every_broker_keeps_the_load_reports() {
    let c = TestCluster::new(&[1, 2]).await;
    let report = serde_json::to_value(load_report(2, 40.0, 10.0, vec![])).unwrap();

    c.lm.handle_event(put("/cluster/load/2", report), false)
        .await;
    assert!(c.lm.view().await.unwrap().brokers[&2].resources.is_some());

    c.lm.handle_event(delete("/cluster/load/2"), false).await;
    assert!(c.lm.view().await.unwrap().brokers[&2].resources.is_none());
}

#[tokio::test]
async fn an_unreadable_report_keeps_the_last_one() {
    let c = TestCluster::new(&[1]).await;
    c.report(load_report(1, 40.0, 10.0, vec![]));
    c.lm.handle_event(put("/cluster/load/1", Value::from("junk")), true)
        .await;
    assert!(c.lm.view().await.unwrap().brokers[&1].resources.is_some());
}

#[tokio::test]
async fn bootstrap_reads_the_reports_already_stored() {
    let c = TestCluster::new(&[1, 2]).await;
    let report = serde_json::to_value(load_report(2, 40.0, 10.0, vec![])).unwrap();
    c.put("/cluster/load/2", report).await;
    let _events = c.lm.bootstrap().await.unwrap();
    assert!(c.lm.view().await.unwrap().brokers[&2].resources.is_some());
}

#[tokio::test]
async fn the_leader_moves_the_topics_of_a_dead_broker() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/default/t").await;
    c.unregister(2).await;

    c.lm.handle_event(delete("/cluster/register/2"), false)
        .await;
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(2));

    c.lm.handle_event(delete("/cluster/register/2"), true).await;
    assert_eq!(c.lm.topic_owner("/default/t").await, None);
    assert!(c.get("/cluster/unassigned/default/t").await.is_some());
}

#[tokio::test]
async fn a_failover_delay_leaves_the_topics_to_the_reconciler() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/default/t").await;
    c.unregister(2).await;
    c.lm.update_config(LoadManagerConfig {
        failover_delay_seconds: 120,
        ..Default::default()
    });
    c.lm.handle_event(delete("/cluster/register/2"), true).await;
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(2));
}

#[tokio::test]
async fn a_paused_leader_keeps_its_own_topics() {
    let c = TestCluster::new(&[1]).await;
    c.assign(1, "/default/t").await;
    c.unregister(1).await;
    c.lm.handle_event(delete("/cluster/register/1"), true).await;
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(1));
}

/// The broker registered again before the leader got to the event.
#[tokio::test]
async fn an_outdated_event_does_not_fail_over_a_live_broker() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(2, "t", 3).await;
    c.lm.handle_event(delete("/cluster/register/2"), true).await;
    assert_eq!(c.topic_count(2).await, 3);
}
