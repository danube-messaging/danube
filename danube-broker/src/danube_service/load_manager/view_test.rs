use super::super::test_support::{load_report, topic_load, TestCluster};
use super::*;
use crate::danube_service::load_report::OtherTopics;

async fn traffic_cost(c: &TestCluster, broker_id: u64) -> f64 {
    let view = c.lm.view().await.unwrap();
    let broker = &view.brokers[&broker_id];
    broker.cost() - broker.topics.len() as f64 * IDLE_TOPIC_COST
}

/// Seen live before: a dead broker kept its last report, so a new leader still ranked it
/// and planned moves away from it.
#[tokio::test]
async fn a_dead_broker_with_a_report_is_not_in_the_view() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(3, "/default/a").await;
    c.report(load_report(
        3,
        90.0,
        90.0,
        vec![topic_load("/default/a", 5.0)],
    ));

    let view = c.lm.view().await.unwrap();

    assert_eq!(view.active_brokers(), vec![1, 2]);
    assert!(!view.is_registered(3));
}

/// Reports list what was loaded some time ago. Ownership comes from the assignments.
#[tokio::test]
async fn an_old_report_does_not_change_who_owns_a_topic() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/default/moved").await;
    c.assign(1, "/default/new").await;
    c.report(load_report(
        1,
        0.0,
        0.0,
        vec![topic_load("/default/moved", 5.0)],
    ));

    let view = c.lm.view().await.unwrap();

    assert_eq!(view.brokers[&1].topics[0].name, "/default/new");
    assert_eq!(view.brokers[&1].topics.len(), 1);
    assert_eq!(view.brokers[&2].topics[0].name, "/default/moved");
    assert_eq!(view.brokers[&2].topics.len(), 1);
}

#[tokio::test]
async fn load_follows_a_topic_until_its_new_owner_reports() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/default/hot").await;
    c.report(load_report(
        1,
        0.0,
        0.0,
        vec![topic_load("/default/hot", 9.0)],
    ));
    assert_eq!(traffic_cost(&c, 2).await, 9.0);

    c.report(load_report(
        2,
        0.0,
        0.0,
        vec![topic_load("/default/hot", 4.0)],
    ));
    assert_eq!(traffic_cost(&c, 2).await, 4.0);
}

#[tokio::test]
async fn a_drained_broker_is_listed_but_not_active() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/iot/sensors/temp").await;
    c.drain(2).await;

    let view = c.lm.view().await.unwrap();

    assert!(view.is_registered(2) && !view.is_active(2));
    assert_eq!(view.brokers[&2].topics.len(), 1);
    assert_eq!(
        view.topic_names().collect::<Vec<_>>(),
        vec!["/iot/sensors/temp"]
    );
}

/// Reports name only the most expensive topics. The others get their average cost.
#[tokio::test]
async fn a_topic_the_report_does_not_name_gets_the_average() {
    let c = TestCluster::new(&[1, 2]).await;
    for topic in ["/default/hot", "/default/a", "/default/b"] {
        c.assign(1, topic).await;
    }
    c.assign(2, "/default/unreported").await;
    let mut report = load_report(1, 0.0, 0.0, vec![topic_load("/default/hot", 9.0)]);
    report.other_topics = OtherTopics {
        count: 2,
        traffic: topic_load("", 3.0).traffic,
    };
    c.report(report);

    let view = c.lm.view().await.unwrap();

    let costs: Vec<_> = view.brokers[&1]
        .topics
        .iter()
        .map(|t| (t.name.as_str(), t.cost - IDLE_TOPIC_COST))
        .collect();
    for expected in [
        ("/default/hot", 9.0),
        ("/default/a", 1.5),
        ("/default/b", 1.5),
    ] {
        let found = costs
            .iter()
            .any(|(name, cost)| *name == expected.0 && (cost - expected.1).abs() < 1e-9);
        assert!(found, "{expected:?} in {costs:?}");
    }
    // 12 in total for three topics: a new topic counts as an average one.
    assert!((traffic_cost(&c, 2).await - 4.0).abs() < 1e-9);
}

/// The report still counts topics that have left. The others must not look more
/// expensive because of that.
#[tokio::test]
async fn unnamed_topics_keep_their_cost_when_others_leave() {
    let c = TestCluster::new(&[1]).await;
    c.assign(1, "/default/left").await;
    let mut report = load_report(1, 0.0, 0.0, vec![]);
    report.other_topics = OtherTopics {
        count: 10,
        traffic: topic_load("", 20.0).traffic,
    };
    c.report(report);
    assert!((traffic_cost(&c, 1).await - 2.0).abs() < 1e-9);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_stops_reporting_is_silent() {
    let c = TestCluster::new(&[1, 2]).await;
    c.report_idle(&[1, 2]);
    assert_eq!(
        c.lm.view().await.unwrap().silent_brokers(),
        Vec::<u64>::new()
    );
    tokio::time::advance(c.lm.report_interval() * 4).await;
    c.report_idle(&[1]);
    assert_eq!(c.lm.view().await.unwrap().silent_brokers(), vec![2]);
}

/// The age of a report that was there before this broker started is unknown.
#[tokio::test]
async fn a_report_from_before_the_start_does_not_count_as_recent() {
    let c = TestCluster::new(&[2]).await;
    let report = serde_json::to_value(load_report(2, 50.0, 0.0, vec![])).unwrap();
    c.put("/cluster/load/2", report).await;
    c.lm.bootstrap().await.unwrap();

    let view = c.lm.view().await.unwrap();

    assert_eq!(view.silent_brokers(), vec![2]);
    assert_eq!(view.brokers[&2].resources.unwrap().cpu_percent, 50.0);
}
