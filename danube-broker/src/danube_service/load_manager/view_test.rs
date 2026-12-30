use super::super::test_support::{load_report, topic_load, TestCluster};
use crate::danube_service::load_report::OtherTopics;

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

    assert_eq!(view.brokers[&1].topics[0].topic_name, "/default/new");
    assert_eq!(view.topic_count(1), 1);
    assert_eq!(view.brokers[&2].topics[0].topic_name, "/default/moved");
    assert_eq!(view.topic_count(2), 1);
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
    assert_eq!(c.lm.view().await.unwrap().brokers[&2].traffic_cost(), 9.0);

    c.report(load_report(
        2,
        0.0,
        0.0,
        vec![topic_load("/default/hot", 4.0)],
    ));
    assert_eq!(c.lm.view().await.unwrap().brokers[&2].traffic_cost(), 4.0);
}

#[tokio::test]
async fn a_drained_broker_is_listed_but_not_active() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/iot/sensors/temp").await;
    c.drain(2).await;

    let view = c.lm.view().await.unwrap();

    assert!(view.is_registered(2) && !view.is_active(2));
    assert_eq!(view.topic_count(2), 1);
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
        .map(|t| (t.topic_name.as_str(), t.traffic.cost()))
        .collect();
    for expected in [
        ("/default/hot", 9.0),
        ("/default/a", 1.5),
        ("/default/b", 1.5),
    ] {
        assert!(costs.contains(&expected), "{expected:?} in {costs:?}");
    }
    assert_eq!(view.brokers[&2].traffic_cost(), 0.0);
}
