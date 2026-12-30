use super::super::test_support::{load_report, topic_load, TestCluster};
use super::*;

/// The imbalance of brokers with these topic counts, with the `fair` strategy.
async fn imbalance_of(counts: &[(u64, usize)]) -> (TestCluster, ImbalanceMetrics) {
    let c = TestCluster::new(&[]).await;
    for (id, count) in counts {
        c.register(*id).await;
        c.assign_many(*id, &format!("b{id}"), *count).await;
    }
    let metrics = c.lm.imbalance(&c.lm.view().await.unwrap());
    (c, metrics)
}

async fn next_move(c: &TestCluster, movable: impl Fn(&str) -> bool) -> Option<RebalancingMove> {
    let view = c.lm.view().await.unwrap();
    select_move(
        &view,
        &c.lm.rankings(&view),
        &c.lm.imbalance(&view),
        movable,
    )
}

#[tokio::test]
async fn fewer_than_two_brokers_are_never_imbalanced() {
    for counts in [&[][..], &[(1, 50)][..]] {
        let (_, metrics) = imbalance_of(counts).await;
        assert_eq!(metrics.coefficient_of_variation, 0.0);
        assert!(metrics.overloaded_brokers.is_empty());
    }
}

#[tokio::test]
async fn an_uneven_cluster_names_its_brokers() {
    let (_, metrics) = imbalance_of(&[(1, 5), (2, 10), (3, 30)]).await;
    assert_eq!(metrics.mean_load, 15.0);
    assert_eq!(metrics.max_load, 30.0);
    assert_eq!(metrics.min_load, 5.0);
    assert_eq!(metrics.overloaded_brokers, vec![3]);
    assert_eq!(metrics.underloaded_brokers, vec![1]);
    assert!(metrics.needs_rebalancing(0.30));
    assert!(!metrics.needs_rebalancing(0.90));
}

#[tokio::test]
async fn drained_brokers_do_not_count() {
    let (c, _) = imbalance_of(&[(1, 10), (2, 10), (3, 0)]).await;
    c.drain(3).await;
    let metrics = c.lm.imbalance(&c.lm.view().await.unwrap());
    assert_eq!(metrics.coefficient_of_variation, 0.0);
    assert_eq!(metrics.min_load, 10.0);
}

#[tokio::test]
async fn the_lightest_topic_goes_to_the_least_loaded_broker() {
    let (c, _) = imbalance_of(&[(1, 8), (2, 2), (3, 1)]).await;
    let loads = (0..8)
        .map(|i| topic_load(&format!("/default/b1-{i}"), 10.0 - i as f64))
        .collect();
    c.report(load_report(1, 0.0, 0.0, loads));

    let mv = next_move(&c, |_| true).await.unwrap();

    assert_eq!(mv.topic_name, "/default/b1-7");
    assert_eq!((mv.from_broker, mv.to_broker), (1, 3));
    assert!(mv.estimated_load > 0.0);
}

#[tokio::test]
async fn topics_that_may_not_move_are_skipped() {
    let (c, _) = imbalance_of(&[(1, 8), (2, 0)]).await;
    let mv = next_move(&c, |t| t == "/default/b1-5").await.unwrap();
    assert_eq!(mv.topic_name, "/default/b1-5");
    assert!(next_move(&c, |_| false).await.is_none());
}

#[tokio::test]
async fn a_drained_broker_is_never_a_target() {
    let (c, _) = imbalance_of(&[(1, 12), (2, 0), (3, 1)]).await;
    c.drain(2).await;
    assert_eq!(next_move(&c, |_| true).await.unwrap().to_broker, 3);
}

#[test]
fn blacklist_patterns() {
    let blacklist = vec!["/system/*".to_string(), "/admin/critical".to_string()];
    for topic in ["/system/metrics", "/system/logs/a", "/admin/critical"] {
        assert!(is_topic_blacklisted(topic, &blacklist), "{topic}");
    }
    for topic in [
        "/systemx/topic",
        "/system/",
        "/admin/critical-2",
        "/default/t",
    ] {
        assert!(!is_topic_blacklisted(topic, &blacklist), "{topic}");
    }
}
