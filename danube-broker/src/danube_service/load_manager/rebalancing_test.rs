use super::super::test_support::TestCluster;
use super::*;
use serde_json::json;
use tokio::time::timeout;

fn no_cooldown() -> RebalancingConfig {
    RebalancingConfig {
        cooldown_seconds: 0,
        ..Default::default()
    }
}

/// Run a manual rebalance to its end. Fails instead of hanging when it spins.
async fn run(
    c: &TestCluster,
    config: RebalancingConfig,
    max_moves: Option<usize>,
    is_leader: bool,
) -> usize {
    let permit = c.lm.start_manual_run().expect("no other run");
    let run = c.lm.run_manual(permit, config, max_moves, || is_leader);
    timeout(Duration::from_secs(20), run)
        .await
        .expect("the run must end")
}

#[tokio::test]
async fn a_manual_run_ends_with_a_balanced_cluster() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    c.assign_many(1, "t", 30).await;
    c.spawn_handovers();

    let moved = run(&c, no_cooldown(), None, true).await;

    assert!(moved >= 10, "{moved} moves");
    let metrics = c.lm.imbalance(&c.lm.view().await.unwrap());
    assert!(!metrics.needs_rebalancing(0.30));
    let total = c.topic_count(1).await + c.topic_count(2).await + c.topic_count(3).await;
    assert_eq!(total, 30, "no topic lost");
}

/// Seen live before: a topic that could not move was picked again and again, 1,402 times
/// in 10 seconds. Now it is tried once and the others move.
#[tokio::test]
async fn a_topic_that_cannot_move_is_tried_once() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 10).await;
    // A leftover marker on a topic that has an owner: every move of it is refused.
    let stuck = json!({"reason": "done", "id": "x"});
    for i in 0..4 {
        c.queue(&format!("/default/t-{i}"), stuck.clone()).await;
    }
    c.spawn_handovers();

    let moved = run(&c, no_cooldown(), None, true).await;

    assert!(moved >= 2, "{moved} moves");
    for i in 0..4 {
        let owner = c.lm.topic_owner(&format!("/default/t-{i}")).await;
        assert_eq!(owner, Some(1));
    }
}

#[tokio::test]
async fn a_manual_run_ends_when_nothing_can_move() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 6).await;
    for i in 0..6 {
        c.queue(&format!("/default/t-{i}"), json!({"reason": "done"}))
            .await;
    }
    assert_eq!(run(&c, no_cooldown(), None, true).await, 0);
}

#[tokio::test]
async fn a_manual_run_respects_max_moves_and_the_blacklist() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 10).await;
    c.assign_many(1, "keep", 10).await;
    c.spawn_handovers();
    let mut config = no_cooldown();
    config.blacklist_topics = (0..10).map(|i| format!("/default/keep-{i}")).collect();

    assert_eq!(run(&c, config, Some(3), true).await, 3);

    let view = c.lm.view().await.unwrap();
    let moved: Vec<_> = view.brokers[&2]
        .topics
        .iter()
        .map(|t| &t.topic_name)
        .collect();
    assert_eq!(moved.len(), 3);
    assert!(moved.iter().all(|t| t.starts_with("/default/t-")));
}

#[tokio::test]
async fn a_manual_run_stops_when_leadership_is_lost() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 10).await;
    assert_eq!(run(&c, no_cooldown(), None, false).await, 0);
    assert_eq!(c.topic_count(1).await, 10);
}

#[tokio::test]
async fn only_one_manual_run_at_a_time() {
    let c = TestCluster::new(&[1, 2]).await;
    let permit = c.lm.start_manual_run();
    assert!(permit.is_some());
    assert!(c.lm.start_manual_run().is_none());
    drop(permit);
    assert!(c.lm.start_manual_run().is_some());
}

#[tokio::test]
async fn an_automatic_cycle_leaves_reliable_topics_on_local_storage() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 10).await;
    for i in 0..9 {
        let strategy = serde_json::to_value(ConfigDispatchStrategy::Reliable).unwrap();
        c.put(&format!("/topics/default/t-{i}/delivery"), strategy)
            .await;
    }
    let mut history = RebalancingHistory::new(10);

    c.lm.automatic_cycle(&no_cooldown(), &mut history)
        .await
        .unwrap();

    assert_eq!(c.lm.topic_owner("/default/t-9").await, None, "moving");
    assert_eq!(c.topic_count(1).await, 9);
}

#[tokio::test]
async fn an_automatic_cycle_stops_at_the_hourly_limit() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 10).await;
    let config = RebalancingConfig {
        max_moves_per_hour: 1,
        ..no_cooldown()
    };
    let mut history = RebalancingHistory::new(10);
    for _ in 0..3 {
        c.lm.automatic_cycle(&config, &mut history).await.unwrap();
    }
    assert_eq!(c.topic_count(1).await, 9);
}
