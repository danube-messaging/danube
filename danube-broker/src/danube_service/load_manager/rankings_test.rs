use super::super::test_support::{load_report, TestCluster};
use crate::danube_service::load_manager::config::AssignmentStrategy;

/// Brokers as (id, cpu, memory, idle topics).
async fn ranked(
    strategy: AssignmentStrategy,
    brokers: &[(u64, f64, f64, usize)],
) -> Vec<(u64, usize)> {
    let c = TestCluster::with_strategy(&[], strategy).await;
    for (id, cpu, memory, topics) in brokers {
        c.register(*id).await;
        c.assign_many(*id, &format!("b{id}"), *topics).await;
        c.report(load_report(*id, *cpu, *memory, vec![]));
    }
    c.lm.rankings(&c.lm.view().await.unwrap())
}

#[tokio::test]
async fn fair_counts_topics() {
    let brokers = [(1, 90.0, 90.0, 2), (2, 1.0, 1.0, 7)];
    assert_eq!(
        ranked(AssignmentStrategy::Fair, &brokers).await,
        vec![(1, 2), (2, 7)]
    );
}

/// score = (topics x 0.2 x 0.3) + (CPU x 0.35) + (memory x 0.35), cut to an integer
#[tokio::test]
async fn balanced_combines_topics_cpu_and_memory() {
    let brokers = [(1, 50.0, 30.0, 10), (2, 20.0, 20.0, 5), (3, 10.0, 10.0, 2)];
    assert_eq!(
        ranked(AssignmentStrategy::Balanced, &brokers).await,
        vec![(3, 7), (2, 14), (1, 28)]
    );
}

#[tokio::test]
async fn balanced_counts_topics_while_no_broker_has_reported() {
    let brokers = [(1, 0.0, 0.0, 4), (2, 0.0, 0.0, 1)];
    assert_eq!(
        ranked(AssignmentStrategy::Balanced, &brokers).await,
        vec![(2, 1), (1, 4)]
    );
}

#[tokio::test]
async fn weighted_load_prefers_the_broker_without_a_bottleneck() {
    let brokers = [(1, 90.0, 20.0, 3), (2, 10.0, 20.0, 3)];
    let scores = ranked(AssignmentStrategy::WeightedLoad, &brokers).await;
    assert_eq!(scores[0].0, 2);
    assert!(scores[0].1 < scores[1].1);
}

#[tokio::test]
async fn an_empty_cluster_has_no_rankings() {
    for strategy in [
        AssignmentStrategy::Fair,
        AssignmentStrategy::Balanced,
        AssignmentStrategy::WeightedLoad,
    ] {
        assert!(ranked(strategy, &[]).await.is_empty());
    }
}
