use super::super::test_support::{broker_with, cluster_of};
use super::*;
use crate::resources::cluster::DesiredState;

#[test]
fn equal_brokers_are_even() {
    let view = cluster_of(vec![
        broker_with("a", &[1.0; 4]),
        broker_with("b", &[2.0; 2]),
    ]);
    let balance = Balance::of(&view);
    assert_eq!(balance.coefficient_of_variation, 0.0);
    assert!(balance.is_even());
}

#[test]
fn an_expensive_broker_is_overloaded() {
    let view = cluster_of(vec![broker_with("a", &[3.0]), broker_with("b", &[1.0])]);
    let balance = Balance::of(&view);
    assert_eq!(balance.coefficient_of_variation, 0.5);
    assert_eq!((balance.min, balance.mean, balance.max), (1.0, 2.0, 3.0));
    assert_eq!(balance.overloaded, vec![1]);
    assert_eq!(balance.underloaded, vec![2]);
}

/// One topic on three brokers is as even as it gets.
#[test]
fn a_few_idle_topics_are_even() {
    let idle = |count| broker_with("t", &vec![IDLE_TOPIC_COST; count]);
    assert!(Balance::of(&cluster_of(vec![idle(1), idle(0), idle(0)])).is_even());
    assert!(!Balance::of(&cluster_of(vec![idle(6), idle(0)])).is_even());
}

#[test]
fn a_broker_over_the_cpu_limit_is_overloaded() {
    let mut busy = broker_with("a", &[1.0]);
    busy.resources.as_mut().unwrap().cpu_percent = 95.0;
    let balance = Balance::of(&cluster_of(vec![busy, broker_with("b", &[1.0])]));
    assert_eq!(balance.overloaded, vec![1]);
    assert!(!balance.is_even());
}

#[test]
fn inactive_brokers_do_not_count() {
    let mut empty = broker_with("a", &[]);
    empty.state.desired = DesiredState::Drained;
    let view = cluster_of(vec![
        empty,
        broker_with("b", &[1.0]),
        broker_with("c", &[1.0]),
    ]);
    assert!(Balance::of(&view).is_even());
    assert!(Balance::of(&ClusterView::default()).is_even());
}
