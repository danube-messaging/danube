use super::super::test_support::{broker_with, cluster_of};
use super::*;

fn choose(view: &ClusterView, topic: &str) -> Option<u64> {
    choose_broker(view, topic, None, None)
}

#[test]
fn a_topic_goes_to_the_cheapest_broker() {
    // Broker 2 has more topics but less traffic.
    let view = cluster_of(vec![broker_with("a", &[5.0]), broker_with("b", &[0.1; 9])]);
    assert_eq!(choose(&view, "/default/n"), Some(2));
    assert_eq!(choose_broker(&view, "/default/n", Some(2), None), Some(1));
    assert_eq!(choose_broker(&view, "/default/n", None, Some(1)), Some(1));
}

#[test]
fn a_broker_near_its_limits_is_the_last_choice() {
    let mut busy = broker_with("a", &[]);
    busy.resources.as_mut().unwrap().memory_percent = 84.0;
    let view = cluster_of(vec![busy.clone(), broker_with("b", &[5.0])]);
    assert_eq!(choose(&view, "/default/n"), Some(2));
    assert_eq!(choose(&cluster_of(vec![busy]), "/default/n"), Some(1));
}

/// Placed one after the other, the partitions of a topic go to different brokers even
/// when one broker is slightly cheaper than the others.
#[test]
fn partitions_go_to_different_brokers() {
    let mut view = cluster_of(vec![
        broker_with("a", &[1.0; 10]),
        broker_with("b", &[1.02; 10]),
        broker_with("c", &[1.04; 10]),
    ]);
    let mut owners = Vec::new();
    for i in 0..3 {
        let name = format!("/default/orders-part-{i}");
        let id = choose(&view, &name).unwrap();
        owners.push(id);
        let topics = &mut view.brokers.get_mut(&id).unwrap().topics;
        topics.push(super::super::view::TopicView { name, cost: 0.05 });
    }
    owners.sort();
    assert_eq!(owners, vec![1, 2, 3]);
}

#[test]
fn an_expensive_broker_gets_no_partition_just_to_spread() {
    let view = cluster_of(vec![
        broker_with("orders-part", &[1.0]),
        broker_with("b", &[9.0]),
    ]);
    assert_eq!(choose(&view, "/default/orders-part-7"), Some(1));
}
