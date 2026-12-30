use super::super::test_support::{load_report, topic_load, TestCluster};
use super::*;
use serde_json::json;

/// Queue the topic, process its marker once and return the outcome.
async fn assign(c: &TestCluster, topic: &str, marker: Value) -> AssignOutcome {
    let key = c.queue(topic, marker).await;
    c.lm.try_assign_marker(&key).await.unwrap()
}

#[tokio::test]
async fn a_new_topic_waits_for_a_broker_then_gets_one() {
    let c = TestCluster::new(&[]).await;
    let topic = "/default/n";
    assert_eq!(
        assign(&c, topic, Value::Null).await,
        AssignOutcome::NoBroker
    );

    c.register(3).await;
    let key = c.queue(topic, Value::Null).await;
    assert_eq!(
        c.lm.try_assign_marker(&key).await.unwrap(),
        AssignOutcome::Assigned(3)
    );
    assert_eq!(c.get(&key).await, None, "marker removed");
    assert_eq!(
        c.lm.try_assign_marker(&key).await.unwrap(),
        AssignOutcome::NoMarker
    );
}

#[tokio::test]
async fn new_topics_spread_over_equal_brokers() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    for i in 0..30 {
        assign(&c, &format!("/default/t{i}"), Value::Null).await;
    }
    for id in [1, 2, 3] {
        assert_eq!(c.topic_count(id).await, 10);
    }
}

/// Every new topic counts as an average one at once. Without that, a burst goes to the
/// broker that had the least traffic in the last report.
#[tokio::test]
async fn a_burst_of_new_topics_does_not_land_on_one_broker() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    for (id, traffic) in [(1, 5.0), (2, 4.0), (3, 3.0)] {
        c.assign(id, &format!("/default/old-{id}")).await;
        let topics = vec![topic_load(&format!("/default/old-{id}"), traffic)];
        c.report(load_report(id, 0.0, 0.0, topics));
    }
    for i in 0..30 {
        assign(&c, &format!("/default/t{i}"), Value::Null).await;
    }
    for id in [1, 2, 3] {
        let count = c.topic_count(id).await;
        assert!((10..=12).contains(&count), "broker {id} has {count}");
    }
}

/// Right after a leader change there may be no reports. The leader must not take
/// everything itself.
#[tokio::test]
async fn placement_without_reports_uses_topic_counts() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(1, "/default/existing").await;
    assert_eq!(
        assign(&c, "/default/n", Value::Null).await,
        AssignOutcome::Assigned(2)
    );
}

#[tokio::test]
async fn a_drained_broker_gets_no_topics() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "busy", 5).await;
    c.drain(2).await;
    assert_eq!(
        assign(&c, "/default/n", Value::Null).await,
        AssignOutcome::Assigned(1)
    );
}

#[tokio::test]
async fn a_rebalance_goes_to_its_target_once_sealed() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    c.assign_many(2, "busy", 5).await;
    let marker = |ready: bool| json!({"reason": "rebalance", "from_broker": 1, "to_broker": 2, "ready": ready});

    assert_eq!(
        assign(&c, "/default/r", marker(false)).await,
        AssignOutcome::Waiting,
        "the source still owns the data"
    );
    assert_eq!(
        assign(&c, "/default/r", marker(true)).await,
        AssignOutcome::Assigned(2),
        "the target, not the least loaded broker"
    );
}

#[tokio::test]
async fn a_rebalance_to_a_broker_that_left_goes_elsewhere() {
    let c = TestCluster::new(&[1, 3]).await;
    let marker = json!({"reason": "rebalance", "from_broker": 1, "to_broker": 2, "ready": true});
    assert_eq!(
        assign(&c, "/default/r", marker).await,
        AssignOutcome::Assigned(3)
    );
}

#[tokio::test]
async fn an_unload_waits_for_its_registered_source() {
    let c = TestCluster::new(&[1, 2]).await;
    let marker = json!({"reason": "unload", "from_broker": 1, "ready": false, "id": "a"});
    assert_eq!(
        assign(&c, "/default/w", marker.clone()).await,
        AssignOutcome::Waiting
    );
    assert_eq!(c.lm.topic_owner("/default/w").await, None);
    assert_eq!(
        c.get("/cluster/unassigned/default/w").await,
        Some(marker),
        "marker untouched"
    );
}

#[tokio::test]
async fn a_finished_unload_leaves_its_source() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(2, "busy", 5).await;
    let marker = json!({"reason": "unload", "from_broker": 1, "ready": true});
    assert_eq!(
        assign(&c, "/default/u", marker).await,
        AssignOutcome::Assigned(2)
    );
}

/// The source broker of a pending move is gone: the move was interrupted, so another
/// active broker takes the topic.
#[tokio::test]
async fn an_interrupted_move_goes_to_another_broker() {
    let c = TestCluster::new(&[1, 2]).await;
    let marker = json!({"reason": "unload", "from_broker": 9, "ready": false, "id": "b"});
    assert_eq!(
        assign(&c, "/default/x", marker).await,
        AssignOutcome::Assigned(1)
    );
}

/// A broker that restarted during its unload takes the topic back.
#[tokio::test]
async fn a_reclaimed_topic_goes_back_to_its_source() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(2, "busy", 5).await;
    let marker = json!({"reason": "reclaim", "from_broker": 2, "id": "c"});
    assert_eq!(
        assign(&c, "/default/y", marker).await,
        AssignOutcome::Assigned(2)
    );
}

/// A single-broker cluster: a finished unload has nowhere else to go, so it returns to
/// its source instead of staying stranded (danube#256).
#[tokio::test]
async fn a_finished_unload_falls_back_to_the_only_broker() {
    let c = TestCluster::new(&[1]).await;
    let marker = json!({"reason": "unload", "from_broker": 1, "ready": true});
    assert_eq!(
        assign(&c, "/default/only", marker).await,
        AssignOutcome::Assigned(1)
    );
}

#[tokio::test]
async fn a_claim_for_a_broker_that_left_is_claimed_again() {
    let c = TestCluster::new(&[1, 2]).await;
    let marker = json!({"reason": "assigning", "to_broker": 7, "from_broker": null, "id": "d"});
    assert_eq!(
        assign(&c, "/default/z", marker).await,
        AssignOutcome::Assigned(1)
    );
    assert_eq!(c.get("/cluster/brokers/7/default/z").await, None);
}

#[tokio::test]
async fn a_topic_never_gets_a_second_owner() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(2, "/default/o").await;
    assert_eq!(
        assign(&c, "/default/o", Value::Null).await,
        AssignOutcome::HasOwner
    );
    assert_eq!(c.get("/cluster/brokers/1/default/o").await, None);
}

/// A `done` marker never leads to an assignment, even when the topic has no owner or no
/// longer exists. The reconciler deletes it.
#[tokio::test]
async fn a_done_marker_is_ignored() {
    let c = TestCluster::new(&[1, 2]).await;
    let marker = json!({"reason": "done", "id": "x"});
    assert_eq!(
        assign(&c, "/default/gone", marker.clone()).await,
        AssignOutcome::NoMarker
    );
    assert_eq!(c.lm.topic_owner("/default/gone").await, None);
    assert_eq!(
        c.get("/cluster/unassigned/default/gone").await,
        Some(marker)
    );
}

/// Failover removes the assignments, queues every topic and keeps all topic metadata.
#[tokio::test]
async fn failover_queues_every_topic_and_keeps_its_metadata() {
    let c = TestCluster::new(&[1, 2]).await;
    c.drain(9).await;
    let topics = ["/ns1/topic1", "/ns1/topic2", "/ns2/sensors/temp"];
    let policy = json!({"retention": "7d", "dispatch": "reliable"});
    for topic in topics {
        c.assign(9, topic).await;
        c.put(&format!("/topics{topic}/policy"), policy.clone())
            .await;
    }

    c.lm.delete_topic_allocation(9).await.unwrap();

    for topic in topics {
        assert_eq!(c.lm.topic_owner(topic).await, None);
        let marker = c.get(&format!("/cluster/unassigned{topic}")).await;
        assert_eq!(marker, Some(Value::Null), "{topic} queued");
        let kept = c.get(&format!("/topics{topic}/policy")).await;
        assert_eq!(kept, Some(policy.clone()));
    }
    assert!(
        c.get("/cluster/brokers/9/state").await.is_some(),
        "an operator's drain is kept for when the broker returns"
    );
}

#[tokio::test]
async fn failover_keeps_the_marker_of_a_move_in_progress() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(9, "/default/t").await;
    let marker = json!({"reason": "unload", "from_broker": 9, "ready": false, "id": "m"});
    let key = c.queue("/default/t", marker.clone()).await;
    c.lm.delete_topic_allocation(9).await.unwrap();
    assert_eq!(c.get(&key).await, Some(marker));
}
