use super::super::test_support::TestCluster;
use super::*;

const TIME_LIMIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn an_admin_moves_a_topic_to_a_chosen_broker() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    c.assign(1, "/default/t").await;
    c.spawn_handovers();
    let moved = c.lm.move_topic("/default/t", 1, 3, TIME_LIMIT).await;
    assert_eq!(moved.unwrap(), Ok(Some(3)));
    // Automatic rebalancing does not move it back at once.
    assert!(c.lm.moved_within(TIME_LIMIT).contains_key("/default/t"));
}

#[tokio::test(start_paused = true)]
async fn a_slow_move_goes_on_after_the_time_limit() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(1, "/default/t").await;
    // Nobody seals the topic.
    let moved = c.lm.move_topic("/default/t", 1, 2, TIME_LIMIT).await;
    assert_eq!(moved.unwrap(), Ok(None));
    assert!(!c.lm.has_finished_moving("/default/t").await.unwrap());
    let again = c.lm.move_topic("/default/t", 1, 2, TIME_LIMIT).await;
    assert!(again.unwrap().is_err());
}

#[tokio::test]
async fn a_target_that_takes_no_topics_is_refused() {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign(1, "/default/t").await;
    c.drain(2).await;
    for target in [2, 9] {
        let moved = c.lm.move_topic("/default/t", 1, target, TIME_LIMIT).await;
        assert!(moved.unwrap().is_err());
    }
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(1));
}

/// The source dies before it seals the topic: the chosen broker still gets it.
#[tokio::test]
async fn a_move_from_a_dead_broker_reaches_its_target() {
    let c = TestCluster::new(&[1, 2, 3]).await;
    c.assign(1, "/default/t").await;
    c.assign_many(3, "other", 5).await;
    let mv = PlannedMove {
        topic: "/default/t".into(),
        from: 1,
        to: 3,
        cost: 0.0,
    };
    assert_eq!(c.lm.start_move(&mv).await.unwrap(), StartedMove::Started);
    c.unregister(1).await;
    c.lm.try_assign_marker(&marker_path("/default/t"))
        .await
        .unwrap();
    assert_eq!(c.lm.topic_owner("/default/t").await, Some(3));
}
