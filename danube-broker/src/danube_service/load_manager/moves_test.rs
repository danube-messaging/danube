use super::*;

fn a_move(topic: &str) -> RebalancingMove {
    RebalancingMove::new(
        topic.to_string(),
        1,
        2,
        RebalancingReason::LoadImbalance,
        10.0,
    )
}

#[test]
fn history_keeps_only_the_last_moves() {
    let mut history = RebalancingHistory::new(3);
    for i in 0..5 {
        history.record_move(a_move(&format!("/default/topic-{i}")));
    }
    let kept: Vec<_> = history
        .moves
        .iter()
        .map(|m| m.topic_name.as_str())
        .collect();
    assert_eq!(
        kept,
        ["/default/topic-2", "/default/topic-3", "/default/topic-4"]
    );
}

#[test]
fn old_moves_do_not_count() {
    let mut history = RebalancingHistory::new(100);
    history.record_move(a_move("/default/recent"));
    let mut old = a_move("/default/old");
    old.timestamp -= 7200;
    history.record_move(old);

    assert_eq!(history.count_moves_in_last_hour(), 1);
    assert!(history.was_topic_recently_moved("/default/recent", 60));
    assert!(!history.was_topic_recently_moved("/default/old", 60));
}
