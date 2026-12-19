use super::should_reap_dead_node;

#[test]
fn dead_node_reap_respects_grace_period_and_quorum_floor() {
    assert!(!should_reap_dead_node(120, 3600, false, 5));
    assert!(should_reap_dead_node(3600, 3600, false, 3));
    assert!(!should_reap_dead_node(4000, 3600, true, 3));
    assert!(should_reap_dead_node(4000, 3600, true, 5));
}
