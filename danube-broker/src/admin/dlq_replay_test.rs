use super::{dlq_message_matches_replay, prepare_replay, replay_batch_size};
use danube_core::admin_proto::ReplayDlqRequest;
use danube_core::message::{MessageID, StreamMessage};
use std::collections::HashMap;

#[test]
fn dlq_message_matches_replay_filters_shared_dlq_entries() {
    let mut tagged = HashMap::new();
    tagged.insert(
        "x-original-topic".to_string(),
        "/default/orders".to_string(),
    );
    tagged.insert("x-original-subscription".to_string(), "sub-a".to_string());
    assert!(dlq_message_matches_replay(
        &tagged,
        "/default/orders",
        "sub-a"
    ));
    assert!(dlq_message_matches_replay(
        &tagged,
        "default/orders",
        "sub-a"
    ));
    assert!(!dlq_message_matches_replay(
        &tagged,
        "/default/orders",
        "sub-b"
    ));
    assert!(!dlq_message_matches_replay(
        &tagged,
        "/default/other",
        "sub-a"
    ));

    // Untagged messages remain replayable.
    let untagged = HashMap::new();
    assert!(dlq_message_matches_replay(
        &untagged,
        "/default/orders",
        "sub-a"
    ));
}

#[test]
fn replay_batch_size_defaults_and_caps() {
    assert_eq!(replay_batch_size(0), 100);
    assert_eq!(replay_batch_size(7), 7);
    assert_eq!(replay_batch_size(50_000), 1_000);
}

#[test]
fn prepare_replay_drops_failure_attributes_and_records_the_replay() {
    let attributes = HashMap::from([
        (
            "x-original-topic".to_string(),
            "/default/orders".to_string(),
        ),
        ("x-original-subscription".to_string(), "sub-a".to_string()),
        ("x-failure-reason".to_string(), "boom".to_string()),
        ("tenant".to_string(), "acme".to_string()),
    ]);
    let message = StreamMessage {
        request_id: 1,
        msg_id: MessageID {
            producer_id: 9,
            topic_name: "/default/orders/sub-a-dlq".to_string(),
            broker_addr: String::new(),
            topic_offset: 12,
        },
        payload: b"payload".to_vec().into(),
        publish_time: 0,
        producer_name: "p".to_string(),
        subscription_name: Some("sub-a".to_string()),
        attributes,
        schema_id: None,
        schema_version: None,
        routing_key: None,
        delivery_count: 0,
    };
    let req = ReplayDlqRequest {
        topic: "/default/orders".to_string(),
        subscription: "sub-a".to_string(),
        ..Default::default()
    };

    let replayed = prepare_replay(message, &req, "/default/orders/sub-a-dlq");

    assert_eq!(
        replayed.attributes.get("tenant").map(String::as_str),
        Some("acme")
    );
    assert!(!replayed.attributes.contains_key("x-original-subscription"));
    assert!(!replayed.attributes.contains_key("x-failure-reason"));
    assert_eq!(
        replayed
            .attributes
            .get("x-danube-replayed-from-dlq")
            .map(String::as_str),
        Some("/default/orders/sub-a-dlq")
    );
    assert_eq!(replayed.msg_id.topic_name, "/default/orders");
    assert_eq!(replayed.msg_id.topic_offset, 0);
    assert_eq!(replayed.subscription_name, None);
}
