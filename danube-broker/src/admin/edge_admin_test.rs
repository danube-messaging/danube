use std::collections::HashMap;

use super::*;
use crate::edge_service::edge_registry::EdgeTopicState;

fn state(last_heartbeat: u64) -> EdgeState {
    let mut topics = HashMap::new();
    topics.insert(
        "/plant-7/telemetry".to_string(),
        EdgeTopicState {
            schema_subject: Some("telemetry-events".into()),
            schema_id: Some(4),
            schema_version: Some(2),
            schema_fingerprint: Some("fp".into()),
        },
    );
    topics.insert(
        "/plant-7/ingest".to_string(),
        EdgeTopicState {
            schema_subject: None,
            schema_id: None,
            schema_version: None,
            schema_fingerprint: None,
        },
    );
    EdgeState {
        config_version: 3,
        registered_at: 100,
        last_heartbeat,
        topics,
    }
}

#[test]
fn summary_counts_topics_and_tells_online_from_stale() {
    let s = summary("plant-7".into(), &state(1_000), 1_000 + 60);
    assert!(s.online);
    assert_eq!(
        (s.topic_count, s.config_version, s.registered_at),
        (2, 3, 100)
    );
    let s = summary(
        "plant-7".into(),
        &state(1_000),
        1_000 + EDGE_STALE_AFTER_SECS,
    );
    assert!(!s.online);
}

#[test]
fn topics_are_sorted_with_their_schema() {
    let topics = topic_statuses(&state(0));
    assert_eq!(topics[0].topic, "/plant-7/ingest");
    assert_eq!(topics[0].schema_subject, None);
    assert_eq!(topics[1].topic, "/plant-7/telemetry");
    assert_eq!(
        topics[1].schema_subject.as_deref(),
        Some("telemetry-events")
    );
    assert_eq!(
        (topics[1].schema_version, topics[1].schema_id),
        (Some(2), Some(4))
    );
}

#[test]
fn an_online_edge_is_removed_only_with_force() {
    let online = state(1_000);
    let err = refuse_online("plant-7", &online, 1_030, false).unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(err.message().contains("--force"), "{}", err.message());
    assert!(refuse_online("plant-7", &online, 1_030, true).is_ok());
    assert!(refuse_online("plant-7", &online, 1_000 + EDGE_STALE_AFTER_SECS, false).is_ok());
}
