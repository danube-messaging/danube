//! Heartbeat schema diff: what the cloud tells an edge, and that it
//! remembers what it told.

use std::collections::HashMap;

use danube_core::edge_proto::{EdgeChangeType, ResolvedSchema};

use super::{record_told, schema_changes};
use crate::edge_service::edge_registry::{EdgeState, EdgeTopicState};

const TOPIC: &str = "/edge1/telemetry";
const SUBJECT: &str = "telemetry-events";

fn schema(fingerprint: &str) -> ResolvedSchema {
    ResolvedSchema {
        subject: SUBJECT.into(),
        schema_id: 7,
        schema_version: 1,
        schema_type: "json_schema".into(),
        schema_definition: b"{}".to_vec(),
        fingerprint: fingerprint.into(),
        ..Default::default()
    }
}

/// An edge registered while the subject did not exist yet.
fn registered_without_schema() -> EdgeState {
    EdgeState {
        config_version: 1,
        registered_at: 0,
        last_heartbeat: 0,
        topics: HashMap::from([(
            TOPIC.to_string(),
            EdgeTopicState {
                schema_subject: Some(SUBJECT.into()),
                schema_id: None,
                schema_version: None,
                schema_fingerprint: None,
            },
        )]),
    }
}

fn kinds(state: &EdgeState, current: Option<ResolvedSchema>) -> Vec<EdgeChangeType> {
    let resolved = HashMap::from([(SUBJECT.to_string(), current)]);
    schema_changes(&state.topics, &resolved)
        .iter()
        .map(|c| EdgeChangeType::try_from(c.change_type).unwrap())
        .collect()
}

/// Apply a heartbeat as the service does: diff, then record what was told.
fn heartbeat(state: &mut EdgeState, current: Option<ResolvedSchema>) -> Vec<EdgeChangeType> {
    let resolved = HashMap::from([(SUBJECT.to_string(), current)]);
    let changes = schema_changes(&state.topics, &resolved);
    record_told(state, &changes);
    changes
        .iter()
        .map(|c| EdgeChangeType::try_from(c.change_type).unwrap())
        .collect()
}

#[test]
fn schema_registered_after_the_edge_is_sent_once() {
    let mut state = registered_without_schema();
    assert!(
        kinds(&state, None).is_empty(),
        "still missing: nothing to say"
    );
    assert_eq!(
        heartbeat(&mut state, Some(schema("A"))),
        [EdgeChangeType::SchemaUpdated]
    );
    assert!(
        heartbeat(&mut state, Some(schema("A"))).is_empty(),
        "not repeated"
    );
}

#[test]
fn schema_removed_then_recreated_identically_is_sent_again() {
    let mut state = registered_without_schema();
    heartbeat(&mut state, Some(schema("A")));

    assert_eq!(heartbeat(&mut state, None), [EdgeChangeType::SchemaRemoved]);
    assert!(heartbeat(&mut state, None).is_empty(), "removal told once");
    // Same content, same fingerprint: before, the cloud compared with the
    // fingerprint stored at registration and said nothing.
    assert_eq!(
        heartbeat(&mut state, Some(schema("A"))),
        [EdgeChangeType::SchemaUpdated]
    );
}

#[test]
fn new_schema_version_is_sent() {
    let mut state = registered_without_schema();
    heartbeat(&mut state, Some(schema("A")));
    assert_eq!(
        heartbeat(&mut state, Some(schema("B"))),
        [EdgeChangeType::SchemaUpdated]
    );
}
