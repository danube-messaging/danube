use super::*;

fn edge(name: &str, online: bool, last_heartbeat: u64) -> EdgeSummary {
    EdgeSummary {
        name: name.into(),
        online,
        last_heartbeat,
        registered_at: 0,
        config_version: 3,
        topic_count: 2,
    }
}

#[test]
fn ago_picks_a_readable_unit() {
    assert_eq!(ago(1_000, 1_042), "42s ago");
    assert_eq!(ago(1_000, 1_000 + 6 * 60), "6m ago");
    assert_eq!(ago(0, 3 * 3600), "3h ago");
    assert_eq!(ago(0, 2 * 86_400), "2d ago");
    assert_eq!(ago(2_000, 1_000), "0s ago", "clock skew is not negative");
}

#[test]
fn list_table_aligns_and_shows_state() {
    let out = list_table(
        &[edge("plant-7", true, 990), edge("warehouse-east", false, 0)],
        1_000,
    );
    let lines: Vec<_> = out.lines().collect();
    assert!(lines[0].starts_with("NAME            STATE"), "{out}");
    assert!(
        lines[1].starts_with("plant-7         online   10s ago"),
        "{out}"
    );
    assert!(lines[2].contains("stale"), "{out}");
    assert_eq!(list_table(&[], 0), "No edges registered.\n");
}

#[test]
fn status_text_lists_topics_with_their_schema() {
    let topics = vec![
        EdgeTopicStatus {
            topic: "/plant-7/ingest".into(),
            ..Default::default()
        },
        EdgeTopicStatus {
            topic: "/plant-7/telemetry".into(),
            schema_subject: Some("telemetry-events".into()),
            schema_version: Some(2),
            schema_id: Some(4),
        },
    ];
    let out = status_text(&edge("plant-7", true, 990), &topics, 1_000);
    assert!(
        out.starts_with("Edge plant-7: online (last seen 10s ago"),
        "{out}"
    );
    assert!(out.contains("  /plant-7/ingest  no schema\n"), "{out}");
    assert!(
        out.contains("  /plant-7/telemetry  schema telemetry-events v2\n"),
        "{out}"
    );
}

#[test]
fn json_uses_state_words() {
    let v = summary_json(&edge("plant-7", false, 5));
    assert_eq!(v["state"], "stale");
    assert_eq!(v["topic_count"], 2);
}
