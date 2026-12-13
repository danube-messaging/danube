use super::*;

const GOOD: &str = r##"
topic_mappings:
  - mqtt_pattern: "sensors/+/telemetry"
    danube_topic: "/plant-7/telemetry"
    schema_subject: "telemetry-events"
    validation_policy: enforce
    extract_attributes: { device_id: "$1" }
  - mqtt_pattern: "#"
    danube_topic: "/plant-7/ingest"
"##;

fn problems(yaml: &str) -> String {
    parse(yaml, "plant-7").unwrap_err()
}

#[test]
fn a_good_file_gives_its_mappings_in_order() {
    let m = parse(GOOD, "plant-7").unwrap();
    assert_eq!(m.len(), 2);
    assert_eq!(m[0].danube_topic, "/plant-7/telemetry");
    assert_eq!(m[0].extract_attributes["device_id"], "$1");
    assert_eq!(m[1].mqtt_pattern, "#");
    assert_eq!(m[1].validation_policy, None);
}

#[test]
fn unknown_keys_are_errors() {
    let err = problems(
        "topic_mappings:\n  - mqtt_pattern: a\n    danube_topic: /plant-7/a\n    schema: x\n",
    );
    assert!(err.contains("unknown field `schema`"), "{err}");
    let err = problems("mappings: []\n");
    assert!(err.contains("unknown field `mappings`"), "{err}");
}

#[test]
fn every_problem_is_reported_at_once() {
    let err = problems(
        r##"
topic_mappings:
  - mqtt_pattern: "devices/#/temp"
    danube_topic: "/other-edge/temp"
  - mqtt_pattern: "a/+"
    danube_topic: "/plant-7/{id}"
    validation_policy: strict
  - mqtt_pattern: "a/+"
    danube_topic: "/plant-7/a"
    validation_policy: enforce
    extract_attributes: { device: "$2", site: "x" }
"##,
    );
    for expected in [
        "mapping 1 ('devices/#/temp'): mqtt_pattern: '#' must be the last level",
        "mapping 1 ('devices/#/temp'): danube_topic '/other-edge/temp': must be under /plant-7/",
        "mapping 2 ('a/+'): danube_topic '/plant-7/{id}': must be a fixed topic",
        "mapping 2 ('a/+'): validation_policy 'strict' is not one of: none, enforce",
        "mapping 3 ('a/+'): the same mqtt_pattern is mapped twice",
        "mapping 3 ('a/+'): validation_policy enforce needs a schema_subject",
        "mapping 3 ('a/+'): extract_attributes.device: '$2' is not $1 (the pattern's one '+')",
        "mapping 3 ('a/+'): extract_attributes.site: 'x' is not $1 (the pattern's one '+')",
    ] {
        assert!(err.contains(expected), "missing `{expected}` in\n{err}");
    }
    assert_eq!(err.lines().count(), 8, "{err}");
}

#[test]
fn an_empty_list_points_to_the_default() {
    assert!(problems("topic_mappings: []\n").contains("leave out --edge-config"));
}

#[test]
fn a_topic_must_be_a_valid_name() {
    let err = problems("topic_mappings:\n  - mqtt_pattern: a\n    danube_topic: \"/plant-7/\"\n");
    assert!(err.contains("not a valid topic name"), "{err}");
}

#[test]
fn load_names_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plant-7.yaml");
    std::fs::write(&path, "topic_mappings: []\n").unwrap();
    let err = load(&path, "plant-7").unwrap_err().to_string();
    assert!(err.starts_with("invalid --edge-config '"), "{err}");
    let err = load(&dir.path().join("missing.yaml"), "plant-7")
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("cannot read --edge-config"), "{err}");
}

#[test]
fn mappings_to_one_topic_must_agree_on_schema_and_policy() {
    let same = r##"
topic_mappings:
  - mqtt_pattern: "sensors/#"
    danube_topic: "/plant-7/ingest"
  - mqtt_pattern: "meters/#"
    danube_topic: "/plant-7/ingest"
  - mqtt_pattern: "a/+"
    danube_topic: "/plant-7/t"
    schema_subject: "t"
    validation_policy: Enforce
  - mqtt_pattern: "b/+"
    danube_topic: "/plant-7/t"
    schema_subject: "t"
    validation_policy: enforce
"##;
    assert_eq!(
        parse(same, "plant-7").unwrap().len(),
        4,
        "same settings: fine"
    );

    let err = problems(
        r##"
topic_mappings:
  - mqtt_pattern: "a/#"
    danube_topic: "/plant-7/t"
  - mqtt_pattern: "b/#"
    danube_topic: "/plant-7/t"
    schema_subject: "t"
    validation_policy: enforce
  - mqtt_pattern: "c/#"
    danube_topic: "/plant-7/t"
    schema_subject: "other"
"##,
    );
    assert!(
        err.contains("mapping 2 ('b/#'): danube_topic '/plant-7/t' has schema 't' and validation enforce here, but none and none in mapping 1"),
        "{err}"
    );
    assert!(
        err.contains("mapping 3 ('c/#')"),
        "every disagreeing mapping: {err}"
    );
}

#[test]
fn braces_in_a_pattern_point_to_the_wildcards() {
    for pattern in ["sensors/{id}/temp", "sensors/{device}/temp"] {
        let err = problems(&format!(
            "topic_mappings:\n  - mqtt_pattern: \"{pattern}\"\n    danube_topic: /plant-7/t\n"
        ));
        assert!(
            err.contains("braces are not wildcards: use '+'"),
            "{pattern}: {err}"
        );
    }
}

#[test]
fn captures_without_a_plus_and_an_empty_subject() {
    let err = problems(
        r##"
topic_mappings:
  - mqtt_pattern: "sensors/temp"
    danube_topic: "/plant-7/t"
    schema_subject: "  "
    extract_attributes: { device_id: "$1" }
  - mqtt_pattern: "x/+"
    danube_topic: "/plant-7/x"
    extract_attributes: { d: "$2" }
"##,
    );
    assert!(
        err.contains("'$1' captures nothing: the pattern has no '+' level"),
        "{err}"
    );
    assert!(err.contains("schema_subject is empty"), "{err}");
    assert!(
        err.contains("'$2' is not $1 (the pattern's one '+')"),
        "{err}"
    );
    assert!(!err.contains("$1..$0"), "{err}");
}
