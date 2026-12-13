use super::*;
use std::time::Duration;

const FULL_CONFIG: &str = r##"
edge:
  edge_name: "test-edge"
  cluster_url: "http://cluster:6650"
  token: "secret"
  heartbeat_interval_ms: 15000

replicator:
  batch_size: 50
  batch_timeout_ms: 2000

mqtt:
  listener: "0.0.0.0:1884"
  topic_mappings:
    - mqtt_pattern: "device/+/telemetry"
      danube_topic: "/test-edge/telemetry"
      schema_subject: "telemetry-events"
      extract_attributes:
        device_id: "$1"
    - mqtt_pattern: "#"
      danube_topic: "/test-edge/mqtt"
  ingestion:
    batch_size: 200
    batch_timeout_ms: 750
"##;

const MINIMAL_CONFIG: &str = r#"
edge:
  edge_name: "edge-minimal"
  cluster_url: "http://localhost:6650"
"#;

#[test]
fn parse_full_config() {
    let config = EdgeConfig::from_str(FULL_CONFIG).expect("parse full config");

    assert_eq!(config.edge.edge_name, "test-edge");
    assert_eq!(config.edge.cluster_url, "http://cluster:6650");
    assert_eq!(config.edge.token.expose(), "secret");
    assert_eq!(config.edge.heartbeat_interval_ms, 15000);
    assert_eq!(
        config.edge.heartbeat_interval(),
        Duration::from_millis(15000)
    );

    assert_eq!(config.replicator.batch_size, 50);
    assert_eq!(config.replicator.batch_timeout_ms, 2000);
    assert_eq!(
        config.replicator.batch_timeout(),
        Duration::from_millis(2000)
    );

    let mqtt = config.mqtt.as_ref().expect("mqtt section present");
    assert_eq!(mqtt.listener, "0.0.0.0:1884");
    assert_eq!(mqtt.topic_mappings.len(), 2);
    assert_eq!(mqtt.topic_mappings[0].mqtt_pattern, "device/+/telemetry");
    assert_eq!(mqtt.topic_mappings[0].danube_topic, "/test-edge/telemetry");
    assert_eq!(
        mqtt.topic_mappings[0].schema_subject,
        Some("telemetry-events".to_string())
    );
    assert_eq!(
        mqtt.topic_mappings[0].extract_attributes.get("device_id"),
        Some(&"$1".to_string())
    );
    // Catch-all has no schema
    assert_eq!(mqtt.topic_mappings[1].schema_subject, None);
    assert_eq!(mqtt.ingestion.batch_size, 200);
    assert_eq!(mqtt.ingestion.batch_timeout_ms, 750);
}

#[test]
fn parse_minimal_config_uses_defaults() {
    let config = EdgeConfig::from_str(MINIMAL_CONFIG).expect("parse minimal config");

    assert_eq!(config.edge.edge_name, "edge-minimal");
    assert_eq!(config.edge.cluster_url, "http://localhost:6650");
    assert_eq!(config.edge.token.expose(), ""); // default empty
    assert_eq!(config.edge.heartbeat_interval_ms, 30_000); // default

    // Replicator uses defaults
    // (few, large batches: 1000 messages, 2 s deadline, 1 MiB)
    assert_eq!(config.replicator.batch_size, 1000);
    assert_eq!(config.replicator.batch_timeout_ms, 2000);
    assert_eq!(config.replicator.max_batch_bytes, 1024 * 1024);

    // No MQTT section
    assert!(config.mqtt.is_none());
}

#[test]
fn mqtt_danube_topics_deduplicates() {
    let yaml = r#"
edge:
  edge_name: "e1"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "a/+"
      danube_topic: "/e1/data"
    - mqtt_pattern: "b/+"
      danube_topic: "/e1/data"
    - mqtt_pattern: "c/+"
      danube_topic: "/e1/other"
"#;
    let config = EdgeConfig::from_str(yaml).unwrap();
    let topics = config.mqtt_danube_topics();

    assert_eq!(topics, vec!["/e1/data", "/e1/other"]);
}

#[test]
fn mqtt_danube_topics_empty_without_mqtt() {
    let config = EdgeConfig::from_str(MINIMAL_CONFIG).unwrap();
    assert!(config.mqtt_danube_topics().is_empty());
}

#[test]
fn mqtt_defaults_applied() {
    let yaml = r##"
edge:
  edge_name: "e1"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "#"
      danube_topic: "/e1/all"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    let mqtt = config.mqtt.unwrap();

    assert_eq!(mqtt.listener, "0.0.0.0:1883"); // default
    assert_eq!(mqtt.ingestion.batch_size, 100); // default
    assert_eq!(mqtt.ingestion.batch_timeout_ms, 500); // default
    assert_eq!(mqtt.max_payload_size, 262_144); // default: 256 KB
    assert_eq!(mqtt.max_connections, 10_000); // default
}

#[test]
fn topic_declarations_deduplicates_with_schema() {
    let yaml = r##"
edge:
  edge_name: "e1"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "a/+"
      danube_topic: "/e1/data"
      schema_subject: "data-events"
    - mqtt_pattern: "b/+"
      danube_topic: "/e1/data"
      schema_subject: "data-events"
    - mqtt_pattern: "#"
      danube_topic: "/e1/raw"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    let decls = config.topic_declarations();

    // Deduplicated: 2 unique topics
    assert_eq!(decls.len(), 2);
    assert_eq!(decls[0].0, "/e1/data");
    assert_eq!(decls[0].1, Some("data-events".to_string()));
    assert_eq!(decls[1].0, "/e1/raw");
    assert_eq!(decls[1].1, None);
}

#[test]
fn topic_declarations_empty_without_mqtt() {
    let config = EdgeConfig::from_str(MINIMAL_CONFIG).unwrap();
    assert!(config.topic_declarations().is_empty());
}

#[test]
fn zero_yaml_builds_single_ingest_topic_config() {
    let config = EdgeConfig::zero_yaml(
        "edge1".to_string(),
        "http://127.0.0.1:6650".to_string(),
        "0.0.0.0:1883".to_string(),
        Default::default(),
    );

    assert_eq!(config.edge.edge_name, "edge1");
    assert_eq!(config.edge.cluster_url, "http://127.0.0.1:6650");
    let mqtt = config.mqtt.as_ref().expect("mqtt section present");
    assert_eq!(mqtt.listener, "0.0.0.0:1883");
    assert_eq!(mqtt.topic_mappings.len(), 1);
    assert_eq!(mqtt.topic_mappings[0].mqtt_pattern, "#");
    assert_eq!(mqtt.topic_mappings[0].danube_topic, "/edge1/ingest");
}

// --- Namespace validation tests ---

#[test]
fn validate_namespaces_all_valid() {
    let yaml = r##"
edge:
  edge_name: "edge1"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "a/+"
      danube_topic: "/edge1/data"
    - mqtt_pattern: "#"
      danube_topic: "/edge1/raw"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    assert!(
        config.validate_namespaces().is_empty(),
        "all topics under /edge1/ should be valid"
    );
}

#[test]
fn validate_namespaces_rejects_wrong_namespace() {
    let yaml = r##"
edge:
  edge_name: "edge1"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "a/+"
      danube_topic: "/edge2/data"
    - mqtt_pattern: "#"
      danube_topic: "/default/sneaky"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    let violations = config.validate_namespaces();
    assert_eq!(violations.len(), 2);
    assert!(violations.contains(&"/edge2/data".to_string()));
    assert!(violations.contains(&"/default/sneaky".to_string()));
}

#[test]
fn validate_namespaces_mixed_valid_and_invalid() {
    let yaml = r##"
edge:
  edge_name: "factory-01"
  cluster_url: "http://localhost:6650"
mqtt:
  topic_mappings:
    - mqtt_pattern: "sensors/#"
      danube_topic: "/factory-01/telemetry"
    - mqtt_pattern: "alerts/#"
      danube_topic: "/other-edge/alerts"
    - mqtt_pattern: "#"
      danube_topic: "/factory-01/raw"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    let violations = config.validate_namespaces();
    assert_eq!(violations, vec!["/other-edge/alerts"]);
}

#[test]
fn validate_namespaces_no_mqtt_section() {
    let config = EdgeConfig::from_str(MINIMAL_CONFIG).unwrap();
    assert!(config.validate_namespaces().is_empty());
}

#[test]
fn cloud_tls_defaults_to_none_and_parses_from_yaml() {
    let config = EdgeConfig::from_str(MINIMAL_CONFIG).unwrap();
    assert_eq!(config.edge.tls, CloudTls::default());
    let yaml = r##"
edge:
  edge_name: "factory-01"
  cluster_url: "https://cloud:6650"
  tls:
    ca_cert: "/etc/danube/ca.pem"
"##;
    let config = EdgeConfig::from_str(yaml).unwrap();
    assert_eq!(
        config.edge.tls.ca_cert.as_deref(),
        Some("/etc/danube/ca.pem")
    );
    assert!(config.edge.tls.validate().is_ok());
}

#[test]
fn cloud_tls_client_certificate_needs_key_and_ca() {
    let s = |v: &str| Some(v.to_string());
    let ok = CloudTls {
        ca_cert: s("ca"),
        cert: s("c"),
        key: s("k"),
    };
    assert!(ok.validate().is_ok());
    let no_key = CloudTls {
        ca_cert: s("ca"),
        cert: s("c"),
        key: None,
    };
    assert!(no_key
        .validate()
        .unwrap_err()
        .to_string()
        .contains("needs its key"));
    let no_cert = CloudTls {
        ca_cert: s("ca"),
        cert: None,
        key: s("k"),
    };
    assert!(no_cert
        .validate()
        .unwrap_err()
        .to_string()
        .contains("needs its certificate"));
    let no_ca = CloudTls {
        ca_cert: None,
        cert: s("c"),
        key: s("k"),
    };
    assert!(no_ca.validate().unwrap_err().to_string().contains("CA"));
}

#[test]
fn topic_rule_syntax_is_checked() {
    for ok in [
        "devices/{id}/#",
        "#",
        "+/telemetry",
        "plant-7/{id}",
        "a/+/+/b",
        "dev-{id}/#",
    ] {
        assert!(validate_topic_filter(ok).is_ok(), "{ok}");
    }
    for bad in [
        "",
        "devices/#/temp",
        "devices/x#",
        "devices/{id}+/temp",
        "a+/b",
        "devices/{ID}/#",
        "devices/{id/#",
    ] {
        assert!(validate_topic_filter(bad).is_err(), "{bad}");
    }
    // validate() applies it, so the edge does not start with a bad rule.
    let auth = MqttAuth {
        mode: MqttAuthMode::Jwt,
        jwt_secret: Some("s".into()),
        allowed_topics: Some("devices/#/temp".into()),
    };
    let err = auth.validate(None).unwrap_err().to_string();
    assert!(err.contains("'#' must be the last level"), "{err}");
}

#[test]
fn debug_output_redacts_the_cloud_token() {
    let config = EdgeConfig::from_str(FULL_CONFIG).unwrap();
    let out = format!("{config:?}");
    assert!(!out.contains("secret\""), "{out}");
    assert!(out.contains("<redacted>"));
}
