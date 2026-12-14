mod common;
use assert_cmd::assert::OutputAssertExt;
use common::*;
use predicates::prelude::PredicateBooleanExt;
use rand::Rng;
use std::fs;

/// Integration test for Schema Registry admin-only operations.
///
/// # Test Flow
///
/// This test validates admin-only schema configuration operations including:
///
/// 1. **Schema Registration** - Setup: Register a schema for testing
/// 2. **Get Compatibility Mode** - Retrieve current compatibility mode for a subject
/// 3. **Set Compatibility Mode** - Change compatibility mode (admin-only)
/// 4. **Topic Schema Configuration** - Configure topic schema settings (admin-only):
///    - Assign schema subject to topic
///    - Set validation policy (none/warn/enforce)
///    - Enable/disable payload validation
/// 5. **Get Topic Schema Config** - Retrieve topic's schema configuration
/// 6. **Update Validation Policy** - Change validation policy without changing schema
/// 7. **Schema Deletion** - Delete specific schema version (admin-only)
///
/// # What We Test
///
/// - Admin-only schema configuration via CLI
/// - Compatibility mode management (get/set)
/// - Topic-level validation policy configuration
/// - Schema version deletion
/// - JSON output format for configuration commands
/// - Proper error handling for invalid operations
///
/// # Architecture Validated
///
/// ```text
/// Admin CLI → Schema Registry Service (admin operations)
///     ├─→ GetCompatibilityMode → fetch from subject metadata
///     ├─→ SetCompatibilityMode → update subject metadata (admin-only)
///     ├─→ ConfigureTopicSchema → configure topic schema settings (admin-only)
///     ├─→ UpdateTopicValidationPolicy → update validation policy (admin-only)
///     ├─→ GetTopicSchemaConfig → retrieve topic schema config
///     └─→ DeleteSchemaVersion → delete version (admin-only)
///         ↓
///     ETCD Metadata
///         ├─→ /schemas/{subject}/compatibility
///         ├─→ /schemas/{subject}/versions/{version}
///         └─→ /schema_bindings/{namespace}/{name}
/// ```
#[test]
fn schema_admin_operations() {
    let ns = unique_ns();
    let topic = format!("/{}/admin-test-events", ns);
    let schema_subject = "admin-events-schema";

    // ============================================================================
    // SETUP: Create namespace and register test schema
    // ============================================================================
    create_ns(&ns);

    let schema_content = r#"{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "AdminTestEvent",
  "type": "object",
  "required": ["event_id", "action"],
  "properties": {
    "event_id": {
      "type": "string"
    },
    "action": {
      "type": "string"
    }
  }
}"#;

    let temp_dir = std::env::temp_dir();
    let schema_file = temp_dir.join(format!(
        "admin_test_schema_{}.json",
        rand::rng().random::<u32>()
    ));
    fs::write(&schema_file, schema_content).expect("write schema file");

    // Register initial schema
    let mut register_cmd = cli();
    register_cmd
        .args([
            "schema",
            "register",
            schema_subject,
            "--schema-type",
            "json_schema",
            "--file",
            schema_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    // ============================================================================
    // STEP 1: Get compatibility mode (should be default: backward)
    // Tests: schemas get-compatibility command
    // ============================================================================
    let mut get_compat_cmd = cli();
    get_compat_cmd
        .args([
            "schema",
            "get-compatibility",
            schema_subject,
            "--output",
            "json",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("backward"));

    // ============================================================================
    // STEP 2: Set compatibility mode to FULL (admin operation)
    // Tests: schemas set-compatibility command
    // ============================================================================
    let mut set_compat_cmd = cli();
    set_compat_cmd
        .args([
            "schema",
            "set-compatibility",
            schema_subject,
            "--mode",
            "full",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Compatibility mode of"))
        .stdout(predicates::str::contains("full"));

    // Verify the change
    let mut verify_compat_cmd = cli();
    verify_compat_cmd
        .args(["schema", "get-compatibility", schema_subject])
        .assert()
        .success()
        .stdout(predicates::str::contains("full"));

    // ============================================================================
    // STEP 3: Create topic and configure schema with validation policy
    // Tests: topic schema configure command (admin-only)
    // ============================================================================
    let mut create_topic_cmd = cli();
    create_topic_cmd
        .args(["topic", "create", &topic])
        .assert()
        .success();

    // Allow Raft propagation and Load Manager topic assignment
    std::thread::sleep(std::time::Duration::from_millis(500));

    let mut configure_cmd = cli();
    configure_cmd
        .args([
            "topic",
            "schema",
            "configure",
            &topic,
            "--subject",
            schema_subject,
            "--validation-policy",
            "enforce",
            "--enable-payload-validation",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Schema configuration set"))
        .stdout(predicates::str::contains(schema_subject))
        .stdout(predicates::str::contains("enforce"))
        .stdout(predicates::str::contains("enabled"));

    // ============================================================================
    // STEP 4: Get topic schema configuration
    // Tests: topic schema show command
    // ============================================================================
    let mut get_config_cmd = cli();
    let config_output = get_config_cmd
        .args(["topic", "schema", "show", &topic, "--output", "json"])
        .output()
        .expect("get schema config");

    assert!(config_output.status.success());
    let config_body = String::from_utf8(config_output.stdout).unwrap();
    let config: serde_json::Value = serde_json::from_str(&config_body).expect("valid JSON");

    assert_eq!(config["schema_subject"].as_str().unwrap(), schema_subject);
    assert_eq!(config["validation_policy"].as_str().unwrap(), "enforce");
    assert_eq!(config["enable_payload_validation"].as_bool().unwrap(), true);

    // ============================================================================
    // STEP 5: Update validation policy to WARN (without changing schema)
    // Tests: topic schema validation-policy command (admin-only)
    // ============================================================================
    let mut update_policy_cmd = cli();
    update_policy_cmd
        .args([
            "topic",
            "schema",
            "validation-policy",
            &topic,
            "--policy",
            "warn",
            "--enable-payload-validation",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Validation policy updated"))
        .stdout(predicates::str::contains("warn"));

    // Verify the policy change
    let mut verify_policy_cmd = cli();
    let verify_output = verify_policy_cmd
        .args(["topic", "schema", "show", &topic, "--output", "json"])
        .output()
        .expect("verify policy");

    let verify_body = String::from_utf8(verify_output.stdout).unwrap();
    let verify_config: serde_json::Value = serde_json::from_str(&verify_body).expect("valid JSON");
    assert_eq!(verify_config["validation_policy"].as_str().unwrap(), "warn");

    // ============================================================================
    // STEP 6: Test topic schema configure on topic without --enable-payload-validation
    // Tests: Default behavior when flag is not provided
    // ============================================================================
    let topic2 = format!("/{}/admin-test-events-2", ns);
    let mut create_topic2_cmd = cli();
    create_topic2_cmd
        .args(["topic", "create", &topic2])
        .assert()
        .success();

    // Allow Raft propagation and Load Manager topic assignment
    std::thread::sleep(std::time::Duration::from_millis(500));

    let mut configure2_cmd = cli();
    configure2_cmd
        .args([
            "topic",
            "schema",
            "configure",
            &topic2,
            "--subject",
            schema_subject,
            "--validation-policy",
            "none",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("disabled"));

    // ============================================================================
    // STEP 7: Register a second version and then delete it (admin operation)
    // Tests: schemas delete command with --confirm flag
    // ============================================================================
    let schema_v2 = r#"{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "AdminTestEvent",
  "type": "object",
  "required": ["event_id", "action"],
  "properties": {
    "event_id": {
      "type": "string"
    },
    "action": {
      "type": "string"
    },
    "metadata": {
      "type": "string"
    }
  }
}"#;

    let schema_v2_file = temp_dir.join(format!(
        "admin_test_schema_v2_{}.json",
        rand::rng().random::<u32>()
    ));
    fs::write(&schema_v2_file, schema_v2).expect("write schema v2 file");

    let mut register_v2_cmd = cli();
    register_v2_cmd
        .args([
            "schema",
            "register",
            schema_subject,
            "--schema-type",
            "json_schema",
            "--file",
            schema_v2_file.to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Version: 2"));

    // Delete version 2
    let mut delete_cmd = cli();
    delete_cmd
        .args([
            "schema",
            "delete",
            schema_subject,
            "--version",
            "2",
            "--confirm",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("version 2 of"))
        .stdout(predicates::str::contains("soft-deleted"));

    // A soft-deleted version is hidden from `versions` but still readable by number
    cli()
        .args(["schema", "versions", schema_subject, "--output", "json"])
        .assert()
        .success()
        .stdout(predicates::str::contains("\"version\": 1"))
        .stdout(predicates::str::contains("\"version\": 2").not());
    cli()
        .args([
            "schema",
            "get",
            "--subject",
            schema_subject,
            "--version",
            "2",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Version: 2"));

    // The subject is bound to two topics: a permanent delete needs --force
    cli()
        .args([
            "schema",
            "delete",
            schema_subject,
            "--permanent",
            "--confirm",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("used by"));

    // ============================================================================
    // STEP 8: Test error handling - delete without --confirm flag
    // Tests: Safety mechanism for dangerous operations
    // ============================================================================
    let mut delete_no_confirm_cmd = cli();
    delete_no_confirm_cmd
        .args(["schema", "delete", schema_subject, "--version", "1"])
        .assert()
        .failure(); // Should fail without --confirm

    // ============================================================================
    // CLEANUP: Remove test artifacts
    // ============================================================================
    fs::remove_file(&schema_file).ok();
    fs::remove_file(&schema_v2_file).ok();

    let mut delete_topic = cli();
    delete_topic
        .args(["topic", "delete", &topic])
        .assert()
        .success();

    let mut delete_topic2 = cli();
    delete_topic2
        .args(["topic", "delete", &topic2])
        .assert()
        .success();

    delete_ns(&ns);
}
