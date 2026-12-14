//! Table-driven tests: each fixture file under `tests/fixtures/json_compat/` holds
//! cases `{ name, old, new, backward, forward }`. Full is checked as both.

use super::*;
use std::path::Path;

fn schema(value: &Value) -> JsonSchemaDefinition {
    JsonSchemaDefinition::new(value.to_string(), "fp".into())
}

fn compatible(old: &Value, new: &Value, mode: CompatibilityMode) -> (bool, Vec<String>) {
    let r = JsonCompatibilityChecker::new()
        .check(&schema(old), &schema(new), mode)
        .unwrap();
    (r.is_compatible, r.errors)
}

#[test]
fn fixture_table() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/json_compat");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no fixtures in {}", dir.display());

    let mut failures = Vec::new();
    let mut count = 0;
    for file in files {
        let cases: Vec<Value> =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        for case in cases {
            count += 1;
            let name = format!(
                "{}::{}",
                file.file_name().unwrap().to_string_lossy(),
                case["name"].as_str().unwrap()
            );
            let expect_backward = case["backward"].as_bool().unwrap();
            let expect_forward = case["forward"].as_bool().unwrap();
            let expectations = [
                (CompatibilityMode::Backward, expect_backward),
                (CompatibilityMode::Forward, expect_forward),
                (CompatibilityMode::Full, expect_backward && expect_forward),
                (CompatibilityMode::None, true),
            ];
            for (mode, expected) in expectations {
                let (got, errors) = compatible(&case["old"], &case["new"], mode);
                if got != expected {
                    failures.push(format!(
                        "{} [{:?}]: expected compatible={}, got {} {:?}",
                        name, mode, expected, got, errors
                    ));
                }
            }
        }
    }
    assert!(count > 20, "only {} fixture cases", count);
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn errors_name_the_direction_and_path() {
    let old = serde_json::json!({"type": "object", "properties": {"a": {"type": "object", "properties": {"b": {"type": "integer"}}}}});
    let new = serde_json::json!({"type": "object", "properties": {"a": {"type": "object", "properties": {"b": {"type": "string"}}}}});
    let (ok, errors) = compatible(&old, &new, CompatibilityMode::Backward);
    assert!(!ok);
    assert!(
        errors[0].starts_with("backward incompatible at /properties/a/properties/b:"),
        "{:?}",
        errors
    );
}

#[test]
fn unsupported_construct_names_the_keyword() {
    let old = serde_json::json!({"oneOf": [{"type": "string"}, {"type": "integer"}]});
    let new = serde_json::json!({"oneOf": [{"type": "string"}]});
    let (ok, errors) = compatible(&old, &new, CompatibilityMode::Backward);
    assert!(!ok);
    assert!(
        errors[0].contains("unsupported construct 'oneOf'"),
        "{:?}",
        errors
    );
    assert!(errors[0].contains("compatibility mode none"));
}
