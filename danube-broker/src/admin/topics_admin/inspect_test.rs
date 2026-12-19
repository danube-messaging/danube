use super::infer_draft07_schema_from_json_samples;

#[test]
fn test_infer_draft07_schema_merges_samples_and_optional_nullable_fields() {
    let samples = vec![
        serde_json::json!({"id": 1, "name": "alice", "meta": {"ok": true}, "tags": ["a"]}),
        serde_json::json!({"id": 2, "name": serde_json::Value::Null, "score": 9.5, "tags": ["b"]}),
    ];
    let schema = infer_draft07_schema_from_json_samples(&samples);
    assert_eq!(
        schema.get("$schema").and_then(|v| v.as_str()),
        Some("http://json-schema.org/draft-07/schema#")
    );
    let props = schema
        .get("properties")
        .and_then(|v| v.as_object())
        .unwrap();
    assert_eq!(props.get("id").unwrap().get("type").unwrap(), "integer");
    assert_eq!(props.get("score").unwrap().get("type").unwrap(), "number");

    let name_types = props
        .get("name")
        .unwrap()
        .get("type")
        .unwrap()
        .as_array()
        .unwrap();
    assert!(name_types.iter().any(|v| v == "null"));
    assert!(name_types.iter().any(|v| v == "string"));

    let req = schema.get("required").unwrap().as_array().unwrap();
    let req_keys: Vec<&str> = req.iter().filter_map(|v| v.as_str()).collect();
    assert!(req_keys.contains(&"id"));
    assert!(req_keys.contains(&"name"));
    assert!(req_keys.contains(&"tags"));
    // score and meta only appeared in 1 of 2 samples -> must not be required
    assert!(!req_keys.contains(&"score"));
    assert!(!req_keys.contains(&"meta"));
}
