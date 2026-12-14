use crate::metadata::JsonSchemaDefinition;
use anyhow::{anyhow, Result};
use sha2::{Digest, Sha256};

/// Handler for JSON schemas
pub struct JsonHandler;

impl JsonHandler {
    /// Parse and validate a JSON Schema from raw bytes
    pub fn parse(raw_schema_bytes: &[u8]) -> Result<JsonSchemaDefinition> {
        let raw_schema = std::str::from_utf8(raw_schema_bytes)
            .map_err(|e| anyhow!("Invalid UTF-8 in JSON schema: {}", e))?
            .to_string();

        let schema_value: serde_json::Value = serde_json::from_str(&raw_schema)
            .map_err(|e| anyhow!("Invalid JSON in schema: {}", e))?;

        jsonschema::validator_for(&schema_value)
            .map_err(|e| anyhow!("Invalid JSON Schema: {}", e))?;

        let fingerprint = Self::compute_fingerprint(&raw_schema);
        Ok(JsonSchemaDefinition::new(raw_schema, fingerprint))
    }

    /// Compute SHA-256 fingerprint of a schema
    pub fn compute_fingerprint(raw_schema: &str) -> String {
        let canonical = Self::canonicalize(raw_schema).unwrap_or_else(|_| raw_schema.to_string());
        let mut hasher = Sha256::new();
        hasher.update(canonical.as_bytes());
        let result = hasher.finalize();
        format!("sha256:{}", hex::encode(result))
    }

    fn canonicalize(raw_schema: &str) -> Result<String> {
        let value: serde_json::Value = serde_json::from_str(raw_schema)
            .map_err(|e| anyhow!("Failed to parse JSON for canonicalization: {}", e))?;
        serde_json::to_string(&value).map_err(|e| anyhow!("Failed to serialize JSON: {}", e))
    }

    #[allow(dead_code)]
    pub fn validate(raw_schema: &str) -> Result<()> {
        let schema_value: serde_json::Value =
            serde_json::from_str(raw_schema).map_err(|e| anyhow!("Invalid JSON: {}", e))?;
        jsonschema::validator_for(&schema_value)
            .map_err(|e| anyhow!("Invalid JSON Schema: {}", e))?;
        Ok(())
    }

    #[allow(dead_code)]
    pub fn extract_title(schema: &JsonSchemaDefinition) -> Option<String> {
        let value: serde_json::Value = serde_json::from_str(&schema.raw_schema).ok()?;
        value.get("title")?.as_str().map(|s| s.to_string())
    }

    #[allow(dead_code)]
    pub fn extract_description(schema: &JsonSchemaDefinition) -> Option<String> {
        let value: serde_json::Value = serde_json::from_str(&schema.raw_schema).ok()?;
        value.get("description")?.as_str().map(|s| s.to_string())
    }

    #[allow(dead_code)]
    pub fn get_draft_version(schema: &JsonSchemaDefinition) -> Option<String> {
        let value: serde_json::Value = serde_json::from_str(&schema.raw_schema).ok()?;
        value.get("$schema")?.as_str().map(|s| s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_JSON_SCHEMA: &str = r#"{
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "User",
        "type": "object",
        "properties": {
            "name": { "type": "string" },
            "age": { "type": "integer", "minimum": 0 }
        },
        "required": ["name"]
    }"#;

    const MALFORMED_JSON: &str = r#"{
        "type": "object",
        "properties": {
    }"#;

    #[test]
    fn test_parse_valid_schema_generates_fingerprint() {
        let result = JsonHandler::parse(VALID_JSON_SCHEMA.as_bytes());
        assert!(result.is_ok());
        let schema = result.unwrap();
        assert!(!schema.fingerprint.is_empty());
        assert!(schema.fingerprint.starts_with("sha256:"));
    }

    #[test]
    fn test_parse_malformed_json_returns_error() {
        let result = JsonHandler::parse(MALFORMED_JSON.as_bytes());
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Invalid JSON"));
    }

    #[test]
    fn test_fingerprint_consistency_for_deduplication() {
        let fp1 = JsonHandler::compute_fingerprint(VALID_JSON_SCHEMA);
        let fp2 = JsonHandler::compute_fingerprint(VALID_JSON_SCHEMA);
        assert_eq!(fp1, fp2);
    }

    #[test]
    fn test_different_schemas_have_different_fingerprints() {
        let schema1 = r#"{"type": "object", "properties": {"x": {"type": "integer"}}}"#;
        let schema2 = r#"{"type": "object", "properties": {"y": {"type": "string"}}}"#;
        let fp1 = JsonHandler::compute_fingerprint(schema1);
        let fp2 = JsonHandler::compute_fingerprint(schema2);
        assert_ne!(fp1, fp2);
    }

    #[test]
    fn test_canonicalization_normalizes_whitespace() {
        let schema_pretty = r#"{
            "type": "object",
            "properties": { "name": { "type": "string" } }
        }"#;
        let schema_compact = r#"{"type":"object","properties":{"name":{"type":"string"}}}"#;
        let fp1 = JsonHandler::compute_fingerprint(schema_pretty);
        let fp2 = JsonHandler::compute_fingerprint(schema_compact);
        assert_eq!(fp1, fp2);
    }

    #[test]
    fn fingerprint_ignores_key_order() {
        // Guards against `serde_json/preserve_order` being turned on by feature
        // unification: canonical JSON must sort keys.
        assert_eq!(
            JsonHandler::compute_fingerprint(r#"{"b":1,"a":2}"#),
            JsonHandler::compute_fingerprint(r#"{"a":2,"b":1}"#)
        );
    }

    // Schemas come from clients. Compiling one must never read files on the broker
    // host or make network requests (jsonschema's resolve-file / resolve-http).

    #[test]
    fn file_ref_is_not_resolved() {
        let target = std::env::temp_dir().join(format!(
            "danube-schema-ref-{}-{}.json",
            std::process::id(),
            line!()
        ));
        std::fs::write(&target, r#"{"type": "string"}"#).unwrap();
        let schema = format!(r#"{{"$ref": "file://{}"}}"#, target.display());

        let result = JsonHandler::parse(schema.as_bytes());
        let _ = std::fs::remove_file(&target);
        assert!(
            result.is_err(),
            "a file:// $ref must not be resolved from the broker's disk"
        );
    }

    #[test]
    fn http_ref_makes_no_request() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_done = done.clone();
        let server = std::thread::spawn(move || {
            // Accept until the schema has been compiled (any fetch happens inside parse).
            while !server_done.load(std::sync::atomic::Ordering::SeqCst) {
                if let Ok((mut stream, _)) = listener.accept() {
                    stream.set_nonblocking(false).unwrap();
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf);
                    let body = r#"{"type": "string"}"#;
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    return true;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            false
        });

        let schema = format!(r#"{{"$ref": "http://{}/schema.json"}}"#, addr);
        let result = JsonHandler::parse(schema.as_bytes());
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        let contacted = server.join().unwrap();
        assert!(!contacted, "compiling a schema must not make HTTP requests");
        assert!(result.is_err(), "an http:// $ref must not be resolved");
    }

    #[test]
    fn local_refs_still_work() {
        let schema = r##"{
            "definitions": { "name": { "type": "string" } },
            "type": "object",
            "properties": { "name": { "$ref": "#/definitions/name" } }
        }"##;
        JsonHandler::parse(schema.as_bytes()).expect("internal $ref must keep working");
        let validator = crate::json::json_validator::JsonValidator::new(schema).unwrap();
        use crate::validator::PayloadValidator;
        assert!(validator.validate(br#"{"name": "a"}"#).is_ok());
        assert!(validator.validate(br#"{"name": 1}"#).is_err());
    }
}
