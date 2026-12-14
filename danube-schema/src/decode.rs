//! Decode a payload into JSON for display and export (`danube consume`, lakehouse).

use crate::metadata::SchemaDefinition;
use anyhow::{anyhow, Result};
use serde_json::Value;
use std::io::Cursor;

/// Decode `payload` with its registered schema.
///
/// - `json_schema`: the JSON document
/// - `avro`: the raw datum, as JSON (trailing bytes are an error)
/// - `string`: a JSON string
/// - `number`: a JSON number
/// - `bytes`: an error; there is no JSON form
pub fn decode_to_json(def: &SchemaDefinition, payload: &[u8]) -> Result<Value> {
    match def {
        SchemaDefinition::JsonSchema(_) => {
            serde_json::from_slice(payload).map_err(|e| anyhow!("invalid JSON payload: {}", e))
        }
        SchemaDefinition::Avro(avro) => {
            let schema = apache_avro::Schema::parse_str(&avro.raw_schema)
                .map_err(|e| anyhow!("failed to parse Avro schema: {}", e))?;
            decode_avro(&schema, payload)
        }
        SchemaDefinition::String => std::str::from_utf8(payload)
            .map(|s| Value::String(s.to_string()))
            .map_err(|e| anyhow!("invalid UTF-8 string: {}", e)),
        SchemaDefinition::Number => parse_number(payload).map(Value::from),
        SchemaDefinition::Bytes => Err(anyhow!("a bytes payload has no JSON form")),
    }
}

/// Decode one raw Avro datum into JSON.
pub fn decode_avro(schema: &apache_avro::Schema, payload: &[u8]) -> Result<Value> {
    let mut cursor = Cursor::new(payload);
    let value = apache_avro::from_avro_datum(schema, &mut cursor, None)
        .map_err(|e| anyhow!("invalid Avro datum: {}", e))?;
    let read = cursor.position() as usize;
    if read != payload.len() {
        return Err(anyhow!(
            "invalid Avro datum: {} trailing bytes after the record",
            payload.len() - read
        ));
    }
    Value::try_from(value).map_err(|e| anyhow!("Avro value has no JSON form: {}", e))
}

/// Encode a JSON value as one raw Avro datum (`danube produce` with an Avro
/// subject). JSON numbers, strings and objects are resolved against the schema,
/// so `{"age": 31}` fits an `int` field and a record.
pub fn encode_json_as_avro(raw_schema: &str, json: &Value) -> Result<Vec<u8>> {
    let schema = apache_avro::Schema::parse_str(raw_schema)
        .map_err(|e| anyhow!("failed to parse Avro schema: {}", e))?;
    let value = apache_avro::types::Value::from(json.clone())
        .resolve(&schema)
        .map_err(|e| anyhow!("JSON does not match the Avro schema: {}", e))?;
    apache_avro::to_avro_datum(&schema, value).map_err(|e| anyhow!("Avro encoding failed: {}", e))
}

/// Parse `number` payload text (UTF-8, no whitespace, finite).
pub fn parse_number(payload: &[u8]) -> Result<f64> {
    crate::validator::NumberValidator::parse(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::AvroSchema;

    #[test]
    fn decodes_each_type() {
        assert_eq!(
            decode_to_json(&SchemaDefinition::String, b"hi").unwrap(),
            Value::from("hi")
        );
        assert_eq!(
            decode_to_json(&SchemaDefinition::Number, b"21.5").unwrap(),
            Value::from(21.5)
        );
        assert!(decode_to_json(&SchemaDefinition::Number, b" 1").is_err());
        assert!(decode_to_json(&SchemaDefinition::Bytes, b"x").is_err());

        let raw = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}"#;
        let schema = apache_avro::Schema::parse_str(raw).unwrap();
        let mut record = apache_avro::types::Record::new(&schema).unwrap();
        record.put("a", 7);
        let bytes = apache_avro::to_avro_datum(&schema, record).unwrap();
        let def = SchemaDefinition::Avro(AvroSchema::new(raw.to_string(), String::new()));
        assert_eq!(
            decode_to_json(&def, &bytes).unwrap(),
            serde_json::json!({"a": 7})
        );
    }

    #[test]
    fn json_round_trips_through_avro() {
        let raw = r#"{"type":"record","name":"U","fields":[
            {"name":"name","type":"string"},{"name":"age","type":"int"},
            {"name":"note","type":["null","string"],"default":null}]}"#;
        let input = serde_json::json!({"name": "ana", "age": 31, "note": null});
        let bytes = encode_json_as_avro(raw, &input).unwrap();
        let def = SchemaDefinition::Avro(AvroSchema::new(raw.to_string(), String::new()));
        assert_eq!(decode_to_json(&def, &bytes).unwrap(), input);
        assert!(encode_json_as_avro(raw, &serde_json::json!({"name": "ana"})).is_err());
    }
}
