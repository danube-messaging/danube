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
}
