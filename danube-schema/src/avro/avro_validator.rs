use crate::validator::PayloadValidator;
use anyhow::{anyhow, Result};
use std::io::Cursor;

/// Validates raw Avro datum bytes (`to_avro_datum`) against a schema.
///
/// Danube carries `(schema_id, schema_version)` in the message metadata, so payloads
/// never embed the schema: no Object Container File header, no magic byte.
#[derive(Debug)]
pub struct AvroValidator {
    schema: apache_avro::Schema,
}

impl AvroValidator {
    pub fn new(raw_schema: &str) -> Result<Self> {
        let schema = apache_avro::Schema::parse_str(raw_schema)
            .map_err(|e| anyhow!("failed to parse Avro schema: {}", e))?;
        Ok(Self { schema })
    }
}

impl PayloadValidator for AvroValidator {
    fn validate(&self, data: &[u8]) -> Result<()> {
        let mut cursor = Cursor::new(data);
        apache_avro::from_avro_datum(&self.schema, &mut cursor, None)
            .map_err(|e| anyhow!("invalid Avro datum: {}", e))?;
        let read = cursor.position() as usize;
        if read != data.len() {
            return Err(anyhow!(
                "invalid Avro datum: {} trailing bytes after the record",
                data.len() - read
            ));
        }
        Ok(())
    }

    fn schema_type(&self) -> &str {
        "avro"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::{Record, Value};

    const USER: &str = r#"{
        "type": "record", "name": "User",
        "fields": [ {"name": "name", "type": "string"}, {"name": "age", "type": "int"} ]
    }"#;

    fn encode(name: &str, age: i32) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(USER).unwrap();
        let mut record = Record::new(&schema).unwrap();
        record.put("name", name);
        record.put("age", age);
        apache_avro::to_avro_datum(&schema, record).unwrap()
    }

    #[test]
    fn accepts_a_valid_datum() {
        let v = AvroValidator::new(USER).unwrap();
        v.validate(&encode("ana", 31)).unwrap();
    }

    #[test]
    fn rejects_truncated_payload() {
        let v = AvroValidator::new(USER).unwrap();
        let bytes = encode("ana", 31);
        assert!(v.validate(&bytes[..bytes.len() - 1]).is_err());
        assert!(v.validate(&[]).is_err());
    }

    #[test]
    fn rejects_trailing_bytes() {
        let v = AvroValidator::new(USER).unwrap();
        let mut bytes = encode("ana", 31);
        bytes.extend_from_slice(&[1, 2, 3]);
        let err = v.validate(&bytes).unwrap_err().to_string();
        assert!(err.contains("trailing"), "{}", err);
    }

    #[test]
    fn rejects_datum_of_another_shape() {
        let v = AvroValidator::new(USER).unwrap();
        // A lone boolean `true` is one byte (1): decoding a string length from it
        // reads past the end.
        let other = apache_avro::Schema::parse_str(r#""boolean""#).unwrap();
        let bytes = apache_avro::to_avro_datum(&other, Value::Boolean(true)).unwrap();
        assert!(v.validate(&bytes).is_err());
    }

    #[test]
    fn rejects_object_container_file() {
        let v = AvroValidator::new(USER).unwrap();
        let schema = apache_avro::Schema::parse_str(USER).unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        let mut record = Record::new(&schema).unwrap();
        record.put("name", "ana");
        record.put("age", 31);
        writer.append(record).unwrap();
        let ocf = writer.into_inner().unwrap();
        assert!(
            v.validate(&ocf).is_err(),
            "OCF framing is not the wire format"
        );
    }
}
