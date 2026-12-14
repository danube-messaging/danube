use crate::avro::AvroValidator;
use crate::json::JsonValidator;
use crate::metadata::SchemaDefinition;
use anyhow::{anyhow, Result};
use std::fmt;

/// Validates message payloads (not schemas) against a registered schema.
pub trait PayloadValidator: Send + Sync + fmt::Debug {
    /// Validate one message payload.
    fn validate(&self, payload: &[u8]) -> Result<()>;

    /// The schema type name, e.g. `json_schema`.
    fn schema_type(&self) -> &str;
}

/// Bytes: anything goes.
#[derive(Debug)]
pub struct BytesValidator;

impl PayloadValidator for BytesValidator {
    fn validate(&self, _payload: &[u8]) -> Result<()> {
        Ok(())
    }
    fn schema_type(&self) -> &str {
        "bytes"
    }
}

/// String: valid UTF-8.
#[derive(Debug)]
pub struct StringValidator;

impl PayloadValidator for StringValidator {
    fn validate(&self, payload: &[u8]) -> Result<()> {
        std::str::from_utf8(payload).map_err(|e| anyhow!("invalid UTF-8 string: {}", e))?;
        Ok(())
    }
    fn schema_type(&self) -> &str {
        "string"
    }
}

/// Number: UTF-8 finite numeric text such as `42`, `-3.14`, `1e5`.
/// No surrounding whitespace, no `NaN` or `Infinity`.
#[derive(Debug)]
pub struct NumberValidator;

impl NumberValidator {
    /// Parse a number payload, shared with consumers that need the value.
    pub fn parse(payload: &[u8]) -> Result<f64> {
        let text = std::str::from_utf8(payload).map_err(|e| anyhow!("invalid number: {}", e))?;
        if text.is_empty() || text.trim() != text {
            return Err(anyhow!(
                "invalid number '{}': empty or surrounded by whitespace",
                text
            ));
        }
        let value: f64 = text
            .parse()
            .map_err(|_| anyhow!("invalid number '{}'", text))?;
        if !value.is_finite() {
            return Err(anyhow!("invalid number '{}': must be finite", text));
        }
        Ok(value)
    }
}

impl PayloadValidator for NumberValidator {
    fn validate(&self, payload: &[u8]) -> Result<()> {
        Self::parse(payload).map(|_| ())
    }
    fn schema_type(&self) -> &str {
        "number"
    }
}

/// Builds the payload validator for a schema definition.
pub struct ValidatorFactory;

impl ValidatorFactory {
    pub fn create(schema_def: &SchemaDefinition) -> Result<Box<dyn PayloadValidator>> {
        Ok(match schema_def {
            SchemaDefinition::Bytes => Box::new(BytesValidator),
            SchemaDefinition::String => Box::new(StringValidator),
            SchemaDefinition::Number => Box::new(NumberValidator),
            SchemaDefinition::Avro(avro) => Box::new(AvroValidator::new(&avro.raw_schema)?),
            SchemaDefinition::JsonSchema(json) => Box::new(JsonValidator::new(&json.raw_schema)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{AvroSchema, JsonSchemaDefinition};

    #[test]
    fn string_validator_rejects_invalid_utf8() {
        assert!(StringValidator.validate(b"valid utf-8").is_ok());
        assert!(StringValidator.validate(&[0xFF, 0xFE]).is_err());
    }

    #[test]
    fn number_validator_accepts_numeric_text() {
        for ok in ["42", "-3.14", "1e5", "0", "21.5", "-0.0001"] {
            assert!(NumberValidator.validate(ok.as_bytes()).is_ok(), "{}", ok);
        }
    }

    #[test]
    fn number_validator_rejects_everything_else() {
        let bad: [&[u8]; 9] = [
            b"",
            b"abc",
            b" 42",
            b"42\n",
            b"NaN",
            b"inf",
            b"-Infinity",
            &[0u8; 4],
            &[0xFF, 0xFE],
        ];
        for payload in bad {
            assert!(NumberValidator.validate(payload).is_err(), "{:?}", payload);
        }
    }

    #[test]
    fn factory_builds_the_matching_validator() {
        let json = SchemaDefinition::JsonSchema(JsonSchemaDefinition::new(
            r#"{"type": "string"}"#.into(),
            "fp".into(),
        ));
        assert_eq!(
            ValidatorFactory::create(&json).unwrap().schema_type(),
            "json_schema"
        );
        let avro = SchemaDefinition::Avro(AvroSchema::new(r#""string""#.into(), "fp".into()));
        assert_eq!(
            ValidatorFactory::create(&avro).unwrap().schema_type(),
            "avro"
        );
        assert_eq!(
            ValidatorFactory::create(&SchemaDefinition::Number)
                .unwrap()
                .schema_type(),
            "number"
        );
    }
}
