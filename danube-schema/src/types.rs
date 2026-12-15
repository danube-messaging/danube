use crate::error::{SchemaError, SchemaResult};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Supported schema types. Each has exactly one wire spelling (see [`SchemaType::as_str`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaType {
    /// Opaque bytes, no validation.
    Bytes,
    /// UTF-8 text.
    String,
    /// UTF-8 finite numeric text, e.g. `42`, `-3.14`, `1e5`.
    Number,
    /// Avro record, payloads are raw Avro datum bytes.
    Avro,
    /// JSON Schema (Draft-07), payloads are JSON documents.
    JsonSchema,
}

impl SchemaType {
    pub const ALL: [SchemaType; 5] = [
        SchemaType::JsonSchema,
        SchemaType::Avro,
        SchemaType::String,
        SchemaType::Number,
        SchemaType::Bytes,
    ];

    pub const fn as_str(&self) -> &'static str {
        match self {
            SchemaType::Bytes => "bytes",
            SchemaType::String => "string",
            SchemaType::Number => "number",
            SchemaType::Avro => "avro",
            SchemaType::JsonSchema => "json_schema",
        }
    }

    /// Parse the wire spelling. Unknown names, including `protobuf`, are rejected.
    pub fn parse(s: &str) -> SchemaResult<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == s)
            .ok_or_else(|| {
                SchemaError::InvalidArgument(format!(
                    "unsupported schema type '{}'; use json_schema, avro, string, number, or bytes",
                    s
                ))
            })
    }

    /// Primitive types carry no schema text.
    pub const fn is_primitive(&self) -> bool {
        matches!(
            self,
            SchemaType::Bytes | SchemaType::String | SchemaType::Number
        )
    }
}

impl fmt::Display for SchemaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Compatibility modes for schema evolution
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CompatibilityMode {
    /// No compatibility checking
    None,
    /// New schema can read data written with old schema (most common)
    #[default]
    Backward,
    /// Old schema can read data written with new schema
    Forward,
    /// Both backward and forward compatible (safest)
    Full,
}

impl CompatibilityMode {
    pub const fn as_str(&self) -> &'static str {
        match self {
            CompatibilityMode::None => "none",
            CompatibilityMode::Backward => "backward",
            CompatibilityMode::Forward => "forward",
            CompatibilityMode::Full => "full",
        }
    }

    pub fn parse(s: &str) -> SchemaResult<Self> {
        match s {
            "none" => Ok(CompatibilityMode::None),
            "backward" => Ok(CompatibilityMode::Backward),
            "forward" => Ok(CompatibilityMode::Forward),
            "full" => Ok(CompatibilityMode::Full),
            _ => Err(SchemaError::InvalidArgument(format!(
                "invalid compatibility mode '{}'; use none, backward, forward, or full",
                s
            ))),
        }
    }
}

impl fmt::Display for CompatibilityMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validation policy for topics
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ValidationPolicy {
    /// No validation
    #[default]
    None,
    /// Validate and log warnings; never reject a message
    Warn,
    /// Validate and reject invalid messages
    Enforce,
}

impl fmt::Display for ValidationPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl ValidationPolicy {
    pub const fn as_str(&self) -> &'static str {
        match self {
            ValidationPolicy::None => "none",
            ValidationPolicy::Warn => "warn",
            ValidationPolicy::Enforce => "enforce",
        }
    }

    pub fn parse(s: &str) -> SchemaResult<Self> {
        match s {
            "none" => Ok(ValidationPolicy::None),
            "warn" => Ok(ValidationPolicy::Warn),
            "enforce" => Ok(ValidationPolicy::Enforce),
            _ => Err(SchemaError::InvalidArgument(format!(
                "invalid validation policy '{}'; use none, warn, or enforce",
                s
            ))),
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            ValidationPolicy::None => 0,
            ValidationPolicy::Warn => 1,
            ValidationPolicy::Enforce => 2,
        }
    }

    pub fn from_u8(val: u8) -> Self {
        match val {
            1 => ValidationPolicy::Warn,
            2 => ValidationPolicy::Enforce,
            _ => ValidationPolicy::None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_type_has_one_spelling() {
        for t in SchemaType::ALL {
            assert_eq!(SchemaType::parse(t.as_str()).unwrap(), t);
        }
        for alias in ["json", "JSON_SCHEMA", "json-schema", "int64", "double"] {
            assert!(
                SchemaType::parse(alias).is_err(),
                "{} must be rejected",
                alias
            );
        }
    }

    #[test]
    fn protobuf_is_rejected_with_guidance() {
        let err = SchemaType::parse("protobuf").unwrap_err().to_string();
        assert!(err.contains("unsupported schema type 'protobuf'"));
        assert!(err.contains("json_schema, avro"));
    }

    #[test]
    fn modes_and_policies_round_trip() {
        for m in ["none", "backward", "forward", "full"] {
            assert_eq!(CompatibilityMode::parse(m).unwrap().as_str(), m);
        }
        assert!(CompatibilityMode::parse("FULL").is_err());
        for p in ["none", "warn", "enforce"] {
            let parsed = ValidationPolicy::parse(p).unwrap();
            assert_eq!(parsed.as_str(), p);
            assert_eq!(ValidationPolicy::from_u8(parsed.to_u8()), parsed);
        }
        assert!(ValidationPolicy::parse("strict").is_err());
    }
}
