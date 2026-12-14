use crate::metadata::{AvroSchema, CompatibilityResult};
use crate::types::CompatibilityMode;
use anyhow::{anyhow, Result};
use apache_avro::schema_compatibility::SchemaCompatibility;
use apache_avro::Schema;

/// Avro compatibility, delegated to the Avro resolution rules of `apache_avro`.
///
/// - Backward: the new schema can read data written with the old one.
/// - Forward: the old schema can read data written with the new one.
/// - Full: both.
#[derive(Debug, Default)]
pub struct AvroCompatibilityChecker;

impl AvroCompatibilityChecker {
    pub fn new() -> Self {
        Self
    }

    pub fn check(
        &self,
        old: &AvroSchema,
        new: &AvroSchema,
        mode: CompatibilityMode,
    ) -> Result<CompatibilityResult> {
        let old = Schema::parse_str(&old.raw_schema)
            .map_err(|e| anyhow!("stored Avro schema does not parse: {}", e))?;
        let new = Schema::parse_str(&new.raw_schema)
            .map_err(|e| anyhow!("new Avro schema does not parse: {}", e))?;

        let mut errors = Vec::new();
        if matches!(mode, CompatibilityMode::Backward | CompatibilityMode::Full) {
            if let Err(e) = SchemaCompatibility::can_read(&old, &new) {
                errors.push(format!(
                    "backward incompatible: the new schema cannot read data written with the old one: {}",
                    e
                ));
            }
        }
        if matches!(mode, CompatibilityMode::Forward | CompatibilityMode::Full) {
            if let Err(e) = SchemaCompatibility::can_read(&new, &old) {
                errors.push(format!(
                    "forward incompatible: the old schema cannot read data written with the new one: {}",
                    e
                ));
            }
        }
        Ok(if errors.is_empty() {
            CompatibilityResult::compatible()
        } else {
            CompatibilityResult::incompatible(errors)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn avro(text: &str) -> AvroSchema {
        AvroSchema::new(text.to_string(), "fp".to_string())
    }

    fn check(old: &str, new: &str, mode: CompatibilityMode) -> CompatibilityResult {
        AvroCompatibilityChecker::new()
            .check(&avro(old), &avro(new), mode)
            .unwrap()
    }

    const V1: &str = r#"{"type":"record","name":"User","fields":[
        {"name":"name","type":"string"},{"name":"age","type":"int"}]}"#;

    #[test]
    fn adding_field_with_default_is_fully_compatible() {
        let v2 = r#"{"type":"record","name":"User","fields":[
            {"name":"name","type":"string"},{"name":"age","type":"int"},
            {"name":"email","type":"string","default":""}]}"#;
        assert!(check(V1, v2, CompatibilityMode::Full).is_compatible);
    }

    #[test]
    fn adding_field_without_default_breaks_backward() {
        let v2 = r#"{"type":"record","name":"User","fields":[
            {"name":"name","type":"string"},{"name":"age","type":"int"},
            {"name":"email","type":"string"}]}"#;
        assert!(!check(V1, v2, CompatibilityMode::Backward).is_compatible);
        assert!(check(V1, v2, CompatibilityMode::Forward).is_compatible);
    }

    #[test]
    fn changing_field_type_int_to_string_is_rejected() {
        let v2 = r#"{"type":"record","name":"User","fields":[
            {"name":"name","type":"string"},{"name":"age","type":"string"}]}"#;
        for mode in [
            CompatibilityMode::Backward,
            CompatibilityMode::Forward,
            CompatibilityMode::Full,
        ] {
            assert!(!check(V1, v2, mode).is_compatible, "{:?}", mode);
        }
    }

    #[test]
    fn int_to_long_promotion_is_backward_only() {
        let v2 = r#"{"type":"record","name":"User","fields":[
            {"name":"name","type":"string"},{"name":"age","type":"long"}]}"#;
        assert!(check(V1, v2, CompatibilityMode::Backward).is_compatible);
        assert!(!check(V1, v2, CompatibilityMode::Forward).is_compatible);
    }

    #[test]
    fn narrowing_a_union_breaks_backward() {
        let old = r#"{"type":"record","name":"R","fields":[{"name":"x","type":["null","string","int"]}]}"#;
        let new =
            r#"{"type":"record","name":"R","fields":[{"name":"x","type":["null","string"]}]}"#;
        assert!(!check(old, new, CompatibilityMode::Backward).is_compatible);
        assert!(check(old, new, CompatibilityMode::Forward).is_compatible);
    }

    #[test]
    fn removing_field_without_default_breaks_forward() {
        let v2 = r#"{"type":"record","name":"User","fields":[{"name":"name","type":"string"}]}"#;
        assert!(check(V1, v2, CompatibilityMode::Backward).is_compatible);
        assert!(!check(V1, v2, CompatibilityMode::Forward).is_compatible);
    }
}
