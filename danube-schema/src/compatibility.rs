use crate::avro::AvroCompatibilityChecker;
use crate::json::JsonCompatibilityChecker;
use crate::metadata::{CompatibilityResult, SchemaDefinition};
use crate::types::CompatibilityMode;
use anyhow::Result;

/// Compatibility checker for schema evolution, dispatching on the schema type.
#[derive(Debug, Clone, Default)]
pub struct CompatibilityChecker;

impl CompatibilityChecker {
    pub fn new() -> Self {
        Self
    }

    pub fn check(
        &self,
        old: &SchemaDefinition,
        new: &SchemaDefinition,
        mode: CompatibilityMode,
    ) -> Result<CompatibilityResult> {
        if matches!(mode, CompatibilityMode::None) {
            return Ok(CompatibilityResult::compatible());
        }
        match (old, new) {
            (SchemaDefinition::Avro(old), SchemaDefinition::Avro(new)) => {
                AvroCompatibilityChecker::new().check(old, new, mode)
            }
            (SchemaDefinition::JsonSchema(old), SchemaDefinition::JsonSchema(new)) => {
                JsonCompatibilityChecker::new().check(old, new, mode)
            }
            (old, new) if old.schema_type() == new.schema_type() => {
                Ok(CompatibilityResult::compatible())
            }
            (old, new) => Ok(CompatibilityResult::incompatible(vec![format!(
                "schema type changed from {} to {}",
                old.schema_type(),
                new.schema_type()
            )])),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn different_schema_types_are_incompatible() {
        let result = CompatibilityChecker::new()
            .check(
                &SchemaDefinition::String,
                &SchemaDefinition::Number,
                CompatibilityMode::Backward,
            )
            .unwrap();
        assert!(!result.is_compatible);
    }
}
