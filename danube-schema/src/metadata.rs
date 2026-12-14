//! Stored shapes of the schema registry.
//!
//! Raft layout (one copy of everything):
//! - `/schemas/{subject}/metadata`: [`SubjectMetadata`], small, rewritten on every change.
//! - `/schemas/{subject}/versions/{v}`: [`SchemaVersion`], the immutable version body.
//! - `/schemas/_index/by_id/{id}`: reverse index from schema id to subject.

use crate::types::{CompatibilityMode, SchemaType};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A parsed schema. Structured types keep the exact text that was registered.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SchemaDefinition {
    /// Opaque bytes, no validation.
    Bytes,
    /// UTF-8 text.
    String,
    /// UTF-8 finite numeric text.
    Number,
    /// Avro schema.
    Avro(AvroSchema),
    /// JSON Schema.
    JsonSchema(JsonSchemaDefinition),
}

impl SchemaDefinition {
    pub fn schema_type(&self) -> SchemaType {
        match self {
            SchemaDefinition::Bytes => SchemaType::Bytes,
            SchemaDefinition::String => SchemaType::String,
            SchemaDefinition::Number => SchemaType::Number,
            SchemaDefinition::Avro(_) => SchemaType::Avro,
            SchemaDefinition::JsonSchema(_) => SchemaType::JsonSchema,
        }
    }

    /// The schema bytes exactly as registered: the wire form of `schema_definition`.
    /// Empty for primitive types.
    pub fn raw_bytes(&self) -> &[u8] {
        match self {
            SchemaDefinition::Bytes | SchemaDefinition::String | SchemaDefinition::Number => &[],
            SchemaDefinition::Avro(avro) => avro.raw_schema.as_bytes(),
            SchemaDefinition::JsonSchema(json) => json.raw_schema.as_bytes(),
        }
    }

    /// Fingerprint of the canonical form, used to deduplicate registrations.
    pub fn fingerprint(&self) -> String {
        match self {
            SchemaDefinition::Bytes => "bytes".to_string(),
            SchemaDefinition::String => "string".to_string(),
            SchemaDefinition::Number => "number".to_string(),
            SchemaDefinition::Avro(avro) => avro.fingerprint.clone(),
            SchemaDefinition::JsonSchema(json) => json.fingerprint.clone(),
        }
    }
}

/// Avro schema representation
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AvroSchema {
    /// Avro schema JSON exactly as registered
    pub raw_schema: String,
    /// SHA-256 of the normalized schema
    pub fingerprint: String,
}

impl AvroSchema {
    pub fn new(raw_schema: String, fingerprint: String) -> Self {
        Self {
            raw_schema,
            fingerprint,
        }
    }
}

/// JSON Schema representation
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JsonSchemaDefinition {
    /// JSON Schema text exactly as registered
    pub raw_schema: String,
    /// SHA-256 of the canonical JSON (sorted keys, no whitespace)
    pub fingerprint: String,
}

impl JsonSchemaDefinition {
    pub fn new(raw_schema: String, fingerprint: String) -> Self {
        Self {
            raw_schema,
            fingerprint,
        }
    }
}

/// One immutable version of a subject, stored at `/schemas/{subject}/versions/{v}`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SchemaVersion {
    /// Version number (starts at 1, never reused within a subject)
    pub version: u32,
    pub schema_def: SchemaDefinition,
    pub fingerprint: String,
    /// Unix timestamp (seconds)
    pub created_at: u64,
    pub created_by: String,
    pub description: String,
    pub tags: Vec<String>,
}

impl SchemaVersion {
    pub fn new(
        version: u32,
        schema_def: SchemaDefinition,
        created_by: String,
        description: String,
        tags: Vec<String>,
    ) -> Self {
        Self {
            version,
            fingerprint: schema_def.fingerprint(),
            schema_def,
            created_at: now_secs(),
            created_by,
            description,
            tags,
        }
    }
}

/// Per-version entry kept in the subject metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VersionEntry {
    pub fingerprint: String,
    /// Soft-deleted: hidden from listings, latest resolution and dedupe, but the
    /// body stays readable by `(schema_id, version)` for data already stored.
    pub deleted: bool,
}

/// Subject metadata, stored at `/schemas/{subject}/metadata`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SubjectMetadata {
    /// Schema id, shared by every version of the subject
    pub id: u64,
    pub subject: String,
    pub schema_type: SchemaType,
    /// Highest non-deleted version, 0 when every version is soft-deleted
    pub latest_version: u32,
    pub compatibility_mode: CompatibilityMode,
    /// Every version that still has a stored body, soft-deleted ones included
    pub versions: BTreeMap<u32, VersionEntry>,
    pub created_at: u64,
    pub created_by: String,
    pub updated_at: u64,
}

impl SubjectMetadata {
    pub fn new(id: u64, subject: String, first: &SchemaVersion) -> Self {
        let now = now_secs();
        let mut versions = BTreeMap::new();
        versions.insert(
            first.version,
            VersionEntry {
                fingerprint: first.fingerprint.clone(),
                deleted: false,
            },
        );
        Self {
            id,
            subject,
            schema_type: first.schema_def.schema_type(),
            latest_version: first.version,
            compatibility_mode: CompatibilityMode::default(),
            versions,
            created_at: now,
            created_by: first.created_by.clone(),
            updated_at: now,
        }
    }

    /// Next version number: one past the highest ever stored, so numbers are never reused.
    pub fn next_version(&self) -> u32 {
        self.versions.keys().next_back().copied().unwrap_or(0) + 1
    }

    /// The active (non-deleted) version with this fingerprint, if any.
    pub fn active_version_with_fingerprint(&self, fingerprint: &str) -> Option<u32> {
        self.versions
            .iter()
            .find(|(_, e)| !e.deleted && e.fingerprint == fingerprint)
            .map(|(v, _)| *v)
    }

    pub fn active_versions(&self) -> impl DoubleEndedIterator<Item = u32> + '_ {
        self.versions
            .iter()
            .filter(|(_, e)| !e.deleted)
            .map(|(v, _)| *v)
    }

    pub fn has_active_versions(&self) -> bool {
        self.latest_version != 0
    }

    pub fn add_version(&mut self, version: &SchemaVersion) {
        self.versions.insert(
            version.version,
            VersionEntry {
                fingerprint: version.fingerprint.clone(),
                deleted: false,
            },
        );
        self.schema_type = version.schema_def.schema_type();
        self.touch();
    }

    pub fn set_deleted(&mut self, version: u32) {
        if let Some(entry) = self.versions.get_mut(&version) {
            entry.deleted = true;
        }
        self.touch();
    }

    pub fn remove_version(&mut self, version: u32) {
        self.versions.remove(&version);
        self.touch();
    }

    pub fn set_compatibility_mode(&mut self, mode: CompatibilityMode) {
        self.compatibility_mode = mode;
        self.updated_at = now_secs();
    }

    /// Recompute `latest_version` and bump `updated_at` after a change.
    fn touch(&mut self) {
        let latest = self.active_versions().next_back().unwrap_or(0);
        self.latest_version = latest;
        self.updated_at = now_secs();
    }
}

/// Result of a compatibility check
#[derive(Debug, Clone, PartialEq)]
pub struct CompatibilityResult {
    pub is_compatible: bool,
    pub errors: Vec<String>,
}

impl CompatibilityResult {
    pub fn compatible() -> Self {
        Self {
            is_compatible: true,
            errors: Vec::new(),
        }
    }

    pub fn incompatible(errors: Vec<String>) -> Self {
        Self {
            is_compatible: false,
            errors,
        }
    }
}

pub(crate) fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(v: u32, def: SchemaDefinition) -> SchemaVersion {
        SchemaVersion::new(v, def, "user".into(), format!("v{}", v), vec![])
    }

    fn json(text: &str) -> SchemaDefinition {
        SchemaDefinition::JsonSchema(JsonSchemaDefinition::new(
            text.into(),
            format!("fp:{}", text),
        ))
    }

    #[test]
    fn raw_bytes_are_the_registered_text() {
        let text = r#"{ "type": "object" }"#;
        assert_eq!(json(text).raw_bytes(), text.as_bytes());
        assert!(SchemaDefinition::Number.raw_bytes().is_empty());
    }

    #[test]
    fn latest_tracks_active_versions_and_numbers_are_never_reused() {
        let mut meta = SubjectMetadata::new(7, "s".into(), &version(1, json("a")));
        meta.add_version(&version(2, json("b")));
        assert_eq!(meta.latest_version, 2);

        meta.set_deleted(2);
        assert_eq!(meta.latest_version, 1);
        assert_eq!(
            meta.next_version(),
            3,
            "a soft-deleted version keeps its number"
        );
        assert_eq!(meta.active_version_with_fingerprint("fp:b"), None);

        meta.set_deleted(1);
        assert!(!meta.has_active_versions());
        assert_eq!(meta.next_version(), 3);

        meta.remove_version(2);
        meta.remove_version(1);
        assert_eq!(meta.next_version(), 1);
    }
}
