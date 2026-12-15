//! Schema registry storage in the metadata store (Raft in the broker, memory in tests).
//!
//! Reads are plain key lookups. Every write that touches more than one key goes
//! through [`SchemaResources::commit`], one atomic metadata-store transaction.

use crate::error::{SchemaError, SchemaResult};
use crate::metadata::{SchemaVersion, SubjectMetadata};
use danube_core::metadata::{MetaOptions, MetadataStore, TxnCondition, TxnOp};
use serde_json::Value;
use std::sync::Arc;

/// Base path for all schema data in the metadata store.
pub static BASE_SCHEMAS_PATH: &str = "/schemas";
const SCHEMA_ID_COUNTER: &str = "/schemas/_global/next_schema_id";

pub fn metadata_path(subject: &str) -> String {
    format!("{}/{}/metadata", BASE_SCHEMAS_PATH, subject)
}

pub fn version_path(subject: &str, version: u32) -> String {
    format!("{}/{}/versions/{}", BASE_SCHEMAS_PATH, subject, version)
}

pub fn index_path(schema_id: u64) -> String {
    format!("{}/_index/by_id/{}", BASE_SCHEMAS_PATH, schema_id)
}

/// Subject metadata together with the exact stored value, used as the
/// compare-and-swap expectation of the next write.
#[derive(Debug, Clone)]
pub struct StoredSubject {
    pub meta: SubjectMetadata,
    pub raw: Value,
}

/// SchemaResources reads and writes schema data in the metadata store.
#[derive(Clone)]
pub struct SchemaResources {
    store: Arc<dyn MetadataStore>,
}

impl std::fmt::Debug for SchemaResources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaResources").finish()
    }
}

impl SchemaResources {
    pub fn new(store: Arc<dyn MetadataStore>) -> Self {
        SchemaResources { store }
    }

    pub async fn get_subject(&self, subject: &str) -> SchemaResult<Option<StoredSubject>> {
        let Some(raw) = self
            .store
            .get(&metadata_path(subject), MetaOptions::None)
            .await?
        else {
            return Ok(None);
        };
        let meta = serde_json::from_value(raw.clone())?;
        Ok(Some(StoredSubject { meta, raw }))
    }

    /// Subject metadata, or `NotFound`.
    pub async fn require_subject(&self, subject: &str) -> SchemaResult<StoredSubject> {
        self.get_subject(subject)
            .await?
            .ok_or_else(|| SchemaError::NotFound(format!("subject '{}' not found", subject)))
    }

    /// Schema id of a subject that has at least one active version.
    pub async fn get_schema_id(&self, subject: &str) -> Option<u64> {
        match self.get_subject(subject).await {
            Ok(Some(s)) if s.meta.has_active_versions() => Some(s.meta.id),
            _ => None,
        }
    }

    pub async fn get_version(
        &self,
        subject: &str,
        version: u32,
    ) -> SchemaResult<Option<SchemaVersion>> {
        match self
            .store
            .get(&version_path(subject, version), MetaOptions::None)
            .await?
        {
            Some(value) => Ok(Some(serde_json::from_value(value)?)),
            None => Ok(None),
        }
    }

    pub async fn subject_by_id(&self, schema_id: u64) -> SchemaResult<Option<String>> {
        let value = self
            .store
            .get(&index_path(schema_id), MetaOptions::None)
            .await?;
        Ok(value.and_then(|v| v.get("subject")?.as_str().map(String::from)))
    }

    /// All subject names (soft-deleted ones included), skipping reserved `_` entries.
    pub async fn list_subject_names(&self) -> SchemaResult<Vec<String>> {
        let prefix = format!("{}/", BASE_SCHEMAS_PATH);
        let keys = self.store.get_childrens(BASE_SCHEMAS_PATH).await?;
        let mut subjects: Vec<String> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter_map(|rest| rest.strip_suffix("/metadata"))
            .filter(|subject| !subject.starts_with('_') && !subject.contains('/'))
            .map(String::from)
            .collect();
        subjects.sort();
        subjects.dedup();
        Ok(subjects)
    }

    pub async fn allocate_schema_id(&self) -> SchemaResult<u64> {
        Ok(self.store.allocate_monotonic_id(SCHEMA_ID_COUNTER).await?)
    }

    /// Apply `ops` atomically if every condition holds. `false` means a concurrent
    /// writer changed one of the keys first; the caller re-reads and retries.
    pub async fn commit(
        &self,
        conditions: Vec<TxnCondition>,
        ops: Vec<TxnOp>,
    ) -> SchemaResult<bool> {
        Ok(self.store.transaction(conditions, ops).await?)
    }
}

/// Write ops for the registry, built next to the paths they use.
pub(crate) mod ops {
    use super::*;

    pub fn put_metadata(meta: &SubjectMetadata) -> SchemaResult<TxnOp> {
        Ok(TxnOp::Put {
            key: metadata_path(&meta.subject),
            value: serde_json::to_value(meta)?,
        })
    }

    pub fn put_version(subject: &str, version: &SchemaVersion) -> SchemaResult<TxnOp> {
        Ok(TxnOp::Put {
            key: version_path(subject, version.version),
            value: serde_json::to_value(version)?,
        })
    }

    pub fn put_index(schema_id: u64, subject: &str) -> TxnOp {
        TxnOp::Put {
            key: index_path(schema_id),
            value: serde_json::json!({ "subject": subject, "schema_id": schema_id }),
        }
    }

    pub fn delete(key: String) -> TxnOp {
        TxnOp::Delete { key }
    }

    /// The stored subject metadata must still be exactly what we read.
    pub fn unchanged(stored: &StoredSubject) -> TxnCondition {
        TxnCondition::equals(metadata_path(&stored.meta.subject), stored.raw.clone())
    }
}
