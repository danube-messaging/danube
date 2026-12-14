//! The schema registry: registration, lookup, compatibility and deletion.
//!
//! Every write is one metadata-store transaction conditioned on the subject metadata
//! read just before. If a concurrent writer got there first, the write is retried on
//! fresh state, so concurrent registrations dedupe or get distinct versions, and a
//! version body can never be overwritten.

use crate::avro::AvroHandler;
use crate::compatibility::CompatibilityChecker;
use crate::error::{SchemaError, SchemaResult};
use crate::json::JsonHandler;
use crate::metadata::{CompatibilityResult, SchemaDefinition, SchemaVersion, SubjectMetadata};
use crate::resources::{metadata_path, ops, version_path, SchemaResources, StoredSubject};
use crate::types::{CompatibilityMode, SchemaType};
use danube_core::metadata::TxnCondition;
use tracing::info;

/// Largest accepted schema definition. Schemas live in Raft (ADR 0001, 0011).
pub const MAX_SCHEMA_BYTES: usize = 256 * 1024;
/// Longest accepted subject name.
pub const MAX_SUBJECT_LEN: usize = 255;
/// Attempts before a write gives up under contention.
const MAX_ATTEMPTS: usize = 10;

/// Outcome of [`SchemaRegistry::register_schema`].
#[derive(Debug, Clone)]
pub struct RegisterOutcome {
    pub schema_id: u64,
    pub version: u32,
    /// `false` when an identical active version already existed.
    pub is_new_version: bool,
    pub fingerprint: String,
}

/// A subject together with one of its versions.
#[derive(Debug, Clone)]
pub struct ResolvedSchema {
    pub subject: SubjectMetadata,
    pub version: SchemaVersion,
}

/// Outcome of a delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteOutcome {
    /// The subject itself is gone (its last version was permanently deleted).
    pub subject_removed: bool,
}

/// Core schema registry managing all schemas in the cluster
#[derive(Debug, Clone)]
pub struct SchemaRegistry {
    storage: SchemaResources,
    compatibility: CompatibilityChecker,
}

impl SchemaRegistry {
    pub fn new(storage: SchemaResources) -> Self {
        Self {
            storage,
            compatibility: CompatibilityChecker::new(),
        }
    }

    pub fn resources(&self) -> &SchemaResources {
        &self.storage
    }

    /// Register a schema under `subject`, or return the existing active version with
    /// the same fingerprint.
    ///
    /// - A new subject gets a fresh `schema_id` and version 1.
    /// - A subject whose versions are all soft-deleted keeps its `schema_id`, continues
    ///   at `max_version + 1` and skips the compatibility check (nothing active to break).
    pub async fn register_schema(
        &self,
        subject: &str,
        schema_type: &str,
        definition: &[u8],
        description: String,
        created_by: String,
        tags: Vec<String>,
    ) -> SchemaResult<RegisterOutcome> {
        validate_subject(subject)?;
        let schema_def = parse_schema(schema_type, definition)?;
        let fingerprint = schema_def.fingerprint();
        let mut allocated_id = None;

        for _ in 0..MAX_ATTEMPTS {
            let committed = match self.storage.get_subject(subject).await? {
                None => {
                    let id = match allocated_id {
                        Some(id) => id,
                        None => *allocated_id.insert(self.storage.allocate_schema_id().await?),
                    };
                    let first = SchemaVersion::new(
                        1,
                        schema_def.clone(),
                        created_by.clone(),
                        description.clone(),
                        tags.clone(),
                    );
                    let meta = SubjectMetadata::new(id, subject.to_string(), &first);
                    let conditions = vec![
                        TxnCondition::absent(metadata_path(subject)),
                        TxnCondition::absent(version_path(subject, 1)),
                    ];
                    let writes = vec![
                        ops::put_metadata(&meta)?,
                        ops::put_version(subject, &first)?,
                        ops::put_index(id, subject),
                    ];
                    self.storage
                        .commit(conditions, writes)
                        .await?
                        .then_some((id, 1))
                }
                Some(stored) => {
                    if let Some(version) = stored.meta.active_version_with_fingerprint(&fingerprint)
                    {
                        return Ok(RegisterOutcome {
                            schema_id: stored.meta.id,
                            version,
                            is_new_version: false,
                            fingerprint,
                        });
                    }
                    self.ensure_registrable(&stored, &schema_def).await?;
                    let mut meta = stored.meta.clone();
                    let number = meta.next_version();
                    let version = SchemaVersion::new(
                        number,
                        schema_def.clone(),
                        created_by.clone(),
                        description.clone(),
                        tags.clone(),
                    );
                    meta.add_version(&version);
                    let conditions = vec![
                        ops::unchanged(&stored),
                        TxnCondition::absent(version_path(subject, number)),
                    ];
                    let writes = vec![
                        ops::put_metadata(&meta)?,
                        ops::put_version(subject, &version)?,
                    ];
                    self.storage
                        .commit(conditions, writes)
                        .await?
                        .then_some((meta.id, number))
                }
            };
            if let Some((schema_id, version)) = committed {
                info!(subject, schema_id, version, "registered schema version");
                return Ok(RegisterOutcome {
                    schema_id,
                    version,
                    is_new_version: true,
                    fingerprint,
                });
            }
        }
        Err(contended(subject))
    }

    /// A new version must keep the subject's type and pass its compatibility mode
    /// against the latest active version.
    async fn ensure_registrable(
        &self,
        stored: &StoredSubject,
        schema_def: &SchemaDefinition,
    ) -> SchemaResult<()> {
        let meta = &stored.meta;
        if !meta.has_active_versions() {
            return Ok(());
        }
        if meta.schema_type != schema_def.schema_type() {
            return Err(SchemaError::Incompatible(format!(
                "subject '{}' holds {} schemas; a {} schema cannot be added",
                meta.subject,
                meta.schema_type,
                schema_def.schema_type()
            )));
        }
        let result = self
            .check_against_latest(meta, schema_def, meta.compatibility_mode)
            .await?;
        if !result.is_compatible {
            return Err(SchemaError::Incompatible(format!(
                "schema is not {} compatible with subject '{}': {}",
                meta.compatibility_mode,
                meta.subject,
                result.errors.join("; ")
            )));
        }
        Ok(())
    }

    async fn check_against_latest(
        &self,
        meta: &SubjectMetadata,
        schema_def: &SchemaDefinition,
        mode: CompatibilityMode,
    ) -> SchemaResult<CompatibilityResult> {
        if matches!(mode, CompatibilityMode::None) || !meta.has_active_versions() {
            return Ok(CompatibilityResult::compatible());
        }
        let latest = self.load_version(meta, meta.latest_version).await?;
        self.compatibility
            .check(&latest.schema_def, schema_def, mode)
            .map_err(|e| SchemaError::Internal(e.to_string()))
    }

    /// Look up by schema id. With a version, soft-deleted versions are still returned
    /// so data already stored stays decodable; without one, the latest active version.
    pub async fn get_by_id(
        &self,
        schema_id: u64,
        version: Option<u32>,
    ) -> SchemaResult<ResolvedSchema> {
        let subject = self
            .storage
            .subject_by_id(schema_id)
            .await?
            .ok_or_else(|| SchemaError::NotFound(format!("schema id {} not found", schema_id)))?;
        match version {
            Some(v) => self.get_version(&subject, v).await,
            None => self.get_latest(&subject).await,
        }
    }

    /// Latest active version of a subject.
    pub async fn get_latest(&self, subject: &str) -> SchemaResult<ResolvedSchema> {
        let meta = self.storage.require_subject(subject).await?.meta;
        if !meta.has_active_versions() {
            return Err(SchemaError::NotFound(format!(
                "subject '{}' has no active versions",
                subject
            )));
        }
        let version = self.load_version(&meta, meta.latest_version).await?;
        Ok(ResolvedSchema {
            subject: meta,
            version,
        })
    }

    /// A specific version, soft-deleted or not.
    pub async fn get_version(&self, subject: &str, version: u32) -> SchemaResult<ResolvedSchema> {
        let meta = self.storage.require_subject(subject).await?.meta;
        let version = self.load_version(&meta, version).await?;
        Ok(ResolvedSchema {
            subject: meta,
            version,
        })
    }

    async fn load_version(
        &self,
        meta: &SubjectMetadata,
        version: u32,
    ) -> SchemaResult<SchemaVersion> {
        self.storage
            .get_version(&meta.subject, version)
            .await?
            .ok_or_else(|| {
                SchemaError::NotFound(format!(
                    "version {} of subject '{}' not found",
                    version, meta.subject
                ))
            })
    }

    /// Subject metadata, or `NotFound`.
    pub async fn subject(&self, subject: &str) -> SchemaResult<SubjectMetadata> {
        Ok(self.storage.require_subject(subject).await?.meta)
    }

    /// Active versions of a subject, oldest first.
    pub async fn list_versions(&self, subject: &str) -> SchemaResult<Vec<ResolvedSchema>> {
        let meta = self.storage.require_subject(subject).await?.meta;
        let mut out = Vec::new();
        for number in meta.active_versions() {
            let version = self.load_version(&meta, number).await?;
            out.push(ResolvedSchema {
                subject: meta.clone(),
                version,
            });
        }
        Ok(out)
    }

    /// Subjects with at least one active version, each with its latest version.
    pub async fn list_subjects(&self) -> SchemaResult<Vec<ResolvedSchema>> {
        let mut out = Vec::new();
        for name in self.storage.list_subject_names().await? {
            if let Ok(resolved) = self.get_latest(&name).await {
                out.push(resolved);
            }
        }
        Ok(out)
    }

    /// Check a candidate schema against the subject's latest active version.
    pub async fn check_compatibility(
        &self,
        subject: &str,
        schema_type: &str,
        definition: &[u8],
        mode: Option<CompatibilityMode>,
    ) -> SchemaResult<CompatibilityResult> {
        let schema_def = parse_schema(schema_type, definition)?;
        let meta = self.storage.require_subject(subject).await?.meta;
        if meta.has_active_versions() && meta.schema_type != schema_def.schema_type() {
            return Ok(CompatibilityResult::incompatible(vec![format!(
                "subject '{}' holds {} schemas, not {}",
                subject,
                meta.schema_type,
                schema_def.schema_type()
            )]));
        }
        let mode = mode.unwrap_or(meta.compatibility_mode);
        self.check_against_latest(&meta, &schema_def, mode).await
    }

    pub async fn set_compatibility_mode(
        &self,
        subject: &str,
        mode: CompatibilityMode,
    ) -> SchemaResult<()> {
        self.update_subject(subject, |meta| {
            meta.set_compatibility_mode(mode);
            Ok(())
        })
        .await
    }

    /// Delete one version.
    ///
    /// - Soft: the version is hidden from listings, latest and dedupe, but stays
    ///   readable by `(schema_id, version)`. Idempotent.
    /// - Permanent: the body is removed. Removing the last version removes the
    ///   subject and its schema id.
    ///
    /// Callers check whether the subject is still referenced before a permanent delete.
    pub async fn delete_version(
        &self,
        subject: &str,
        version: u32,
        permanent: bool,
    ) -> SchemaResult<DeleteOutcome> {
        for _ in 0..MAX_ATTEMPTS {
            let stored = self.storage.require_subject(subject).await?;
            let mut meta = stored.meta.clone();
            let Some(entry) = meta.versions.get(&version) else {
                return Err(SchemaError::NotFound(format!(
                    "version {} of subject '{}' not found",
                    version, subject
                )));
            };
            let (writes, subject_removed) = if permanent {
                meta.remove_version(version);
                if meta.versions.is_empty() {
                    (self.remove_subject_ops(&stored.meta), true)
                } else {
                    let writes = vec![
                        ops::put_metadata(&meta)?,
                        ops::delete(version_path(subject, version)),
                    ];
                    (writes, false)
                }
            } else {
                if entry.deleted {
                    return Ok(DeleteOutcome {
                        subject_removed: false,
                    });
                }
                meta.set_deleted(version);
                (vec![ops::put_metadata(&meta)?], false)
            };
            if self
                .storage
                .commit(vec![ops::unchanged(&stored)], writes)
                .await?
            {
                info!(subject, version, permanent, "deleted schema version");
                return Ok(DeleteOutcome { subject_removed });
            }
        }
        Err(contended(subject))
    }

    /// Delete every version of a subject: soft (all hidden) or permanent (gone,
    /// including its schema id).
    pub async fn delete_subject(
        &self,
        subject: &str,
        permanent: bool,
    ) -> SchemaResult<DeleteOutcome> {
        for _ in 0..MAX_ATTEMPTS {
            let stored = self.storage.require_subject(subject).await?;
            let writes = if permanent {
                self.remove_subject_ops(&stored.meta)
            } else {
                let mut meta = stored.meta.clone();
                let versions: Vec<u32> = meta.versions.keys().copied().collect();
                for v in versions {
                    meta.set_deleted(v);
                }
                vec![ops::put_metadata(&meta)?]
            };
            if self
                .storage
                .commit(vec![ops::unchanged(&stored)], writes)
                .await?
            {
                info!(subject, permanent, "deleted schema subject");
                return Ok(DeleteOutcome {
                    subject_removed: permanent,
                });
            }
        }
        Err(contended(subject))
    }

    fn remove_subject_ops(&self, meta: &SubjectMetadata) -> Vec<danube_core::metadata::TxnOp> {
        let mut writes: Vec<_> = meta
            .versions
            .keys()
            .map(|v| ops::delete(version_path(&meta.subject, *v)))
            .collect();
        writes.push(ops::delete(metadata_path(&meta.subject)));
        writes.push(ops::delete(crate::resources::index_path(meta.id)));
        writes
    }

    /// Read-modify-write of the subject metadata alone, retried under contention.
    async fn update_subject(
        &self,
        subject: &str,
        change: impl Fn(&mut SubjectMetadata) -> SchemaResult<()>,
    ) -> SchemaResult<()> {
        for _ in 0..MAX_ATTEMPTS {
            let stored = self.storage.require_subject(subject).await?;
            let mut meta = stored.meta.clone();
            change(&mut meta)?;
            if self
                .storage
                .commit(
                    vec![ops::unchanged(&stored)],
                    vec![ops::put_metadata(&meta)?],
                )
                .await?
            {
                return Ok(());
            }
        }
        Err(contended(subject))
    }
}

fn contended(subject: &str) -> SchemaError {
    SchemaError::Conflict(format!(
        "subject '{}' kept changing concurrently; retry",
        subject
    ))
}

/// Subject names are path segments in Raft: no `/`, no `..`, no reserved `_` prefix.
pub fn validate_subject(subject: &str) -> SchemaResult<()> {
    let problem = if subject.is_empty() {
        Some("must not be empty")
    } else if subject.len() > MAX_SUBJECT_LEN {
        Some("is longer than 255 bytes")
    } else if subject.starts_with('_') {
        Some("must not start with '_' (reserved)")
    } else if subject.contains('/') || subject.contains("..") {
        Some("must not contain '/' or '..'")
    } else if subject.chars().any(|c| c.is_whitespace() || c.is_control()) {
        Some("must not contain whitespace or control characters")
    } else {
        None
    };
    match problem {
        Some(p) => Err(SchemaError::InvalidArgument(format!(
            "invalid subject '{}': {}",
            subject, p
        ))),
        None => Ok(()),
    }
}

/// Parse a schema of the given wire type. Primitive types take no definition.
pub fn parse_schema(schema_type: &str, definition: &[u8]) -> SchemaResult<SchemaDefinition> {
    let schema_type = SchemaType::parse(schema_type)?;
    if definition.len() > MAX_SCHEMA_BYTES {
        return Err(SchemaError::InvalidArgument(format!(
            "schema definition is {} bytes; the limit is {} bytes",
            definition.len(),
            MAX_SCHEMA_BYTES
        )));
    }
    if schema_type.is_primitive() {
        if !definition.is_empty() {
            return Err(SchemaError::InvalidArgument(format!(
                "a {} schema takes no definition; send it empty",
                schema_type
            )));
        }
        return Ok(match schema_type {
            SchemaType::Bytes => SchemaDefinition::Bytes,
            SchemaType::String => SchemaDefinition::String,
            _ => SchemaDefinition::Number,
        });
    }
    let invalid = |e: anyhow::Error| SchemaError::InvalidArgument(e.to_string());
    Ok(match schema_type {
        SchemaType::Avro => {
            SchemaDefinition::Avro(AvroHandler::parse(definition).map_err(invalid)?)
        }
        _ => SchemaDefinition::JsonSchema(JsonHandler::parse(definition).map_err(invalid)?),
    })
}

#[cfg(test)]
#[path = "registry_test.rs"]
mod tests;
