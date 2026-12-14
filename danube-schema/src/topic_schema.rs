//! Per-topic schema state: the bound subject, the validation policy, and a cache of
//! validators keyed by `(schema_id, schema_version)`.
//!
//! Policy rules:
//! - `None`: nothing is checked.
//! - `Warn`: every problem is logged and counted, the message is always accepted.
//! - `Enforce`: every problem rejects the message with a [`SchemaValidationError`].
//!
//! A message must carry `schema_id`. Without `schema_version`, `Warn` checks it
//! against the subject's latest version and `Enforce` rejects it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, RwLock};

use danube_core::message::StreamMessage;
use metrics::counter;
use tracing::{info, warn};

use crate::resources::SchemaResources;
use crate::types::ValidationPolicy;
use crate::validator::{PayloadValidator, ValidatorFactory};

const SCHEMA_VALIDATION_TOTAL: &str = "danube_schema_validation_total";
const SCHEMA_VALIDATION_FAILURES_TOTAL: &str = "danube_schema_validation_failures_total";

/// A message rejected by schema validation under `Enforce`.
#[derive(Debug, Clone, thiserror::Error)]
#[error("schema validation failed: {0}")]
pub struct SchemaValidationError(pub String);

/// One registered schema version, resolved once per topic.
#[derive(Debug)]
struct CachedSchema {
    subject: String,
    /// Compiled on first use, only when payload validation is on.
    validator: RwLock<Option<Arc<dyn PayloadValidator>>>,
}

/// Why a check did not pass; becomes a warning or a rejection depending on policy.
struct Problem {
    reason: &'static str,
    message: String,
}

impl Problem {
    fn new(reason: &'static str, message: String) -> Self {
        Self { reason, message }
    }
}

/// Schema configuration and validator cache of one topic.
#[derive(Debug)]
pub struct TopicSchemaContext {
    subject: RwLock<Option<String>>,
    cache: RwLock<HashMap<(u64, u32), Arc<CachedSchema>>>,
    validation_policy: AtomicU8,
    enable_payload_validation: AtomicBool,
    resources: SchemaResources,
}

impl TopicSchemaContext {
    /// A context with no subject bound and policy `None`.
    pub fn new(resources: SchemaResources) -> Self {
        Self {
            subject: RwLock::new(None),
            cache: RwLock::new(HashMap::new()),
            validation_policy: AtomicU8::new(ValidationPolicy::None.to_u8()),
            enable_payload_validation: AtomicBool::new(false),
            resources,
        }
    }

    /// Apply the topic's schema config (from Raft). Changing the subject clears the cache.
    pub fn apply_config(
        &self,
        subject: Option<String>,
        policy: ValidationPolicy,
        enable_payload_validation: bool,
        topic_name: &str,
    ) {
        {
            let mut current = self.subject.write().unwrap();
            if *current != subject {
                self.cache.write().unwrap().clear();
                *current = subject.clone();
            }
        }
        self.validation_policy
            .store(policy.to_u8(), Ordering::Release);
        self.enable_payload_validation
            .store(enable_payload_validation, Ordering::Release);
        info!(
            topic = %topic_name,
            subject = ?subject,
            policy = %policy,
            payload_validation = enable_payload_validation,
            "topic schema config applied"
        );
    }

    pub fn subject(&self) -> Option<String> {
        self.subject.read().unwrap().clone()
    }

    pub fn validation_policy(&self) -> ValidationPolicy {
        ValidationPolicy::from_u8(self.validation_policy.load(Ordering::Acquire))
    }

    pub fn payload_validation_enabled(&self) -> bool {
        self.enable_payload_validation.load(Ordering::Acquire)
    }

    /// Validate one message according to the topic's policy.
    pub async fn validate_message(
        &self,
        message: &StreamMessage,
        topic_name: &str,
    ) -> Result<(), SchemaValidationError> {
        let policy = self.validation_policy();
        if matches!(policy, ValidationPolicy::None) {
            return Ok(());
        }
        counter!(SCHEMA_VALIDATION_TOTAL, "topic" => topic_name.to_string(), "policy" => policy.as_str())
            .increment(1);

        match self.check(message, policy).await {
            Ok(()) => Ok(()),
            Err(problem) => {
                counter!(
                    SCHEMA_VALIDATION_FAILURES_TOTAL,
                    "topic" => topic_name.to_string(),
                    "reason" => problem.reason
                )
                .increment(1);
                match policy {
                    ValidationPolicy::Enforce => Err(SchemaValidationError(problem.message)),
                    _ => {
                        warn!(
                            topic = %topic_name,
                            reason = problem.reason,
                            error = %problem.message,
                            "schema validation failed (warn policy, message accepted)"
                        );
                        Ok(())
                    }
                }
            }
        }
    }

    async fn check(
        &self,
        message: &StreamMessage,
        policy: ValidationPolicy,
    ) -> Result<(), Problem> {
        let subject = self.subject().ok_or_else(|| {
            Problem::new(
                "no_subject",
                "the topic has a validation policy but no schema subject".into(),
            )
        })?;
        let schema_id = message.schema_id.ok_or_else(|| {
            Problem::new(
                "missing_schema_id",
                format!("message has no schema_id (topic subject '{}')", subject),
            )
        })?;
        let version = match message.schema_version {
            Some(v) => v,
            None if matches!(policy, ValidationPolicy::Enforce) => {
                return Err(Problem::new(
                    "missing_schema_version",
                    "message has no schema_version; required under the enforce policy".into(),
                ))
            }
            None => self.latest_version(&subject).await?,
        };

        let cached = self.resolve(schema_id, version).await?;
        if cached.subject != subject {
            return Err(Problem::new(
                "subject_mismatch",
                format!(
                    "schema_id {} belongs to subject '{}', the topic requires '{}'",
                    schema_id, cached.subject, subject
                ),
            ));
        }
        if self.payload_validation_enabled() {
            let validator = self.validator(&cached, version).await?;
            validator
                .validate(&message.payload)
                .map_err(|e| Problem::new("payload_invalid", e.to_string()))?;
        }
        Ok(())
    }

    async fn latest_version(&self, subject: &str) -> Result<u32, Problem> {
        match self.resources.get_subject(subject).await {
            Ok(Some(s)) if s.meta.has_active_versions() => Ok(s.meta.latest_version),
            _ => Err(Problem::new(
                "unknown_schema",
                format!("subject '{}' has no active schema version", subject),
            )),
        }
    }

    /// Resolve `(schema_id, version)` to its subject, from the cache or the registry.
    async fn resolve(&self, schema_id: u64, version: u32) -> Result<Arc<CachedSchema>, Problem> {
        if let Some(hit) = self.cache.read().unwrap().get(&(schema_id, version)) {
            return Ok(Arc::clone(hit));
        }
        let unknown = || {
            Problem::new(
                "unknown_schema",
                format!(
                    "schema_id {} version {} is not registered",
                    schema_id, version
                ),
            )
        };
        let subject = self
            .resources
            .subject_by_id(schema_id)
            .await
            .ok()
            .flatten()
            .ok_or_else(unknown)?;
        let exists = self
            .resources
            .get_version(&subject, version)
            .await
            .ok()
            .flatten()
            .is_some();
        if !exists {
            return Err(unknown());
        }
        let entry = Arc::new(CachedSchema {
            subject,
            validator: RwLock::new(None),
        });
        self.cache
            .write()
            .unwrap()
            .insert((schema_id, version), Arc::clone(&entry));
        Ok(entry)
    }

    async fn validator(
        &self,
        cached: &CachedSchema,
        version: u32,
    ) -> Result<Arc<dyn PayloadValidator>, Problem> {
        if let Some(v) = cached.validator.read().unwrap().as_ref() {
            return Ok(Arc::clone(v));
        }
        let body = self
            .resources
            .get_version(&cached.subject, version)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| {
                Problem::new(
                    "unknown_schema",
                    format!(
                        "version {} of subject '{}' not found",
                        version, cached.subject
                    ),
                )
            })?;
        let compiled: Arc<dyn PayloadValidator> = ValidatorFactory::create(&body.schema_def)
            .map_err(|e| Problem::new("schema_invalid", e.to_string()))?
            .into();
        *cached.validator.write().unwrap() = Some(Arc::clone(&compiled));
        Ok(compiled)
    }

    /// Number of cached `(schema_id, version)` entries (for tests and metrics).
    pub fn cached_entries(&self) -> usize {
        self.cache.read().unwrap().len()
    }
}

#[cfg(test)]
#[path = "topic_schema_test.rs"]
mod tests;
