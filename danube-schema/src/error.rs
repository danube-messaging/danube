//! Typed errors of the schema registry, so the gRPC layer can map each one to the
//! right status code instead of a blanket `internal`.

use thiserror::Error;

pub type SchemaResult<T> = std::result::Result<T, SchemaError>;

#[derive(Debug, Error)]
pub enum SchemaError {
    /// The request is malformed: unknown type, bad schema text, bad subject name, too large.
    #[error("{0}")]
    InvalidArgument(String),
    /// The subject, version or schema id does not exist.
    #[error("{0}")]
    NotFound(String),
    /// The new schema breaks the subject's compatibility mode.
    #[error("{0}")]
    Incompatible(String),
    /// The operation is refused in the current state (e.g. deleting a subject in use).
    #[error("{0}")]
    FailedPrecondition(String),
    /// Concurrent writers kept winning; the caller may retry.
    #[error("{0}")]
    Conflict(String),
    /// Metadata store or serialization failure.
    #[error("{0}")]
    Internal(String),
}

impl From<danube_core::metadata::MetadataError> for SchemaError {
    fn from(e: danube_core::metadata::MetadataError) -> Self {
        SchemaError::Internal(format!("metadata store: {}", e))
    }
}

impl From<serde_json::Error> for SchemaError {
    fn from(e: serde_json::Error) -> Self {
        SchemaError::Internal(format!("serialization: {}", e))
    }
}
