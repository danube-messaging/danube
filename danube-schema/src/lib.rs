//! Schema registry for Danube: parsing, compatibility, validation and storage.
//!
//! Supported types: `json_schema` and `avro` (structured), `string`, `number` and
//! `bytes` (primitive). Each structured format has its own module with:
//! - Handler: parsing and fingerprinting
//! - Compatibility: schema evolution checking
//! - Validator: payload validation

pub mod avro;
pub mod compatibility;
pub mod decode;
pub mod error;
pub mod json;
pub mod metadata;
pub mod registry;
pub mod resources;
pub mod topic_schema;
pub mod types;
pub mod validator;

pub use decode::decode_to_json;
pub use error::{SchemaError, SchemaResult};
pub use registry::{parse_schema, DeleteOutcome, RegisterOutcome, ResolvedSchema, SchemaRegistry};
pub use resources::SchemaResources;
pub use topic_schema::{SchemaValidationError, TopicSchemaContext};
pub use types::{CompatibilityMode, SchemaType, ValidationPolicy};
pub use validator::{PayloadValidator, ValidatorFactory};
