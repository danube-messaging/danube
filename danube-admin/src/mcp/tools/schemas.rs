//! Schema registry tools

use crate::core::AdminGrpcClient;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct RegisterSchemaParams {
    /// Schema subject name - identifies the schema across versions.
    /// Typically matches topic name or follows pattern "{topic}-key" or "{topic}-value".
    /// Example: "user-events", "user-events-value", "analytics-key"
    pub subject: String,

    /// Schema type: "json_schema" (JSON Schema), "avro" (Apache Avro),
    /// "string" (UTF-8 text), "number" (UTF-8 decimal text such as "21.5"),
    /// or "bytes" (anything). Most common: "json_schema".
    pub schema_type: String,

    /// Schema definition, for json_schema and avro only. Leave empty for
    /// string, number and bytes.
    /// Example (json_schema): '{"type":"object","properties":{"name":{"type":"string"}}}'
    #[serde(default)]
    pub schema_definition: String,

    /// Human-readable description of the schema version.
    /// Example: "User profile update events schema v2"
    pub description: Option<String>,

    /// Tags for categorization. Example: ["analytics", "pii"]
    #[serde(default)]
    pub tags: Vec<String>,
}

pub async fn register_schema(
    client: &Arc<AdminGrpcClient>,
    params: RegisterSchemaParams,
) -> String {
    let req = danube_core::proto::danube_schema::RegisterSchemaRequest {
        subject: params.subject.clone(),
        schema_type: params.schema_type.clone(),
        schema_definition: params.schema_definition.into_bytes(),
        description: params.description.unwrap_or_default(),
        created_by: "mcp-server".to_string(),
        tags: params.tags,
    };

    match client.register_schema(req).await {
        Ok(response) => {
            let status = if response.is_new_version {
                "New version registered"
            } else {
                "Schema already exists"
            };

            format!(
                "Schema '{}' - {}\n\
                 Schema ID: {}\n\
                 Version: {}\n\
                 Fingerprint: {}",
                params.subject, status, response.schema_id, response.version, response.fingerprint
            )
        }
        Err(e) => format!("Error registering schema: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct GetSchemaParams {
    /// Schema subject name to retrieve.
    /// Returns the latest version of the schema.
    /// Example: "user-events", "user-events-value"
    pub subject: String,
}

pub async fn get_schema(client: &Arc<AdminGrpcClient>, params: GetSchemaParams) -> String {
    let req = danube_core::proto::danube_schema::GetLatestSchemaRequest {
        subject: params.subject.clone(),
    };

    match client.get_latest_schema(req).await {
        Ok(response) => {
            let schema_def = String::from_utf8_lossy(&response.schema_definition);

            format!(
                "Schema Subject: {}\n\
                 Schema ID: {}\n\
                 Version: {}\n\
                 Type: {}\n\
                 Compatibility: {}\n\
                 Created: {} (by {})\n\
                 Fingerprint: {}\n\n\
                 Definition:\n{}",
                response.subject,
                response.schema_id,
                response.version,
                response.schema_type,
                response.compatibility_mode,
                chrono::DateTime::from_timestamp(response.created_at as i64, 0)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_else(|| "unknown".to_string()),
                response.created_by,
                response.fingerprint,
                schema_def
            )
        }
        Err(e) => format!("Error getting schema: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct ListVersionsParams {
    /// Schema subject name to list versions for.
    /// Returns all registered versions in chronological order.
    /// Example: "user-events", "user-events-value"
    pub subject: String,
}

pub async fn list_schema_versions(
    client: &Arc<AdminGrpcClient>,
    params: ListVersionsParams,
) -> String {
    let req = danube_core::proto::danube_schema::ListVersionsRequest {
        subject: params.subject.clone(),
    };

    match client.list_versions(req).await {
        Ok(response) => {
            if response.versions.is_empty() {
                return format!("No versions found for subject '{}'", params.subject);
            }

            let mut output = format!(
                "Found {} version(s) for schema '{}':\n\n",
                response.versions.len(),
                params.subject
            );

            for version_info in &response.versions {
                output.push_str(&format!(
                    "Version {}: Schema ID {}\n\
                     Created: {} (by {})\n\
                     Description: {}\n\
                     Fingerprint: {}\n\n",
                    version_info.version,
                    version_info.schema_id,
                    chrono::DateTime::from_timestamp(version_info.created_at as i64, 0)
                        .map(|dt| dt.to_rfc3339())
                        .unwrap_or_else(|| "unknown".to_string()),
                    version_info.created_by,
                    version_info.description,
                    version_info.fingerprint
                ));
            }

            output
        }
        Err(e) => format!("Error listing versions: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct CheckCompatibilityParams {
    /// Schema subject name to check compatibility against.
    /// The new schema will be validated against existing versions of this subject.
    /// Example: "user-events", "user-events-value"
    pub subject: String,

    /// Schema type of the new schema. Must match the subject's type.
    /// Options: "json_schema", "avro", "string", "number", "bytes"
    pub schema_type: String,

    /// New schema definition to check (empty for string, number and bytes).
    /// Example: '{"type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer"}}}'
    #[serde(default)]
    pub schema_definition: String,

    /// Check with this compatibility mode instead of the subject's own:
    /// "none", "backward", "forward" or "full".
    pub mode: Option<String>,
}

pub async fn check_compatibility(
    client: &Arc<AdminGrpcClient>,
    params: CheckCompatibilityParams,
) -> String {
    let req = danube_core::proto::danube_schema::CheckCompatibilityRequest {
        subject: params.subject.clone(),
        new_schema_definition: params.schema_definition.into_bytes(),
        schema_type: params.schema_type,
        compatibility_mode: params.mode,
    };

    match client.check_compatibility(req).await {
        Ok(response) => {
            if response.is_compatible {
                format!("✓ Schema is COMPATIBLE with subject '{}'", params.subject)
            } else {
                let mut output = format!(
                    "✗ Schema is INCOMPATIBLE with subject '{}':\n\n",
                    params.subject
                );
                for (i, error) in response.errors.iter().enumerate() {
                    output.push_str(&format!("  {}. {}\n", i + 1, error));
                }
                output
            }
        }
        Err(e) => format!("Error checking compatibility: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct CompatibilityModeParams {
    /// Schema subject name to get or set compatibility mode for.
    /// Example: "user-events", "user-events-value"
    pub subject: String,
}

pub async fn get_compatibility_mode(
    client: &Arc<AdminGrpcClient>,
    params: CompatibilityModeParams,
) -> String {
    let req = danube_core::proto::danube_schema::GetLatestSchemaRequest {
        subject: params.subject.clone(),
    };

    match client.get_latest_schema(req).await {
        Ok(response) => {
            format!(
                "Compatibility mode for subject '{}':\n  Mode: {}",
                params.subject, response.compatibility_mode
            )
        }
        Err(e) => format!("Error getting compatibility mode: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct SetCompatibilityModeParams {
    /// Schema subject name to configure.
    /// Example: "user-events", "user-events-value"
    pub subject: String,

    /// Compatibility mode controlling schema evolution rules.
    /// Options:
    ///   - "none": No compatibility checking (any schema allowed)
    ///   - "backward": New schema can read data written with old schema (add optional fields, remove fields)
    ///   - "forward": Old schema can read data written with new schema (add fields, make optional)
    ///   - "full": Both backward and forward compatible (most restrictive)
    /// Common choice: "backward" for most use cases.
    pub mode: String,
}

pub async fn set_compatibility_mode(
    client: &Arc<AdminGrpcClient>,
    params: SetCompatibilityModeParams,
) -> String {
    let req = danube_core::proto::danube_schema::SetCompatibilityModeRequest {
        subject: params.subject.clone(),
        compatibility_mode: params.mode.to_lowercase(),
    };

    match client.set_compatibility_mode(req).await {
        Ok(response) => {
            if response.success {
                format!(
                    "✓ Compatibility mode set for subject '{}'\n  Mode: {}",
                    params.subject,
                    params.mode.to_lowercase()
                )
            } else {
                format!(
                    "✗ Failed to set compatibility mode for subject '{}': {}",
                    params.subject, response.message
                )
            }
        }
        Err(e) => format!("Error setting compatibility mode: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct DeleteSchemaParams {
    /// Schema subject name. Example: "user-events"
    pub subject: String,

    /// Version to delete. Omit to delete every version of the subject.
    pub version: Option<u32>,

    /// false (default): soft delete. The version is hidden from listings and from
    /// "latest", but stored messages that use it stay decodable.
    /// true: remove it from the registry.
    #[serde(default)]
    pub permanent: bool,

    /// Allow a permanent delete of a subject (or its last version) that topics or
    /// edges still use. Only with permanent = true.
    #[serde(default)]
    pub force: bool,

    /// Must be true to delete.
    #[serde(default)]
    pub confirm_destructive: bool,
}

pub async fn delete_schema(client: &Arc<AdminGrpcClient>, params: DeleteSchemaParams) -> String {
    if let Some(refused) =
        super::require_destructive_confirmation(params.confirm_destructive, "delete_schema")
    {
        return refused;
    }
    if params.force && !params.permanent {
        return "Error: force applies only to a permanent delete (set permanent = true)"
            .to_string();
    }
    let how = if params.permanent {
        "permanently deleted"
    } else {
        "soft-deleted"
    };
    let result = match params.version {
        Some(version) => client
            .delete_schema_version(
                danube_core::proto::danube_schema::DeleteSchemaVersionRequest {
                    subject: params.subject.clone(),
                    version,
                    permanent: params.permanent,
                    force: params.force,
                },
            )
            .await
            .map(|r| r.message),
        None => client
            .delete_subject(danube_core::proto::danube_schema::DeleteSubjectRequest {
                subject: params.subject.clone(),
                permanent: params.permanent,
                force: params.force,
            })
            .await
            .map(|r| r.message),
    };
    match result {
        Ok(message) => format!("✓ {}: {}", how, message),
        Err(e) => format!("Error deleting schema: {}", e),
    }
}

pub async fn list_subjects(client: &Arc<AdminGrpcClient>) -> String {
    let req = danube_core::proto::danube_schema::ListSubjectsRequest {};

    match client.list_subjects(req).await {
        Ok(response) => {
            if response.subjects.is_empty() {
                return "No schema subjects found.".to_string();
            }

            let mut output = format!("Found {} schema subject(s):\n\n", response.subjects.len());

            for subject in &response.subjects {
                output.push_str(&format!(
                    "Subject: {}\n\
                     Type: {}\n\
                     Latest Version: {}\n\
                     Schema ID: {}\n\
                     Compatibility: {}\n",
                    subject.subject,
                    subject.schema_type,
                    subject.latest_version,
                    subject.schema_id,
                    subject.compatibility_mode,
                ));
                if !subject.tags.is_empty() {
                    output.push_str(&format!("  Tags: {}\n", subject.tags.join(", ")));
                }
                output.push('\n');
            }

            output
        }
        Err(e) => format!("Error listing subjects: {}", e),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct GetSchemaByIdParams {
    /// Global schema ID (numeric).
    /// Use list_subjects or list_schema_versions to discover schema IDs.
    /// Example: 1, 42
    pub schema_id: u64,

    /// Optional specific version to retrieve.
    /// If omitted, returns the latest version for this schema ID.
    /// Example: 1, 3
    pub version: Option<u32>,
}

pub async fn get_schema_by_id(
    client: &Arc<AdminGrpcClient>,
    params: GetSchemaByIdParams,
) -> String {
    let req = danube_core::proto::danube_schema::GetSchemaRequest {
        schema_id: params.schema_id,
        version: params.version,
        subject: None,
    };

    match client.get_schema(req).await {
        Ok(response) => {
            let schema_def = String::from_utf8_lossy(&response.schema_definition);

            format!(
                "Schema Subject: {}\n\
                 Schema ID: {}\n\
                 Version: {}\n\
                 Type: {}\n\
                 Compatibility: {}\n\
                 Created: {} (by {})\n\
                 Fingerprint: {}\n\n\
                 Definition:\n{}",
                response.subject,
                response.schema_id,
                response.version,
                response.schema_type,
                response.compatibility_mode,
                chrono::DateTime::from_timestamp(response.created_at as i64, 0)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_else(|| "unknown".to_string()),
                response.created_by,
                response.fingerprint,
                schema_def
            )
        }
        Err(e) => format!("Error getting schema: {}", e),
    }
}
