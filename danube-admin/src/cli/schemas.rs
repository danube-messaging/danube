use anyhow::{anyhow, Result};
use clap::{Args, Subcommand};
use danube_core::proto::danube_schema::{
    CheckCompatibilityRequest, DeleteSchemaVersionRequest, DeleteSubjectRequest,
    GetLatestSchemaRequest, GetSchemaRequest, GetSchemaResponse, ListSubjectsRequest,
    ListVersionsRequest, RegisterSchemaRequest, SetCompatibilityModeRequest,
};
use std::fs;

use crate::core::AdminGrpcClient;

/// Schema types accepted by the registry, one spelling each.
pub const SCHEMA_TYPES: [&str; 5] = ["json_schema", "avro", "string", "number", "bytes"];
/// Types that carry a schema definition.
const STRUCTURED_TYPES: [&str; 2] = ["json_schema", "avro"];
const COMPATIBILITY_MODES: [&str; 4] = ["none", "backward", "forward", "full"];

#[derive(Debug, Args)]
#[command(
    about = "Manage schemas in the Schema Registry",
    long_about = "Manage schemas in the Schema Registry.\n\nCommon examples:\n  danube schema register user-events --schema-type json_schema --file schema.json\n  danube schema get --subject user-events\n  danube schema versions user-events\n  danube schema list",
    subcommand_required = true,
    arg_required_else_help = true
)]
pub struct Schemas {
    #[command(subcommand)]
    command: SchemasCommands,

    #[command(flatten)]
    pub client: crate::cli::ClientArgs,
}

#[derive(Debug, Subcommand)]
enum SchemasCommands {
    #[command(
        about = "Register a schema, or get the existing version if it is identical",
        after_help = "Examples:
  danube schema register user-events --schema-type json_schema --file schema.json
  danube schema register user-events --schema-type avro --schema '{\"type\":\"record\",...}'
  danube schema register temperature --schema-type number
  danube schema register user-events --schema-type json_schema --file schema.json --description 'User events' --tags analytics events

json_schema and avro need --file or --schema; string, number and bytes take neither."
    )]
    Register {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(long, value_parser = SCHEMA_TYPES, help = "Schema type")]
        schema_type: String,

        #[arg(
            long,
            conflicts_with = "schema",
            help = "Path to schema definition file"
        )]
        file: Option<String>,

        #[arg(long, conflicts_with = "file", help = "Inline schema definition")]
        schema: Option<String>,

        #[arg(long, help = "Human-readable description")]
        description: Option<String>,

        #[arg(long, num_args = 1.., help = "Tags for categorization")]
        tags: Vec<String>,

        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },

    #[command(
        about = "Get a schema by subject or ID",
        after_help = "Examples:
  danube schema get --subject user-events
  danube schema get --subject user-events --version 2
  danube schema get --id 42
  danube schema get --id 42 --version 3 --output json

Soft-deleted versions are still returned when asked for by version."
    )]
    Get {
        #[arg(
            long,
            conflicts_with = "subject",
            required_unless_present = "subject",
            help = "Schema ID"
        )]
        id: Option<u64>,

        #[arg(long, conflicts_with = "id", help = "Schema subject")]
        subject: Option<String>,

        #[arg(long, help = "Specific version (default: latest)")]
        version: Option<u32>,

        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },

    #[command(
        about = "List the active versions of a subject",
        after_help = "Examples:
  danube schema versions user-events
  danube schema versions user-events --output json"
    )]
    Versions {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },

    #[command(
        about = "Check if a schema is compatible with a subject (exits 1 if not)",
        after_help = "Examples:
  danube schema check user-events --schema-type json_schema --file new-schema.json
  danube schema check user-events --schema-type avro --schema '{...}' --mode full
  danube schema check user-events --schema-type json_schema --file new.json --output json"
    )]
    Check {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(long, conflicts_with = "schema", help = "Path to new schema file")]
        file: Option<String>,

        #[arg(long, conflicts_with = "file", help = "Inline schema definition")]
        schema: Option<String>,

        #[arg(long, value_parser = SCHEMA_TYPES, help = "Schema type")]
        schema_type: String,

        #[arg(long, value_parser = COMPATIBILITY_MODES, help = "Override the subject's compatibility mode")]
        mode: Option<String>,

        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },

    #[command(
        about = "Get compatibility mode for a subject",
        after_help = "Examples:
  danube schema get-compatibility user-events
  danube schema get-compatibility user-events --output json"
    )]
    GetCompatibility {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },

    #[command(
        about = "Set compatibility mode for a subject",
        after_help = "Examples:
  danube schema set-compatibility user-events --mode backward
  danube schema set-compatibility user-events --mode full

Compatibility modes:
  none     - no checking
  backward - the new schema can read data written with the old one (default)
  forward  - the old schema can read data written with the new one
  full     - both"
    )]
    SetCompatibility {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(long, value_parser = COMPATIBILITY_MODES, help = "Compatibility mode")]
        mode: String,
    },

    #[command(
        about = "Delete a schema version or a whole subject",
        after_help = "Examples:
  danube schema delete user-events --version 2 --confirm
  danube schema delete user-events --confirm
  danube schema delete user-events --version 1 --permanent --confirm
  danube schema delete user-events --permanent --force --confirm

By default a delete is soft: the version is hidden from listings and from
\"latest\", but messages already stored with it stay decodable by id and version.
--permanent removes it. A permanent delete of a subject (or of its last version)
still used by a topic or an edge needs --force."
    )]
    Delete {
        #[arg(help = "Schema subject name")]
        subject: String,

        #[arg(
            long,
            help = "Version to delete (default: every version of the subject)"
        )]
        version: Option<u32>,

        #[arg(long, help = "Remove permanently instead of hiding")]
        permanent: bool,

        #[arg(
            long,
            requires = "permanent",
            help = "Allow a permanent delete while topics or edges use the subject"
        )]
        force: bool,

        #[arg(long, help = "Confirm deletion")]
        confirm: bool,
    },

    #[command(
        about = "List schema subjects that have an active version",
        after_help = "Examples:
  danube schema list
  danube schema list --output json"
    )]
    List {
        #[arg(long, value_parser = ["json"], help = "Output format")]
        output: Option<String>,
    },
}

/// Read the schema definition for `schema_type`: required for structured types,
/// refused for primitive ones.
pub fn read_definition(
    schema_type: &str,
    file: Option<String>,
    inline: Option<String>,
) -> Result<Vec<u8>> {
    let data = match (file, inline) {
        (Some(path), _) => Some(fs::read(path)?),
        (None, Some(text)) => Some(text.into_bytes()),
        (None, None) => None,
    };
    match (STRUCTURED_TYPES.contains(&schema_type), data) {
        (true, Some(d)) => Ok(d),
        (true, None) => Err(anyhow!("a {} schema needs --file or --schema", schema_type)),
        (false, None) => Ok(Vec::new()),
        (false, Some(_)) => Err(anyhow!(
            "a {} schema takes no definition; drop --file/--schema",
            schema_type
        )),
    }
}

pub async fn handle(cmd: Schemas) -> Result<()> {
    let conn = cmd.client.resolve()?;
    let client = AdminGrpcClient::connect(conn.grpc_config()).await?;

    match cmd.command {
        SchemasCommands::Register {
            subject,
            schema_type,
            file,
            schema,
            description,
            tags,
            output,
        } => {
            let request = RegisterSchemaRequest {
                subject: subject.clone(),
                schema_definition: read_definition(&schema_type, file, schema)?,
                schema_type,
                description: description.unwrap_or_default(),
                created_by: std::env::var("USER").unwrap_or_else(|_| "admin".to_string()),
                tags,
            };
            let result = client.register_schema(request).await?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "subject": subject,
                    "schema_id": result.schema_id,
                    "version": result.version,
                    "is_new_version": result.is_new_version,
                    "fingerprint": result.fingerprint,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                if result.is_new_version {
                    println!("✅ Registered new schema version");
                } else {
                    println!("✅ Schema already exists");
                }
                println!("Subject: {}", subject);
                println!("Schema ID: {}", result.schema_id);
                println!("Version: {}", result.version);
                println!("Fingerprint: {}", result.fingerprint);
            }
        }

        SchemasCommands::Get {
            id,
            subject,
            version,
            output,
        } => {
            let result = match (id, subject, version) {
                (Some(schema_id), _, version) => {
                    client
                        .get_schema(GetSchemaRequest {
                            schema_id,
                            version,
                            subject: None,
                        })
                        .await?
                }
                (None, Some(subject), None) => {
                    client
                        .get_latest_schema(GetLatestSchemaRequest { subject })
                        .await?
                }
                // By subject: works for soft-deleted versions too.
                (None, Some(subject), Some(version)) => {
                    client
                        .get_schema(GetSchemaRequest {
                            schema_id: 0,
                            version: Some(version),
                            subject: Some(subject),
                        })
                        .await?
                }
                (None, None, _) => return Err(anyhow!("either --id or --subject is required")),
            };
            print_schema(&result, output.as_deref())?;
        }

        SchemasCommands::Versions { subject, output } => {
            let response = client
                .list_versions(ListVersionsRequest {
                    subject: subject.clone(),
                })
                .await?;
            let versions = response.versions;

            if matches!(output.as_deref(), Some("json")) {
                let out: Vec<serde_json::Value> = versions
                    .iter()
                    .map(|v| {
                        serde_json::json!({
                            "version": v.version,
                            "schema_id": v.schema_id,
                            "created_at": v.created_at,
                            "created_by": v.created_by,
                            "description": v.description,
                            "fingerprint": v.fingerprint,
                        })
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Versions for subject '{}':", subject);
                for v in versions {
                    println!(
                        "  Version {}: schema_id={}, fingerprint={}",
                        v.version, v.schema_id, v.fingerprint
                    );
                    if !v.created_by.is_empty() {
                        println!("    Created by: {}", v.created_by);
                    }
                    if !v.description.is_empty() {
                        println!("    Description: {}", v.description);
                    }
                }
            }
        }

        SchemasCommands::Check {
            subject,
            file,
            schema,
            schema_type,
            mode,
            output,
        } => {
            let request = CheckCompatibilityRequest {
                subject: subject.clone(),
                new_schema_definition: read_definition(&schema_type, file, schema)?,
                schema_type,
                compatibility_mode: mode,
            };
            let result = client.check_compatibility(request).await?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "subject": subject,
                    "is_compatible": result.is_compatible,
                    "errors": result.errors,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else if result.is_compatible {
                println!("✅ Schema is compatible with subject '{}'", subject);
            } else {
                println!("❌ Schema is NOT compatible with subject '{}'", subject);
                if !result.errors.is_empty() {
                    println!("\nCompatibility errors:");
                    for error in &result.errors {
                        println!("  - {}", error);
                    }
                }
            }
            if !result.is_compatible {
                return Err(anyhow!(
                    "schema is not compatible with subject '{}'",
                    subject
                ));
            }
        }

        SchemasCommands::GetCompatibility { subject, output } => {
            let result = client
                .get_latest_schema(GetLatestSchemaRequest {
                    subject: subject.clone(),
                })
                .await?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "subject": subject,
                    "compatibility_mode": result.compatibility_mode,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Subject: {}", subject);
                println!("Compatibility Mode: {}", result.compatibility_mode);
            }
        }

        SchemasCommands::SetCompatibility { subject, mode } => {
            client
                .set_compatibility_mode(SetCompatibilityModeRequest {
                    subject: subject.clone(),
                    compatibility_mode: mode.clone(),
                })
                .await?;
            println!("✅ Compatibility mode of '{}' set to {}", subject, mode);
        }

        SchemasCommands::Delete {
            subject,
            version,
            permanent,
            force,
            confirm,
        } => {
            if !confirm {
                return Err(anyhow!(
                    "deletion requires --confirm to prevent accidental deletion"
                ));
            }
            let how = if permanent { "permanently" } else { "soft" };
            let message = match version {
                Some(version) => {
                    client
                        .delete_schema_version(DeleteSchemaVersionRequest {
                            subject: subject.clone(),
                            version,
                            permanent,
                            force,
                        })
                        .await?
                        .message
                }
                None => {
                    client
                        .delete_subject(DeleteSubjectRequest {
                            subject: subject.clone(),
                            permanent,
                            force,
                        })
                        .await?
                        .message
                }
            };
            println!("✅ Deleted ({}): {}", how, message);
        }

        SchemasCommands::List { output } => {
            let result = client.list_subjects(ListSubjectsRequest {}).await?;

            if matches!(output.as_deref(), Some("json")) {
                let subjects: Vec<serde_json::Value> = result
                    .subjects
                    .iter()
                    .map(|s| {
                        serde_json::json!({
                            "subject": s.subject,
                            "schema_type": s.schema_type,
                            "latest_version": s.latest_version,
                            "schema_id": s.schema_id,
                            "compatibility_mode": s.compatibility_mode,
                            "tags": s.tags,
                        })
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&subjects)?);
            } else if result.subjects.is_empty() {
                println!("No schema subjects found.");
            } else {
                println!("Found {} schema subject(s):\n", result.subjects.len());
                for s in &result.subjects {
                    println!("Subject: {}", s.subject);
                    println!("  Type: {}", s.schema_type);
                    println!("  Latest Version: {}", s.latest_version);
                    println!("  Schema ID: {}", s.schema_id);
                    println!("  Compatibility: {}", s.compatibility_mode);
                    if !s.tags.is_empty() {
                        println!("  Tags: {}", s.tags.join(", "));
                    }
                    println!();
                }
            }
        }
    }

    Ok(())
}

fn print_schema(result: &GetSchemaResponse, output: Option<&str>) -> Result<()> {
    let definition = String::from_utf8_lossy(&result.schema_definition);
    if output == Some("json") {
        let out = serde_json::json!({
            "schema_id": result.schema_id,
            "version": result.version,
            "subject": result.subject,
            "schema_type": result.schema_type,
            "schema_definition": definition,
            "description": result.description,
            "created_at": result.created_at,
            "created_by": result.created_by,
            "tags": result.tags,
            "fingerprint": result.fingerprint,
            "compatibility_mode": result.compatibility_mode,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!("Schema ID: {}", result.schema_id);
    println!("Version: {}", result.version);
    println!("Subject: {}", result.subject);
    println!("Type: {}", result.schema_type);
    println!("Compatibility Mode: {}", result.compatibility_mode);
    if !result.description.is_empty() {
        println!("Description: {}", result.description);
    }
    if !result.tags.is_empty() {
        println!("Tags: {}", result.tags.join(", "));
    }
    if definition.is_empty() {
        return Ok(());
    }
    println!("\nSchema Definition:");
    match serde_json::from_str::<serde_json::Value>(&definition) {
        Ok(json) => println!("{}", serde_json::to_string_pretty(&json)?),
        Err(_) => println!("{}", definition),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_types_need_a_definition() {
        assert!(read_definition("json_schema", None, None).is_err());
        assert_eq!(
            read_definition("avro", None, Some("\"string\"".into())).unwrap(),
            b"\"string\""
        );
    }

    #[test]
    fn primitive_types_take_none() {
        for ty in ["string", "number", "bytes"] {
            assert!(read_definition(ty, None, None).unwrap().is_empty());
            assert!(read_definition(ty, None, Some("x".into())).is_err());
        }
    }
}
