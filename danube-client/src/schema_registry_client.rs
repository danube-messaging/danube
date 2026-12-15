use std::sync::Arc;

use crate::{
    auth_service::AuthService,
    connection_manager::ConnectionManager,
    errors::{DanubeError, Result},
    schema_types::{CompatibilityMode, SchemaInfo, SchemaType},
};
use danube_core::proto::danube_schema::{
    schema_registry_client::SchemaRegistryClient as GrpcSchemaRegistryClient,
    CheckCompatibilityRequest, CheckCompatibilityResponse, DeleteSchemaVersionRequest,
    DeleteSubjectRequest, GetLatestSchemaRequest, GetSchemaRequest, ListSubjectsRequest,
    ListVersionsRequest, RegisterSchemaRequest, RegisterSchemaResponse,
    SetCompatibilityModeRequest, SetCompatibilityModeResponse, SubjectSummary,
};
use tonic::transport::Uri;

/// Client for interacting with the Danube Schema Registry.
///
/// Obtained via [`DanubeClient::schema()`]. Provides methods for registering,
/// retrieving, and managing schemas in the centralized schema registry.
///
/// Follows the same connection pattern as other Danube services — a fresh gRPC
/// connection is obtained from the shared `ConnectionManager` on each call.
#[derive(Debug, Clone)]
pub struct SchemaRegistryClient {
    cnx_manager: Arc<ConnectionManager>,
    auth_service: AuthService,
    uri: Uri,
}

impl SchemaRegistryClient {
    /// Create a new `SchemaRegistryClient` from shared connection infrastructure.
    pub(crate) fn new(
        cnx_manager: Arc<ConnectionManager>,
        auth_service: AuthService,
        uri: Uri,
    ) -> Self {
        SchemaRegistryClient {
            cnx_manager,
            auth_service,
            uri,
        }
    }

    /// Get a gRPC client and authenticated request for a schema registry call.
    async fn prepare_request<T>(
        &self,
        request: T,
    ) -> Result<(
        tonic::Request<T>,
        GrpcSchemaRegistryClient<tonic::transport::Channel>,
    )> {
        let grpc_cnx = self
            .cnx_manager
            .get_connection(&self.uri, &self.uri)
            .await?;
        let client = GrpcSchemaRegistryClient::new(grpc_cnx.grpc_cnx.clone());
        let mut req = tonic::Request::new(request);
        self.auth_service
            .insert_token_if_needed(
                self.cnx_manager.connection_options.resolve_token(),
                &mut req,
                &self.uri,
            )
            .await?;
        Ok((req, client))
    }

    /// Register a new schema or get existing schema ID.
    ///
    /// Returns a builder for configuring schema registration.
    pub fn register_schema(&self, subject: impl Into<String>) -> SchemaRegistrationBuilder<'_> {
        SchemaRegistrationBuilder {
            client: self,
            subject: subject.into(),
            schema_type: None,
            schema_data: None,
            description: None,
            created_by: None,
            tags: None,
        }
    }

    /// Get schema by ID.
    ///
    /// Returns schema information for the given schema ID.
    /// Schema ID identifies a subject (not a specific version).
    pub async fn get_schema_by_id(&self, schema_id: u64) -> Result<SchemaInfo> {
        let request = GetSchemaRequest {
            schema_id,
            version: None,
            subject: None,
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .get_schema(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(SchemaInfo::from(response))
    }

    /// Get specific schema version.
    ///
    /// Returns schema information for a specific version of a schema subject.
    pub async fn get_schema_version(
        &self,
        schema_id: u64,
        version: Option<u32>,
    ) -> Result<SchemaInfo> {
        let request = GetSchemaRequest {
            schema_id,
            version,
            subject: None,
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .get_schema(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(SchemaInfo::from(response))
    }

    /// Get latest schema for a subject.
    ///
    /// Returns the latest schema version for the given subject.
    pub async fn get_latest_schema(&self, subject: impl Into<String>) -> Result<SchemaInfo> {
        let request = GetLatestSchemaRequest {
            subject: subject.into(),
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .get_latest_schema(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(SchemaInfo::from(response))
    }

    /// Check if a schema is compatible with existing versions.
    ///
    /// # Arguments
    /// * `subject` - Schema subject name
    /// * `schema_data` - Raw schema content
    /// * `schema_type` - Schema type (must match the subject's)
    /// * `mode` - Optional compatibility mode override (uses subject's default if None)
    pub async fn check_compatibility(
        &self,
        subject: impl Into<String>,
        schema_data: Vec<u8>,
        schema_type: SchemaType,
        mode: Option<CompatibilityMode>,
    ) -> Result<CheckCompatibilityResponse> {
        let request = CheckCompatibilityRequest {
            subject: subject.into(),
            new_schema_definition: schema_data,
            schema_type: schema_type.as_str().to_string(),
            compatibility_mode: mode.map(|m| m.as_str().to_string()),
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .check_compatibility(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(response)
    }

    /// Set compatibility mode for a subject.
    ///
    /// # Arguments
    /// * `subject` - Schema subject name
    /// * `mode` - Compatibility mode to set
    pub async fn set_compatibility_mode(
        &self,
        subject: impl Into<String>,
        mode: CompatibilityMode,
    ) -> Result<SetCompatibilityModeResponse> {
        let request = SetCompatibilityModeRequest {
            subject: subject.into(),
            compatibility_mode: mode.as_str().to_string(),
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .set_compatibility_mode(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(response)
    }

    /// List all versions for a subject.
    pub async fn list_versions(&self, subject: impl Into<String>) -> Result<Vec<u32>> {
        let request = ListVersionsRequest {
            subject: subject.into(),
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .list_versions(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(response.versions.into_iter().map(|v| v.version).collect())
    }

    /// Get a specific version of a subject (soft-deleted versions included).
    pub async fn get_subject_version(
        &self,
        subject: impl Into<String>,
        version: u32,
    ) -> Result<SchemaInfo> {
        let request = GetSchemaRequest {
            schema_id: 0,
            version: Some(version),
            subject: Some(subject.into()),
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .get_schema(req)
            .await
            .map_err(DanubeError::FromStatus)?
            .into_inner();
        Ok(SchemaInfo::from(response))
    }

    /// List subjects that have at least one active version.
    pub async fn list_subjects(&self) -> Result<Vec<SubjectSummary>> {
        let (req, mut client) = self.prepare_request(ListSubjectsRequest {}).await?;
        let response = client
            .list_subjects(req)
            .await
            .map_err(DanubeError::FromStatus)?
            .into_inner();
        Ok(response.subjects)
    }

    /// Delete one version of a subject.
    ///
    /// A soft delete (`permanent = false`) hides the version from listings and from
    /// "latest"; messages already written with it stay decodable. `force` allows a
    /// permanent delete of the last version while topics or edges use the subject.
    pub async fn delete_version(
        &self,
        subject: impl Into<String>,
        version: u32,
        permanent: bool,
        force: bool,
    ) -> Result<String> {
        let request = DeleteSchemaVersionRequest {
            subject: subject.into(),
            version,
            permanent,
            force,
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .delete_schema_version(req)
            .await
            .map_err(DanubeError::FromStatus)?
            .into_inner();
        Ok(response.message)
    }

    /// Delete every version of a subject (see [`Self::delete_version`]).
    pub async fn delete_subject(
        &self,
        subject: impl Into<String>,
        permanent: bool,
        force: bool,
    ) -> Result<String> {
        let request = DeleteSubjectRequest {
            subject: subject.into(),
            permanent,
            force,
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .delete_subject(req)
            .await
            .map_err(DanubeError::FromStatus)?
            .into_inner();
        Ok(response.message)
    }

    /// Internal method to register schema via gRPC.
    async fn register_schema_internal(
        &self,
        subject: String,
        schema_type: String,
        schema_data: Vec<u8>,
        description: String,
        created_by: String,
        tags: Vec<String>,
    ) -> Result<RegisterSchemaResponse> {
        let request = RegisterSchemaRequest {
            subject,
            schema_type,
            schema_definition: schema_data,
            description,
            created_by,
            tags,
        };
        let (req, mut client) = self.prepare_request(request).await?;
        let response = client
            .register_schema(req)
            .await
            .map_err(|status| DanubeError::FromStatus(status))?
            .into_inner();
        Ok(response)
    }
}

/// Builder for schema registration with fluent API.
///
/// # Example
///
/// ```no_run
/// use danube_client::{DanubeClient, SchemaType};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// # let avro_schema_bytes = b"{}";
/// let client = DanubeClient::builder()
///     .service_url("http://localhost:6650")
///     .build()
///     .await?;
///
/// let schema_id = client.schema()
///     .register_schema("user-events-value")
///     .with_type(SchemaType::Avro)
///     .with_schema_data(avro_schema_bytes)
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// # Schema Versioning
///
/// The registry automatically handles versioning:
/// - If the schema definition is new, a new version is created
/// - If the schema definition already exists, the existing schema_id and version are returned
/// - Compatibility checks are performed based on the subject's compatibility mode
pub struct SchemaRegistrationBuilder<'a> {
    client: &'a SchemaRegistryClient,
    subject: String,
    schema_type: Option<SchemaType>,
    schema_data: Option<Vec<u8>>,
    description: Option<String>,
    created_by: Option<String>,
    tags: Option<Vec<String>>,
}

impl<'a> SchemaRegistrationBuilder<'a> {
    /// Set the schema type
    pub fn with_type(mut self, schema_type: SchemaType) -> Self {
        self.schema_type = Some(schema_type);
        self
    }

    /// Set the schema data (JSON Schema or Avro JSON). Not used for string,
    /// number and bytes.
    pub fn with_schema_data(mut self, data: impl Into<Vec<u8>>) -> Self {
        self.schema_data = Some(data.into());
        self
    }

    /// Set an optional description for the schema
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Set who created the schema (defaults to "danube-client")
    pub fn with_created_by(mut self, created_by: impl Into<String>) -> Self {
        self.created_by = Some(created_by.into());
        self
    }

    /// Set tags for the schema
    pub fn with_tags(mut self, tags: Vec<String>) -> Self {
        self.tags = Some(tags);
        self
    }

    /// Execute the schema registration
    pub async fn execute(self) -> Result<u64> {
        let schema_type = self
            .schema_type
            .ok_or_else(|| DanubeError::SchemaError("Schema type is required".into()))?;
        let schema_data = match (schema_type.has_definition(), self.schema_data) {
            (true, Some(data)) => data,
            (true, None) => {
                return Err(DanubeError::SchemaError(format!(
                    "a {} schema needs schema data",
                    schema_type
                )))
            }
            (false, None) => Vec::new(),
            (false, Some(data)) if data.is_empty() => data,
            (false, Some(_)) => {
                return Err(DanubeError::SchemaError(format!(
                    "a {} schema takes no schema data",
                    schema_type
                )))
            }
        };

        let response = self
            .client
            .register_schema_internal(
                self.subject,
                schema_type.as_str().to_string(),
                schema_data,
                self.description.unwrap_or_default(),
                self.created_by.unwrap_or_else(|| "danube-client".into()),
                self.tags.unwrap_or_default(),
            )
            .await?;

        Ok(response.schema_id)
    }
}
