//! gRPC Schema Registry service: registry RPCs plus topic schema bindings.
//!
//! Reads need any data-plane permission (`authz::enforce_schema_read`); changes
//! need `ManageSchema` on the subject (`schema_subject` scope) or the topic.

use crate::broker_service::normalize_topic_path;
use crate::edge_service::edge_registry::EdgeRegistry;
use crate::resources::SecurityResources;
use crate::security::authn::{get_security_context, SecurityContext};
use crate::security::authz::{enforce_authorization, enforce_schema_read, Permission, Resource};
use crate::topic_control::TopicManager;
use crate::MetadataStorage;
use danube_core::proto::danube_schema::{
    schema_registry_server::SchemaRegistry as SchemaRegistryTrait, CheckCompatibilityRequest,
    CheckCompatibilityResponse, ConfigureTopicSchemaRequest, ConfigureTopicSchemaResponse,
    DeleteSchemaVersionRequest, DeleteSchemaVersionResponse, DeleteSubjectRequest,
    DeleteSubjectResponse, GetLatestSchemaRequest, GetSchemaRequest, GetSchemaResponse,
    GetTopicSchemaConfigRequest, GetTopicSchemaConfigResponse, ListSubjectsRequest,
    ListSubjectsResponse, ListVersionsRequest, ListVersionsResponse, RegisterSchemaRequest,
    RegisterSchemaResponse, SchemaVersionInfo, SetCompatibilityModeRequest,
    SetCompatibilityModeResponse, SubjectSummary, UpdateTopicValidationPolicyRequest,
    UpdateTopicValidationPolicyResponse,
};
use danube_schema::{
    CompatibilityMode, ResolvedSchema, SchemaError, SchemaRegistry, ValidationPolicy,
};
use tonic::{Request, Response, Status};
use tracing::{info, warn};

/// gRPC service implementation for Schema Registry
#[derive(Clone, Debug)]
pub struct SchemaRegistryService {
    registry: SchemaRegistry,
    topic_manager: TopicManager,
    security: SecurityResources,
    /// Edge registry: bumps edge config versions on schema changes, and tells
    /// whether an edge still uses a subject.
    edge_registry: EdgeRegistry<MetadataStorage>,
}

/// Registry errors to gRPC codes: the client can tell a typo from a conflict.
fn to_status(err: SchemaError) -> Status {
    match err {
        SchemaError::InvalidArgument(m) => Status::invalid_argument(m),
        SchemaError::NotFound(m) => Status::not_found(m),
        SchemaError::Incompatible(m) | SchemaError::FailedPrecondition(m) => {
            Status::failed_precondition(m)
        }
        SchemaError::Conflict(m) => Status::aborted(m),
        SchemaError::Internal(m) => Status::internal(m),
    }
}

fn to_response(resolved: ResolvedSchema) -> GetSchemaResponse {
    let ResolvedSchema { subject, version } = resolved;
    GetSchemaResponse {
        schema_id: subject.id,
        version: version.version,
        subject: subject.subject,
        schema_type: version.schema_def.schema_type().to_string(),
        schema_definition: version.schema_def.raw_bytes().to_vec(),
        description: version.description,
        created_at: version.created_at,
        created_by: version.created_by,
        tags: version.tags,
        fingerprint: version.fingerprint,
        compatibility_mode: subject.compatibility_mode.to_string(),
    }
}

impl SchemaRegistryService {
    pub fn new(
        metadata_storage: MetadataStorage,
        topic_manager: TopicManager,
        security: SecurityResources,
    ) -> Self {
        let registry = SchemaRegistry::new(topic_manager.resources.schema.clone());
        Self {
            registry,
            topic_manager,
            security,
            edge_registry: EdgeRegistry::new(metadata_storage),
        }
    }

    async fn require_manage_subject(
        &self,
        context: &SecurityContext,
        subject: &str,
    ) -> Result<(), Status> {
        enforce_authorization(
            context,
            &Resource::SchemaSubject(subject.to_string()),
            Permission::ManageSchema,
            &self.security,
        )
        .await
    }

    async fn require_manage_topic(
        &self,
        context: &SecurityContext,
        topic: &str,
    ) -> Result<(), Status> {
        enforce_authorization(
            context,
            &Resource::Topic(topic.to_string()),
            Permission::ManageSchema,
            &self.security,
        )
        .await
    }

    /// Edges cache the latest schema of their topics: tell them it changed.
    async fn notify_edges(&self, subject: &str) {
        if let Err(e) = self.edge_registry.bump_version_for_subject(subject).await {
            warn!(subject = %subject, error = %e, "failed to bump edge versions after schema change");
        }
    }

    /// Refuse to remove a subject that topics or edges still use, unless forced.
    async fn guard_in_use(&self, subject: &str, force: bool) -> Result<(), Status> {
        let topics = self
            .topic_manager
            .resources
            .topic
            .topics_using_subject(subject)
            .await
            .map_err(|e| Status::internal(format!("failed to list topic bindings: {}", e)))?;
        let edges = self
            .edge_registry
            .edges_using_subject(subject)
            .await
            .map_err(|e| Status::internal(format!("failed to list edges: {}", e)))?;
        if topics.is_empty() && edges.is_empty() {
            return Ok(());
        }
        if force {
            warn!(subject = %subject, ?topics, ?edges, "permanently deleting a schema subject still in use (forced)");
            return Ok(());
        }
        let mut users = Vec::new();
        if !topics.is_empty() {
            users.push(format!("topics {}", topics.join(", ")));
        }
        if !edges.is_empty() {
            users.push(format!("edges {}", edges.join(", ")));
        }
        Err(Status::failed_precondition(format!(
            "subject '{}' is used by {}; rebind them first, or pass force",
            subject,
            users.join(" and ")
        )))
    }

    /// True if no other active version would remain after removing `version`:
    /// the subject would then have nothing for its topics and edges to resolve.
    async fn is_last_active_version(&self, subject: &str, version: u32) -> Result<bool, Status> {
        let meta = self.registry.subject(subject).await.map_err(to_status)?;
        Ok(!meta
            .versions
            .iter()
            .any(|(&v, entry)| v != version && !entry.deleted))
    }
}

fn parse_validation_policy(policy: &str) -> Result<ValidationPolicy, Status> {
    ValidationPolicy::parse(policy).map_err(to_status)
}

#[tonic::async_trait]
impl SchemaRegistryTrait for SchemaRegistryService {
    async fn register_schema(
        &self,
        request: Request<RegisterSchemaRequest>,
    ) -> Result<Response<RegisterSchemaResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        self.require_manage_subject(&context, &req.subject).await?;

        let outcome = self
            .registry
            .register_schema(
                &req.subject,
                &req.schema_type,
                &req.schema_definition,
                req.description,
                req.created_by,
                req.tags,
            )
            .await
            .map_err(to_status)?;

        info!(
            subject = %req.subject,
            schema_id = outcome.schema_id,
            version = outcome.version,
            is_new_version = outcome.is_new_version,
            "schema registered"
        );
        if outcome.is_new_version {
            self.notify_edges(&req.subject).await;
        }
        Ok(Response::new(RegisterSchemaResponse {
            schema_id: outcome.schema_id,
            version: outcome.version,
            is_new_version: outcome.is_new_version,
            fingerprint: outcome.fingerprint,
        }))
    }

    async fn get_schema(
        &self,
        request: Request<GetSchemaRequest>,
    ) -> Result<Response<GetSchemaResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let req = request.into_inner();
        // An empty subject means "not set": look up by schema_id.
        let subject = req.subject.as_deref().filter(|s| !s.is_empty());
        let resolved = match (subject, req.version) {
            // By subject and version: soft-deleted versions included.
            (Some(subject), Some(version)) => self.registry.get_version(subject, version).await,
            (Some(subject), None) => self.registry.get_latest(subject).await,
            (None, version) => self.registry.get_by_id(req.schema_id, version).await,
        }
        .map_err(to_status)?;
        Ok(Response::new(to_response(resolved)))
    }

    async fn get_latest_schema(
        &self,
        request: Request<GetLatestSchemaRequest>,
    ) -> Result<Response<GetSchemaResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let req = request.into_inner();
        let resolved = self
            .registry
            .get_latest(&req.subject)
            .await
            .map_err(to_status)?;
        Ok(Response::new(to_response(resolved)))
    }

    async fn list_versions(
        &self,
        request: Request<ListVersionsRequest>,
    ) -> Result<Response<ListVersionsResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let req = request.into_inner();
        let versions = self
            .registry
            .list_versions(&req.subject)
            .await
            .map_err(to_status)?
            .into_iter()
            .map(|r| SchemaVersionInfo {
                version: r.version.version,
                created_at: r.version.created_at,
                created_by: r.version.created_by,
                description: r.version.description,
                fingerprint: r.version.fingerprint,
                schema_id: r.subject.id,
            })
            .collect();
        Ok(Response::new(ListVersionsResponse { versions }))
    }

    async fn check_compatibility(
        &self,
        request: Request<CheckCompatibilityRequest>,
    ) -> Result<Response<CheckCompatibilityResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let req = request.into_inner();
        let mode = req
            .compatibility_mode
            .as_deref()
            .map(CompatibilityMode::parse)
            .transpose()
            .map_err(to_status)?;
        let result = self
            .registry
            .check_compatibility(
                &req.subject,
                &req.schema_type,
                &req.new_schema_definition,
                mode,
            )
            .await
            .map_err(to_status)?;
        Ok(Response::new(CheckCompatibilityResponse {
            is_compatible: result.is_compatible,
            errors: result.errors,
        }))
    }

    async fn delete_schema_version(
        &self,
        request: Request<DeleteSchemaVersionRequest>,
    ) -> Result<Response<DeleteSchemaVersionResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        self.require_manage_subject(&context, &req.subject).await?;
        if req.force && !req.permanent {
            return Err(Status::invalid_argument(
                "force applies only to a permanent delete",
            ));
        }
        if req.permanent
            && self
                .is_last_active_version(&req.subject, req.version)
                .await?
        {
            self.guard_in_use(&req.subject, req.force).await?;
        }

        let outcome = self
            .registry
            .delete_version(&req.subject, req.version, req.permanent)
            .await
            .map_err(to_status)?;
        self.notify_edges(&req.subject).await;

        let how = if req.permanent {
            "removed"
        } else {
            "soft-deleted"
        };
        let mut message = format!("version {} of '{}' {}", req.version, req.subject, how);
        if outcome.subject_removed {
            message
                .push_str("; it was the last version, so the subject and its schema id are gone");
        }
        info!(subject = %req.subject, version = req.version, permanent = req.permanent, "schema version deleted");
        Ok(Response::new(DeleteSchemaVersionResponse {
            success: true,
            message,
        }))
    }

    async fn delete_subject(
        &self,
        request: Request<DeleteSubjectRequest>,
    ) -> Result<Response<DeleteSubjectResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        self.require_manage_subject(&context, &req.subject).await?;
        if req.force && !req.permanent {
            return Err(Status::invalid_argument(
                "force applies only to a permanent delete",
            ));
        }
        if req.permanent {
            self.guard_in_use(&req.subject, req.force).await?;
        }

        self.registry
            .delete_subject(&req.subject, req.permanent)
            .await
            .map_err(to_status)?;
        self.notify_edges(&req.subject).await;

        let message = if req.permanent {
            format!("subject '{}' and its schema id removed", req.subject)
        } else {
            format!(
                "every version of '{}' soft-deleted; stored messages stay decodable",
                req.subject
            )
        };
        info!(subject = %req.subject, permanent = req.permanent, "schema subject deleted");
        Ok(Response::new(DeleteSubjectResponse {
            success: true,
            message,
        }))
    }

    async fn set_compatibility_mode(
        &self,
        request: Request<SetCompatibilityModeRequest>,
    ) -> Result<Response<SetCompatibilityModeResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        self.require_manage_subject(&context, &req.subject).await?;
        let mode = CompatibilityMode::parse(&req.compatibility_mode).map_err(to_status)?;
        self.registry
            .set_compatibility_mode(&req.subject, mode)
            .await
            .map_err(to_status)?;
        info!(subject = %req.subject, mode = %mode, "compatibility mode set");
        Ok(Response::new(SetCompatibilityModeResponse {
            success: true,
            message: format!("compatibility mode of '{}' set to {}", req.subject, mode),
        }))
    }

    async fn configure_topic_schema(
        &self,
        request: Request<ConfigureTopicSchemaRequest>,
    ) -> Result<Response<ConfigureTopicSchemaResponse>, Status> {
        let context = get_security_context(&request)?;
        let mut req = request.into_inner();
        req.topic_name = normalize_topic_path(&req.topic_name)?;
        self.require_manage_topic(&context, &req.topic_name).await?;
        let policy = parse_validation_policy(&req.validation_policy)?;
        // Binding needs an active version to validate against.
        self.registry
            .get_latest(&req.schema_subject)
            .await
            .map_err(to_status)?;

        let message = self
            .topic_manager
            .configure_topic_schema(
                &req.topic_name,
                req.schema_subject,
                policy,
                req.enable_payload_validation,
            )
            .await?;
        Ok(Response::new(ConfigureTopicSchemaResponse {
            success: true,
            message,
        }))
    }

    async fn update_topic_validation_policy(
        &self,
        request: Request<UpdateTopicValidationPolicyRequest>,
    ) -> Result<Response<UpdateTopicValidationPolicyResponse>, Status> {
        let context = get_security_context(&request)?;
        let mut req = request.into_inner();
        req.topic_name = normalize_topic_path(&req.topic_name)?;
        self.require_manage_topic(&context, &req.topic_name).await?;
        let policy = parse_validation_policy(&req.validation_policy)?;

        let message = self
            .topic_manager
            .update_topic_validation_policy(&req.topic_name, policy, req.enable_payload_validation)
            .await?;
        Ok(Response::new(UpdateTopicValidationPolicyResponse {
            success: true,
            message,
        }))
    }

    async fn get_topic_schema_config(
        &self,
        request: Request<GetTopicSchemaConfigRequest>,
    ) -> Result<Response<GetTopicSchemaConfigResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let mut req = request.into_inner();
        req.topic_name = normalize_topic_path(&req.topic_name)?;
        let Some(config) = self
            .topic_manager
            .get_topic_schema_config(&req.topic_name)
            .await?
        else {
            return Ok(Response::new(GetTopicSchemaConfigResponse {
                schema_subject: String::new(),
                validation_policy: ValidationPolicy::None.to_string(),
                enable_payload_validation: false,
                schema_id: 0,
            }));
        };
        let schema_id = self
            .registry
            .subject(&config.subject)
            .await
            .map(|m| m.id)
            .unwrap_or(0);
        Ok(Response::new(GetTopicSchemaConfigResponse {
            schema_subject: config.subject,
            validation_policy: config.validation_policy.to_string(),
            enable_payload_validation: config.enable_payload_validation,
            schema_id,
        }))
    }

    async fn list_subjects(
        &self,
        request: Request<ListSubjectsRequest>,
    ) -> Result<Response<ListSubjectsResponse>, Status> {
        enforce_schema_read(&get_security_context(&request)?, &self.security).await?;
        let subjects = self
            .registry
            .list_subjects()
            .await
            .map_err(to_status)?
            .into_iter()
            .map(|r| SubjectSummary {
                schema_type: r.subject.schema_type.to_string(),
                latest_version: r.subject.latest_version,
                compatibility_mode: r.subject.compatibility_mode.to_string(),
                schema_id: r.subject.id,
                tags: r.version.tags,
                subject: r.subject.subject,
            })
            .collect();
        Ok(Response::new(ListSubjectsResponse { subjects }))
    }
}
