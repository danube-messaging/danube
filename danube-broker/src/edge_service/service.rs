//! gRPC implementation of `EdgeReplicatorService` (cluster side).
//!
//! This service runs on cloud cluster brokers and handles:
//! 1. Edge registration — creates topics, resolves schemas, stores state in Raft
//! 2. Heartbeat — version-based change detection for schema/topic sync
//! 3. Batch message ingestion — direct WAL writes via `EdgeReplicationStorage`
//!
//! Authentication is handled by the broker's gRPC interceptor (JWT or mTLS),
//! like for any client. Authorization is checked here: every RPC requires the
//! `Replicate` permission on the edge's namespace (`register_edge`,
//! `edge_heartbeat`) or on each replicated topic (`replicate_data`), and a
//! replicated topic must be one its edge registered. Without auth the caller
//! is anonymous and always allowed.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, error, info, warn};

use danube_core::edge_proto::edge_replicator_service_server::EdgeReplicatorService;
use danube_core::edge_proto::{
    EdgeChange, EdgeChangeType, EdgeHeartbeatRequest, EdgeHeartbeatResponse, RegisterEdgeRequest,
    RegisterEdgeResponse, ReplicateAck, ReplicateBatch, ResolvedSchema, TopicRegistrationResult,
};
use danube_core::message::StreamMessage;
use danube_core::proto::DispatchStrategy as ProtoDispatchStrategy;

use super::edge_registry::{now_secs, EdgeRegistry, EdgeState, EdgeTopicState};
use super::storage::EdgeReplicationStorage;
use crate::metadata_storage::MetadataStorage;
use crate::resources::SecurityResources;
use crate::security::authn::{get_security_context, SecurityContext};
use crate::security::authz::{enforce_authorization, Permission, Resource};
use crate::topic_cluster::TopicCluster;

use danube_schema::resources::SchemaResources;

/// Cluster-side gRPC service for edge replication.
///
/// - **Registration** (register_edge): creates topics on cluster, resolves schemas
///   from the registry, stores per-edge state in Raft.
/// - **Heartbeat** (edge_heartbeat): version-based change detection. Fast path
///   when nothing changed, returns changelog otherwise.
/// - **Batch ingestion** (replicate_data): handled by `EdgeReplicationStorage`.
///
/// Every RPC requires the `Replicate` permission (see the module docs).
#[derive(Clone)]
pub(crate) struct EdgeReplicatorServiceImpl {
    storage: Arc<EdgeReplicationStorage>,
    topic_cluster: TopicCluster,
    edge_registry: EdgeRegistry<MetadataStorage>,
    schema_resources: SchemaResources,
    security: SecurityResources,
}

impl std::fmt::Debug for EdgeReplicatorServiceImpl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeReplicatorServiceImpl")
            .finish_non_exhaustive()
    }
}

impl EdgeReplicatorServiceImpl {
    pub(crate) fn new(
        storage: Arc<EdgeReplicationStorage>,
        topic_cluster: TopicCluster,
        meta_store: MetadataStorage,
        schema_resources: SchemaResources,
        security: SecurityResources,
    ) -> Self {
        Self {
            storage,
            topic_cluster,
            edge_registry: EdgeRegistry::new(meta_store),
            schema_resources,
            security,
        }
    }

    /// Require `Replicate` on the edge's namespace (`/{edge_name}`).
    async fn authorize_edge(
        &self,
        context: &SecurityContext,
        edge_name: &str,
    ) -> Result<(), Status> {
        validate_edge_name(edge_name)?;
        enforce_authorization(
            context,
            &Resource::Namespace(edge_name.to_string()),
            Permission::Replicate,
            &self.security,
        )
        .await
    }

    /// Resolve a schema subject from the cluster's schema registry.
    ///
    /// Returns a `ResolvedSchema` proto message if the subject exists,
    /// or None if it doesn't.
    async fn resolve_schema(&self, subject: &str) -> Option<ResolvedSchema> {
        // Get metadata (contains schema_id, latest_version, compatibility_mode)
        let metadata = match self.schema_resources.get_metadata(subject).await {
            Ok(m) => m,
            Err(_) => return None,
        };

        // Get the latest version (contains schema definition, fingerprint)
        let latest = match self
            .schema_resources
            .get_version(subject, metadata.latest_version)
            .await
        {
            Ok(v) => v,
            Err(_) => return None,
        };

        // Serialize the schema definition to bytes for the edge
        let schema_definition = serde_json::to_vec(&latest.schema_def).unwrap_or_default();

        Some(ResolvedSchema {
            subject: subject.to_string(),
            schema_id: metadata.id,
            schema_version: latest.version,
            schema_type: latest.schema_def.schema_type().to_string().to_lowercase(),
            schema_definition,
            fingerprint: latest.fingerprint.clone(),
            compatibility_mode: metadata.compatibility_mode.to_string().to_lowercase(),
        })
    }

    /// Access the edge registry (for post-hooks from schema handler).
    #[allow(dead_code)]
    pub(crate) fn edge_registry(&self) -> &EdgeRegistry<MetadataStorage> {
        &self.edge_registry
    }
}

#[tonic::async_trait]
impl EdgeReplicatorService for EdgeReplicatorServiceImpl {
    /// Register (or re-register) an edge broker with the cluster.
    ///
    /// For each declared topic:
    /// 1. Creates the topic on the cluster (idempotent, Reliable dispatch)
    /// 2. Resolves the schema_subject from the cluster's schema registry
    /// 3. Returns the full resolved schema (type, definition, fingerprint) to the edge
    ///
    /// Stores per-edge state in Raft with an initial `config_version`.
    /// On re-registration, diffs against the previous state.
    ///
    /// Auth: requires `Replicate` on namespace `/{edge_name}`, checked before
    /// any topic is created.
    async fn register_edge(
        &self,
        request: Request<RegisterEdgeRequest>,
    ) -> Result<Response<RegisterEdgeResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        let edge_name = &req.edge_name;
        self.authorize_edge(&context, edge_name).await?;

        info!(
            edge_name = %edge_name,
            topics = req.topics.len(),
            "processing edge registration"
        );

        let mut topic_results = Vec::new();
        let mut raft_topics = std::collections::HashMap::new();

        for decl in &req.topics {
            // Validate namespace: topic must start with /{edge_name}/
            let expected_prefix = format!("/{}/", edge_name);
            if !decl.topic_name.starts_with(&expected_prefix) {
                topic_results.push(TopicRegistrationResult {
                    topic_name: decl.topic_name.clone(),
                    topic_created: false,
                    schema_resolved: false,
                    schema: None,
                    error: format!(
                        "topic must be under /{edge_name}/ namespace, got: {}",
                        decl.topic_name
                    ),
                });
                continue;
            }

            // Create topic on cluster (idempotent)
            let topic_created = match self
                .topic_cluster
                .create_on_cluster(
                    &decl.topic_name,
                    Some(ProtoDispatchStrategy::Reliable),
                    None,
                    None,
                )
                .await
            {
                Ok(()) => true,
                Err(status) if status.code() == tonic::Code::AlreadyExists => false,
                Err(e) => {
                    error!(
                        topic = %decl.topic_name,
                        error = %e,
                        "failed to create edge topic on cluster"
                    );
                    topic_results.push(TopicRegistrationResult {
                        topic_name: decl.topic_name.clone(),
                        topic_created: false,
                        schema_resolved: false,
                        schema: None,
                        error: format!("failed to create topic: {}", e),
                    });
                    continue;
                }
            };

            // Resolve schema (if schema_subject declared)
            let (schema_resolved, resolved_schema) = if let Some(ref subject) = decl.schema_subject
            {
                match self.resolve_schema(subject).await {
                    Some(schema) => (true, Some(schema)),
                    None => {
                        warn!(
                            topic = %decl.topic_name,
                            subject = %subject,
                            "schema subject not found in cluster registry"
                        );
                        (false, None)
                    }
                }
            } else {
                // No schema required (raw bytes) → resolved by default
                (true, None)
            };

            // Build Raft state for this topic
            raft_topics.insert(
                decl.topic_name.clone(),
                EdgeTopicState {
                    schema_subject: decl.schema_subject.clone(),
                    schema_id: resolved_schema.as_ref().map(|s| s.schema_id),
                    schema_version: resolved_schema.as_ref().map(|s| s.schema_version),
                    schema_fingerprint: resolved_schema.as_ref().map(|s| s.fingerprint.clone()),
                },
            );

            topic_results.push(TopicRegistrationResult {
                topic_name: decl.topic_name.clone(),
                topic_created,
                schema_resolved,
                schema: resolved_schema,
                error: String::new(),
            });
        }

        // Determine config_version: if re-registering, increment; otherwise start at 1
        let config_version = match self.edge_registry.load_edge_state(edge_name).await {
            Ok(Some(existing)) => existing.config_version + 1,
            _ => 1,
        };

        let now = now_secs();
        let edge_state = EdgeState {
            config_version,
            registered_at: now,
            last_heartbeat: now,
            topics: raft_topics,
        };

        // Store in Raft
        if let Err(e) = self
            .edge_registry
            .store_edge_state(edge_name, &edge_state)
            .await
        {
            error!(
                edge_name = %edge_name,
                error = %e,
                "failed to store edge state in Raft"
            );
            return Err(Status::internal(format!(
                "failed to persist edge state: {}",
                e
            )));
        }

        info!(
            edge_name = %edge_name,
            config_version = config_version,
            topics_ok = topic_results.iter().filter(|t| t.error.is_empty()).count(),
            topics_err = topic_results.iter().filter(|t| !t.error.is_empty()).count(),
            "edge registered successfully"
        );

        Ok(Response::new(RegisterEdgeResponse {
            success: true,
            message: "edge registered".to_string(),
            config_version,
            topics: topic_results,
        }))
    }

    /// Periodic heartbeat from an edge broker.
    ///
    /// Fast path: if the edge's `config_version` matches Raft, returns
    /// `changed=false` immediately — no schema lookups needed.
    ///
    /// Slow path: if versions differ (schema was updated/deleted by admin),
    /// re-resolves all schemas for the edge's topics and returns a changelog.
    ///
    /// Auth: requires `Replicate` on namespace `/{edge_name}`.
    async fn edge_heartbeat(
        &self,
        request: Request<EdgeHeartbeatRequest>,
    ) -> Result<Response<EdgeHeartbeatResponse>, Status> {
        let context = get_security_context(&request)?;
        let req = request.into_inner();
        let edge_name = &req.edge_name;
        self.authorize_edge(&context, edge_name).await?;

        // Load edge state from Raft
        let edge_state = match self.edge_registry.load_edge_state(edge_name).await {
            Ok(Some(state)) => state,
            Ok(None) => {
                return Err(Status::not_found(format!(
                    "edge '{}' not registered — call RegisterEdge first",
                    edge_name
                )));
            }
            Err(e) => {
                return Err(Status::internal(format!(
                    "failed to load edge state: {}",
                    e
                )));
            }
        };

        // At most one Raft write per edge every HEARTBEAT_PERSIST_SECS.
        if edge_state.heartbeat_due(now_secs()) {
            if let Err(e) = self.edge_registry.touch_heartbeat(edge_name).await {
                warn!(
                    edge_name = %edge_name,
                    error = %e,
                    "failed to update heartbeat timestamp"
                );
            }
        }

        // Fast path: version matches — nothing changed
        if edge_state.config_version == req.config_version {
            return Ok(Response::new(EdgeHeartbeatResponse {
                changed: false,
                config_version: edge_state.config_version,
                changes: vec![],
            }));
        }

        // Slow path: version mismatch — re-resolve and build changelog
        debug!(
            edge_name = %edge_name,
            edge_version = req.config_version,
            cluster_version = edge_state.config_version,
            "heartbeat version mismatch, computing changes"
        );

        // Resolve each subject once, then diff against what the edge was told.
        let mut resolved = HashMap::new();
        for subject in edge_state
            .topics
            .values()
            .filter_map(|t| t.schema_subject.clone())
        {
            if !resolved.contains_key(&subject) {
                let schema = self.resolve_schema(&subject).await;
                resolved.insert(subject, schema);
            }
        }
        let changes = schema_changes(&edge_state.topics, &resolved);

        // Remember what the edge was told, so the next diff is against it: a
        // schema removed and later re-created with the same content (same
        // fingerprint) is then sent again, and a sent change is not repeated.
        if !changes.is_empty() {
            if let Err(e) = self
                .edge_registry
                .update_edge_state(edge_name, |state| {
                    record_told(state, &changes);
                    true
                })
                .await
            {
                warn!(edge_name = %edge_name, error = %e, "failed to record heartbeat changes");
            }
        }

        info!(
            edge_name = %edge_name,
            changes = changes.len(),
            config_version = edge_state.config_version,
            "heartbeat responded with changes"
        );

        Ok(Response::new(EdgeHeartbeatResponse {
            changed: !changes.is_empty(),
            config_version: edge_state.config_version,
            changes,
        }))
    }

    type ReplicateDataStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<ReplicateAck, Status>> + Send + 'static>>;

    /// Replicate message batches from edge to cluster.
    ///
    /// Bidirectional stream:
    /// - Edge sends `ReplicateBatch` messages (many messages per batch, one topic per batch)
    /// - Cluster writes directly to WAL via `append_batch()` and sends `ReplicateAck`
    ///
    /// Auth: the first batch of each topic on a stream must pass
    /// `authorize_replicated_topic` (`Replicate` on the topic, and the topic is
    /// registered by its edge). Authorized topics are cached for the stream,
    /// so later batches need no check. A denied batch ends the stream.
    async fn replicate_data(
        &self,
        request: Request<Streaming<ReplicateBatch>>,
    ) -> Result<Response<Self::ReplicateDataStream>, Status> {
        let context = get_security_context(&request)?;
        let mut stream = request.into_inner();
        let storage = self.storage.clone();
        let security = self.security.clone();
        let edge_registry = self.edge_registry.clone();

        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            let mut authorized: HashSet<String> = HashSet::new();
            while let Some(batch_result) = stream.next().await {
                let batch = match batch_result {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(error = %e, "error receiving replicate batch from edge");
                        break;
                    }
                };

                if !authorized.contains(&batch.topic_name) {
                    if let Err(status) = authorize_replicated_topic(
                        &context,
                        &batch.topic_name,
                        &security,
                        &edge_registry,
                    )
                    .await
                    {
                        warn!(
                            topic = %batch.topic_name,
                            principal = context.principal.principal_name(),
                            error = %status.message(),
                            "replicated batch refused"
                        );
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                    authorized.insert(batch.topic_name.clone());
                }

                // The proto -> StreamMessage conversion requires a msg_id
                // (it panics without one): refuse such a batch instead.
                if batch.messages.iter().any(|m| m.msg_id.is_none()) {
                    warn!(topic = %batch.topic_name, "replicated batch has a message without msg_id");
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "every replicated message needs a msg_id",
                        )))
                        .await;
                    break;
                }

                // Convert proto StreamMessages to internal StreamMessages.
                let stream_messages: Vec<StreamMessage> = batch
                    .messages
                    .into_iter()
                    .map(StreamMessage::from)
                    .collect();

                if stream_messages.is_empty() {
                    continue;
                }

                debug!(
                    topic = %batch.topic_name,
                    count = stream_messages.len(),
                    "ingesting replicated batch"
                );

                // Write through the owning topic, skipping messages already
                // written (in-memory watermark, no Raft write per batch).
                match storage
                    .ingest_batch(&batch.topic_name, stream_messages)
                    .await
                {
                    Ok(_outcome) => {
                        let ack = ReplicateAck {
                            topic_name: batch.topic_name.clone(),
                            acked_offset: batch.batch_last_offset,
                        };
                        if tx.send(Ok(ack)).await.is_err() {
                            // Client disconnected
                            break;
                        }
                    }
                    Err(status) => {
                        // Unavailable means another broker owns the topic: the
                        // edge drops its connection and looks the owner up again.
                        if status.code() == tonic::Code::Unavailable {
                            debug!(topic = %batch.topic_name, reason = %status.message(), "replicated batch refused, edge must redo the lookup");
                        } else {
                            error!(
                                topic = %batch.topic_name,
                                error = %status.message(),
                                "failed to ingest replicated batch"
                            );
                        }
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        let out_stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(out_stream)))
    }
}

/// An edge name is also its namespace: non-empty, without `/` or whitespace.
fn validate_edge_name(edge_name: &str) -> Result<(), Status> {
    if edge_name.is_empty() || edge_name.contains('/') || edge_name.chars().any(char::is_whitespace)
    {
        return Err(Status::invalid_argument(format!(
            "invalid edge name '{edge_name}': must be a namespace name (non-empty, no '/' or spaces)"
        )));
    }
    Ok(())
}

/// The edge that owns a replicated topic: its namespace (`/{edge}/{topic}`,
/// where the topic part may be nested). Returns `None` unless the name is a
/// canonical topic path, so a short form like `ingest` (namespace `default`)
/// never maps to an edge.
fn edge_of_topic(topic_name: &str) -> Option<String> {
    let path = danube_core::topic_path::TopicPath::parse(topic_name).ok()?;
    (path.full_path() == topic_name).then(|| path.namespace().to_string())
}

/// Check one replicated topic: `Replicate` on the topic (namespace and
/// cluster bindings apply), and the topic is one its edge registered, so a
/// replicator cannot write into topics outside edge registration.
async fn authorize_replicated_topic(
    context: &SecurityContext,
    topic_name: &str,
    security: &SecurityResources,
    edge_registry: &EdgeRegistry<MetadataStorage>,
) -> Result<(), Status> {
    let edge = edge_of_topic(topic_name).ok_or_else(|| {
        Status::invalid_argument(format!(
            "invalid replicated topic '{topic_name}': expected /edge-name/topic"
        ))
    })?;

    enforce_authorization(
        context,
        &Resource::Topic(topic_name.to_string()),
        Permission::Replicate,
        security,
    )
    .await?;

    match edge_registry.load_edge_state(&edge).await {
        Ok(Some(state)) if state.topics.contains_key(topic_name) => Ok(()),
        Ok(_) => Err(Status::permission_denied(format!(
            "topic '{topic_name}' is not registered by edge '{edge}'"
        ))),
        Err(e) => Err(Status::internal(format!(
            "failed to load edge state for '{edge}': {e}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_name_must_be_a_namespace_name() {
        assert!(validate_edge_name("plant-7").is_ok());
        assert!(validate_edge_name("edge1").is_ok());
        for bad in ["", "a/b", "/plant-7", "plant 7"] {
            let err = validate_edge_name(bad).unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{bad:?}");
        }
    }

    #[test]
    fn edge_of_topic_takes_the_namespace_of_canonical_paths() {
        assert_eq!(edge_of_topic("/plant-7/ingest").as_deref(), Some("plant-7"));
        assert_eq!(edge_of_topic("/edge1/raw").as_deref(), Some("edge1"));
        // Nested topic names are valid: namespace "a", topic "b/c".
        assert_eq!(edge_of_topic("/a/b/c").as_deref(), Some("a"));
        for bad in [
            "",
            "ingest",
            "/plant-7",
            "plant-7/ingest",
            "//ingest",
            "/a/b/",
        ] {
            assert_eq!(edge_of_topic(bad), None, "{bad:?}");
        }
    }
}

/// Schema changes to send an edge: per topic with a subject, the cluster's
/// current schema (`resolved`, by subject) against the one the edge was last
/// told (`topics`, from registration or [`record_told`]).
pub(crate) fn schema_changes(
    topics: &HashMap<String, EdgeTopicState>,
    resolved: &HashMap<String, Option<ResolvedSchema>>,
) -> Vec<EdgeChange> {
    let mut changes = Vec::new();
    for (topic_name, topic_state) in topics {
        let Some(subject) = topic_state.schema_subject.as_ref() else {
            continue;
        };
        match resolved.get(subject).cloned().flatten() {
            Some(new_schema) => {
                if topic_state.schema_fingerprint.as_deref() != Some(&new_schema.fingerprint) {
                    changes.push(EdgeChange {
                        topic_name: topic_name.clone(),
                        change_type: EdgeChangeType::SchemaUpdated as i32,
                        schema: Some(new_schema),
                        detail: format!("schema '{}' updated (fingerprint changed)", subject),
                    });
                }
            }
            None => {
                // Subject gone; tell the edge once, if it had a schema.
                if topic_state.schema_id.is_some() {
                    changes.push(EdgeChange {
                        topic_name: topic_name.clone(),
                        change_type: EdgeChangeType::SchemaRemoved as i32,
                        schema: None,
                        detail: format!("schema subject '{}' no longer exists on cluster", subject),
                    });
                }
            }
        }
    }
    changes
}

/// Store in the edge's state what `changes` told it.
pub(crate) fn record_told(state: &mut EdgeState, changes: &[EdgeChange]) {
    for change in changes {
        let Some(topic) = state.topics.get_mut(&change.topic_name) else {
            continue;
        };
        let schema = change.schema.as_ref();
        topic.schema_id = schema.map(|s| s.schema_id);
        topic.schema_version = schema.map(|s| s.schema_version);
        topic.schema_fingerprint = schema.map(|s| s.fingerprint.clone());
    }
}

#[cfg(test)]
#[path = "service_test.rs"]
mod schema_diff_tests;
