//! gRPC client for connecting to the cloud cluster's `EdgeReplicatorService`.
//!
//! Uses `DanubeClient` internally for:
//! - **Topic lookup** — resolves which broker owns each topic
//! - **Connection pooling** — TLS-configured channels cached per broker
//! - **Auth** — JWT token injected via gRPC metadata
//!
//! The edge may connect to multiple brokers in the cluster simultaneously,
//! since different topics can be assigned to different brokers.
//!
//! ## Lifecycle
//!
//! At startup, `register_edge()` sends the full topic list + schema subjects
//! to any cluster broker (via the entry-point URL). The cluster creates topics,
//! resolves schemas, and stores per-edge state in Raft.
//!
//! Periodically, `edge_heartbeat()` sends the current `config_version` to
//! detect schema or topic changes on the cluster.
//!
//! For data replication, `get_or_connect()` does per-topic lookups to find
//! the owning broker, caching the connection for reuse.

use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, Result};
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::Request;
use tracing::{debug, error, info, warn};

use danube_client::DanubeClient;
use danube_core::edge_proto::edge_replicator_service_client::EdgeReplicatorServiceClient;
use danube_core::edge_proto::{
    EdgeHeartbeatRequest, EdgeTopicDeclaration, RegisterEdgeRequest, ReplicateBatch,
};
use danube_core::message::StreamMessage;
use danube_core::proto::StreamMessage as ProtoStreamMessage;

use crate::config::CloudTls;
use crate::edge_service::{
    EdgeChangeType, HeartbeatChange, HeartbeatResponse, RegisterEdgeResult, ResolvedSchemaInfo,
    TopicRegistrationInfo,
};

type EdgeGrpcClient = EdgeReplicatorServiceClient<tonic::transport::Channel>;

/// Client for connecting to the cloud cluster's EdgeReplicatorService.
///
/// Maintains per-topic state for data replication:
///
/// - **`registered_topics`** — Topics confirmed to exist on the cloud cluster.
///   Populated by `register_edge()`. A topic must be in this set before
///   `get_or_connect()` will attempt a lookup.
///
/// - **`topic_clients`** — Cached gRPC clients for data replication (post-lookup).
///   On connection failure, call `invalidate_topic_client()` to force a
///   fresh lookup on the next `get_or_connect()`.
pub struct EdgeCloudClient {
    client: DanubeClient,
    /// Cloud cluster entry-point URL (e.g., `http://cloud:6650`).
    /// Used for `RegisterEdge` and `EdgeHeartbeat` calls — goes to any
    /// cluster broker since these operate on Raft (not topic-specific).
    cloud_url: String,
    edge_name: String,
    token: danube_core::secret::Secret,
    /// Topics that have been successfully registered on the cloud cluster.
    registered_topics: Mutex<HashSet<String>>,
    /// Cache: topic_name → ready gRPC client for the broker that owns this topic.
    topic_clients: Mutex<HashMap<String, EdgeGrpcClient>>,
}

impl EdgeCloudClient {
    /// Create a new edge cloud client.
    ///
    /// The `cloud_url` is the initial entry point for topic lookups and
    /// `RegisterEdge`/`EdgeHeartbeat` calls. Data connections may go to
    /// different brokers depending on topic assignment.
    ///
    /// `tls` sets the cluster CA and an optional client certificate (mTLS);
    /// it is applied before the token so the token keeps that TLS config.
    pub async fn new(
        cloud_url: &str,
        edge_name: &str,
        token: &str,
        tls: &CloudTls,
    ) -> Result<Self> {
        tls.validate()?;
        let mut builder = DanubeClient::builder().service_url(cloud_url);

        builder = match (&tls.ca_cert, &tls.cert, &tls.key) {
            (Some(ca), Some(cert), Some(key)) => builder.with_mtls(ca, cert, key).map_err(|e| {
                anyhow!("cannot read the cloud TLS files ({ca}, {cert}, {key}): {e}")
            })?,
            (Some(ca), _, _) => builder
                .with_tls(ca)
                .map_err(|e| anyhow!("cannot read the cloud CA certificate {ca}: {e}"))?,
            _ => {
                if cloud_url.starts_with("https://") {
                    // The client trusts no system roots: without a CA no
                    // cluster certificate verifies, and the only error is
                    // a bare "transport error".
                    warn!(
                        cloud_url,
                        "no cloud CA certificate: the cluster's TLS certificate cannot be \
                         verified; set --cloud-ca-cert (for a public CA, the system bundle)"
                    );
                }
                builder
            }
        };

        if !token.is_empty() {
            builder = builder.with_token(token);
        }

        let client = builder.build().await.map_err(|e| anyhow!("{}", e))?;

        Ok(Self {
            client,
            cloud_url: cloud_url.to_string(),
            edge_name: edge_name.to_string(),
            token: token.into(),
            registered_topics: Mutex::new(HashSet::new()),
            topic_clients: Mutex::new(HashMap::new()),
        })
    }

    // =====================================================================
    // Edge Registration
    // =====================================================================

    /// Register this edge with the cluster.
    ///
    /// Sends the full list of topics and schema subjects to the cluster.
    /// The cluster creates topics (idempotent), resolves schemas from its
    /// registry, stores per-edge state in Raft, and returns the resolved state.
    ///
    /// Called once at startup. Uses the entry-point broker (`cloud_url`)
    /// directly — not a topic lookup — because `RegisterEdge` writes to
    /// shared Raft, so any cluster broker handles it.
    pub async fn register_edge(
        &self,
        edge_name: &str,
        topics: Vec<(String, Option<String>)>,
    ) -> Result<RegisterEdgeResult> {
        let mut client = self.connect_entry_point().await?;

        let declarations: Vec<EdgeTopicDeclaration> = topics
            .iter()
            .map(|(topic_name, schema_subject)| EdgeTopicDeclaration {
                topic_name: topic_name.clone(),
                schema_subject: schema_subject.clone(),
            })
            .collect();

        let mut request = Request::new(RegisterEdgeRequest {
            edge_name: edge_name.to_string(),
            topics: declarations,
        });
        self.authenticate(&mut request);

        let response = client.register_edge(request).await?.into_inner();

        if !response.success {
            return Err(anyhow!("edge registration failed: {}", response.message));
        }

        // Update registered topics set
        {
            let mut registered = self.registered_topics.lock().await;
            for result in &response.topics {
                if result.error.is_empty() {
                    registered.insert(result.topic_name.clone());
                }
            }
        }

        // Convert proto response to domain types
        let topic_results: Vec<TopicRegistrationInfo> = response
            .topics
            .into_iter()
            .map(|t| {
                let schema = t.schema.map(|s| ResolvedSchemaInfo {
                    subject: s.subject,
                    schema_id: s.schema_id,
                    schema_version: s.schema_version,
                    schema_type: s.schema_type,
                    schema_definition: s.schema_definition,
                    fingerprint: s.fingerprint,
                });
                TopicRegistrationInfo {
                    topic_name: t.topic_name,
                    topic_created: t.topic_created,
                    schema_resolved: t.schema_resolved,
                    schema,
                    error: t.error,
                }
            })
            .collect();

        info!(
            edge_name = %edge_name,
            topics = topic_results.len(),
            config_version = response.config_version,
            "edge registered with cluster"
        );

        Ok(RegisterEdgeResult {
            config_version: response.config_version,
            topics: topic_results,
        })
    }

    // =====================================================================
    // Heartbeat
    // =====================================================================

    /// Periodic heartbeat to detect changes on the cluster.
    ///
    /// Sends the current `config_version`. If the cluster's version matches,
    /// returns a fast "no changes" response. If it differs, returns a list
    /// of changes (schema updates, topic removals, etc.).
    pub async fn edge_heartbeat(
        &self,
        edge_name: &str,
        config_version: u64,
    ) -> Result<HeartbeatResponse> {
        let mut client = self.connect_entry_point().await?;

        let mut request = Request::new(EdgeHeartbeatRequest {
            edge_name: edge_name.to_string(),
            config_version,
        });
        self.authenticate(&mut request);

        let response = client.edge_heartbeat(request).await?.into_inner();

        let changes: Vec<HeartbeatChange> = response
            .changes
            .into_iter()
            .map(|c| {
                let change_type = match c.change_type {
                    0 => EdgeChangeType::SchemaUpdated,
                    1 => EdgeChangeType::SchemaRemoved,
                    2 => EdgeChangeType::TopicRemoved,
                    _ => EdgeChangeType::SchemaUpdated, // fallback
                };
                let schema = c.schema.map(|s| ResolvedSchemaInfo {
                    subject: s.subject,
                    schema_id: s.schema_id,
                    schema_version: s.schema_version,
                    schema_type: s.schema_type,
                    schema_definition: s.schema_definition,
                    fingerprint: s.fingerprint,
                });
                HeartbeatChange {
                    topic_name: c.topic_name,
                    change_type,
                    schema,
                }
            })
            .collect();

        Ok(HeartbeatResponse {
            changed: response.changed,
            config_version: response.config_version,
            changes,
        })
    }

    // =====================================================================
    // Data connection (post-registration)
    // =====================================================================

    /// Get or create a cached gRPC client for the broker that owns a topic.
    ///
    /// **Precondition**: the topic must have been registered via `register_edge()`.
    /// If the topic is not in `registered_topics`, this returns an error.
    ///
    /// On first call for a topic: does a topic lookup to resolve the owning
    /// broker, connects, caches the client.
    ///
    /// If the topic lookup fails for a topic that *was* registered, it means the
    /// topic was deleted from the remote cluster. Returns a specific error
    /// so the caller can stop replication for this topic.
    async fn get_or_connect(&self, topic_name: &str) -> Result<EdgeGrpcClient> {
        // Fast path: return cached client
        {
            let cache = self.topic_clients.lock().await;
            if let Some(client) = cache.get(topic_name) {
                return Ok(client.clone());
            }
        }

        // Verify the topic was registered on cloud
        {
            let registered = self.registered_topics.lock().await;
            if !registered.contains(topic_name) {
                return Err(anyhow!(
                    "topic '{}' was not registered on the cloud cluster — cannot connect",
                    topic_name
                ));
            }
        }

        // Lookup the owning broker
        let broker = match self.client.resolve_topic_broker(topic_name).await {
            Ok(b) => b,
            Err(e) => {
                error!(
                    topic = %topic_name,
                    error = %e,
                    "topic lookup failed for a registered topic — topic may have been \
                     deleted from the remote cluster, replication should stop"
                );
                return Err(anyhow!(
                    "topic '{}' no longer exists on cloud cluster: {}",
                    topic_name,
                    e
                ));
            }
        };

        debug!(
            topic = %topic_name,
            broker_url = %broker.connect_url,
            "resolved topic → broker, creating client"
        );

        let channel = self
            .client
            .get_broker_channel(&broker)
            .await
            .map_err(|e| anyhow!("connection to broker failed: {}", error_chain(&e)))?;

        let edge_client = EdgeReplicatorServiceClient::new(channel);

        // Cache the ready client
        let mut cache = self.topic_clients.lock().await;
        cache.insert(topic_name.to_string(), edge_client.clone());

        Ok(edge_client)
    }

    /// Invalidate the cached client for a topic.
    ///
    /// Called on connection failure so the next `get_or_connect()` does a
    /// fresh lookup — the topic may have moved to a different broker.
    pub async fn invalidate_topic_client(&self, topic_name: &str) {
        let mut cache = self.topic_clients.lock().await;
        if cache.remove(topic_name).is_some() {
            debug!(topic = %topic_name, "invalidated cached broker client");
        }
    }

    // =====================================================================
    // Data replication
    // =====================================================================

    /// Send a batch of messages for a topic to the cloud cluster.
    ///
    /// Uses the cached gRPC client for the topic's broker.
    /// On connection failure, the caller should call `invalidate_topic_client()`
    /// and retry — the next call will re-lookup and create a new client.
    pub async fn send_batch(
        &self,
        topic_name: &str,
        messages: Vec<StreamMessage>,
        batch_last_offset: u64,
    ) -> Result<u64> {
        let mut client = self.get_or_connect(topic_name).await?;

        // Convert internal StreamMessages to proto StreamMessages
        let proto_messages: Vec<ProtoStreamMessage> =
            messages.into_iter().map(ProtoStreamMessage::from).collect();

        let batch = ReplicateBatch {
            topic_name: topic_name.to_string(),
            messages: proto_messages,
            batch_last_offset,
        };

        // Create a one-shot stream for this batch
        let (tx, rx) = mpsc::channel(1);
        tx.send(batch)
            .await
            .map_err(|_| anyhow!("channel send failed"))?;
        drop(tx); // Close the sending side after sending the batch

        let request_stream = ReceiverStream::new(rx);
        let mut request = Request::new(request_stream);
        self.authenticate(&mut request);

        let response = client.replicate_data(request).await?;
        let mut ack_stream = response.into_inner();

        // Wait for the ack
        match ack_stream.next().await {
            Some(Ok(ack)) => Ok(ack.acked_offset),
            Some(Err(e)) => Err(anyhow!("replication error: {}", e)),
            None => Err(anyhow!("no ack received from cloud cluster")),
        }
    }

    // =====================================================================
    // Helpers
    // =====================================================================

    /// Connect to the cloud cluster entry-point broker.
    ///
    /// Used for `RegisterEdge` and `EdgeHeartbeat` which can go to any
    /// cluster node (these RPCs operate on shared Raft). The connection is
    /// cached by DanubeClient's connection manager, so repeated calls reuse
    /// the same channel.
    async fn connect_entry_point(&self) -> Result<EdgeGrpcClient> {
        let cloud_uri: tonic::transport::Uri = self
            .cloud_url
            .parse()
            .map_err(|e| anyhow!("invalid cloud_url '{}': {}", self.cloud_url, e))?;

        let channel = self
            .client
            .get_broker_channel(&danube_client::BrokerAddress {
                broker_url: cloud_uri.clone(),
                connect_url: cloud_uri,
                proxy: false,
            })
            .await
            .map_err(|e| anyhow!("failed to connect to cloud cluster: {}", error_chain(&e)))?;

        Ok(EdgeReplicatorServiceClient::new(channel))
    }

    /// Attach the JWT bearer token to a gRPC request.
    fn authenticate<T>(&self, request: &mut Request<T>) {
        if !self.token.is_empty() {
            let bearer = format!("Bearer {}", self.token.expose());
            if let Ok(value) = bearer.parse::<MetadataValue<_>>() {
                request.metadata_mut().insert("authorization", value);
            }
        }
    }

    /// Get the edge name.
    pub fn edge_name(&self) -> &str {
        &self.edge_name
    }
}

/// An error and its sources, so a TLS failure names its cause (for example
/// an unsupported certificate) instead of a bare "transport error".
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        let text = e.to_string();
        if !out.ends_with(&text) {
            out.push_str(": ");
            out.push_str(&text);
        }
        source = e.source();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_missing_ca_file_is_named_in_the_error() {
        let tls = CloudTls {
            ca_cert: Some("/nonexistent/danube-ca.pem".into()),
            ..Default::default()
        };
        let err = EdgeCloudClient::new("https://cloud:6650", "e1", "", &tls)
            .await
            .err()
            .expect("missing CA must fail")
            .to_string();
        assert!(err.contains("/nonexistent/danube-ca.pem"), "{err}");
    }

    #[test]
    fn error_chain_names_the_cause_once() {
        #[derive(Debug)]
        struct Leaf;
        impl std::fmt::Display for Leaf {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "UnsupportedCertVersion")
            }
        }
        impl std::error::Error for Leaf {}
        #[derive(Debug)]
        struct Top(Leaf);
        impl std::fmt::Display for Top {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "transport error")
            }
        }
        impl std::error::Error for Top {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        assert_eq!(
            error_chain(&Top(Leaf)),
            "transport error: UnsupportedCertVersion"
        );
    }

    #[tokio::test]
    async fn a_client_certificate_without_a_ca_is_refused() {
        let tls = CloudTls {
            ca_cert: None,
            cert: Some("c.pem".into()),
            key: Some("k.pem".into()),
        };
        let err = EdgeCloudClient::new("https://cloud:6650", "e1", "", &tls)
            .await
            .err()
            .expect("mTLS without a CA must fail")
            .to_string();
        assert!(err.contains("CA"), "{err}");
    }
}
