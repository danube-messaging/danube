//! Edge replication authorization E2E test.
//!
//! Calls the cluster's `EdgeReplicatorService` RPCs directly (as an edge node
//! would) against a broker started with TLS + JWT auth, and checks that each
//! RPC requires the `Replicate` permission:
//! - `register_edge` / `edge_heartbeat`: `Replicate` on namespace `/{edge}`
//! - `replicate_data`: `Replicate` on the topic, and the topic must be one its
//!   edge registered
//!
//! The security-e2e workflow creates namespaces `edge-sec` and `edge-other`, a
//! role `edge-replicator` with `Replicate`, and binds the edge principal to
//! namespace `edge-sec` only.
//!
//! Environment variables (set by the workflow):
//!   DANUBE_BROKER_ENDPOINT: e.g. "https://127.0.0.1:6650"
//!   DANUBE_CA_CERT        : path to the CA cert
//!   DANUBE_EDGE_TOKEN: JWT with `Replicate` on namespace `edge-sec`
//!   DANUBE_DENIED_TOKEN: JWT for a principal with no bindings

use anyhow::Result;
use danube_core::edge_proto::edge_replicator_service_client::EdgeReplicatorServiceClient;
use danube_core::edge_proto::{
    EdgeHeartbeatRequest, EdgeTopicDeclaration, RegisterEdgeRequest, ReplicateBatch,
};
use danube_core::proto::{MsgId, StreamMessage};
use rustls::crypto;
use tokio::sync::OnceCell;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};
use tonic::{Code, Request, Status};

static CRYPTO_PROVIDER: OnceCell<()> = OnceCell::const_new();

const EDGE: &str = "edge-sec";
const OTHER_EDGE: &str = "edge-other";

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{} env var must be set", name))
}

type EdgeClient = EdgeReplicatorServiceClient<
    InterceptedService<Channel, Box<dyn FnMut(Request<()>) -> Result<Request<()>, Status> + Send>>,
>;

async fn edge_client(token: String) -> Result<EdgeClient> {
    CRYPTO_PROVIDER
        .get_or_init(|| async {
            let _ = crypto::aws_lc_rs::default_provider().install_default();
        })
        .await;

    let ca = std::fs::read(env("DANUBE_CA_CERT"))?;
    let channel = Channel::from_shared(env("DANUBE_BROKER_ENDPOINT"))?
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca)))?
        .connect()
        .await?;
    let bearer = MetadataValue::try_from(format!("Bearer {token}"))?;
    let interceptor: Box<dyn FnMut(Request<()>) -> Result<Request<()>, Status> + Send> =
        Box::new(move |mut req: Request<()>| {
            req.metadata_mut().insert("authorization", bearer.clone());
            Ok(req)
        });
    Ok(EdgeReplicatorServiceClient::with_interceptor(
        channel,
        interceptor,
    ))
}

fn register_request(edge: &str, topics: &[&str]) -> RegisterEdgeRequest {
    RegisterEdgeRequest {
        edge_name: edge.to_string(),
        topics: topics
            .iter()
            .map(|t| EdgeTopicDeclaration {
                topic_name: t.to_string(),
                schema_subject: None,
            })
            .collect(),
    }
}

fn batch(topic: &str, offset: u64) -> ReplicateBatch {
    ReplicateBatch {
        topic_name: topic.to_string(),
        messages: vec![StreamMessage {
            msg_id: Some(MsgId {
                topic_name: topic.to_string(),
                topic_offset: offset,
                ..Default::default()
            }),
            payload: format!("edge-rbac-{offset}").into_bytes().into(),
            publish_time: 1,
            producer_name: "edge-rbac-e2e".to_string(),
            ..Default::default()
        }],
        batch_last_offset: offset,
    }
}

/// Send one batch on a fresh `replicate_data` stream and return the first
/// response: `Ok(acked_offset)` or the error status.
async fn replicate_one(client: &mut EdgeClient, batch: ReplicateBatch) -> Result<u64, Status> {
    let mut responses = client
        .replicate_data(tokio_stream::iter(vec![batch]))
        .await?
        .into_inner();
    match responses.next().await {
        Some(Ok(ack)) => Ok(ack.acked_offset),
        Some(Err(status)) => Err(status),
        None => Err(Status::unknown("stream closed without a response")),
    }
}

fn assert_denied<T: std::fmt::Debug>(result: Result<T, Status>, what: &str) {
    match result {
        Err(status) => assert_eq!(
            status.code(),
            Code::PermissionDenied,
            "{what}: expected PermissionDenied, got {status:?}"
        ),
        Ok(v) => panic!("{what}: expected PermissionDenied, got Ok({v:?})"),
    }
}

/// The edge token can register, heartbeat and replicate for its own edge.
#[tokio::test]
#[ignore = "requires security e2e workflow"]
async fn edge_rbac_allowed_for_own_namespace() -> Result<()> {
    let mut client = edge_client(env("DANUBE_EDGE_TOKEN")).await?;
    let topic = format!("/{EDGE}/data");

    let resp = client
        .register_edge(register_request(EDGE, &[&topic]))
        .await?
        .into_inner();
    assert!(resp.success, "register_edge: {}", resp.message);
    assert!(resp.topics.iter().all(|t| t.error.is_empty()), "{resp:?}");

    let hb = client
        .edge_heartbeat(EdgeHeartbeatRequest {
            edge_name: EDGE.to_string(),
            config_version: resp.config_version,
        })
        .await?
        .into_inner();
    assert!(!hb.changed);

    let acked = replicate_one(&mut client, batch(&topic, 1)).await?;
    assert_eq!(acked, 1);

    // A message without msg_id is refused with InvalidArgument, not a
    // dropped stream (the conversion used to panic the replicate task).
    let mut bad = batch(&topic, 2);
    bad.messages[0].msg_id = None;
    match replicate_one(&mut client, bad).await {
        Err(status) => assert_eq!(status.code(), Code::InvalidArgument, "{status:?}"),
        Ok(v) => panic!("batch without msg_id: expected InvalidArgument, got Ok({v})"),
    }
    Ok(())
}

/// The edge token cannot act as another edge, or write topics its edge did
/// not register.
#[tokio::test]
#[ignore = "requires security e2e workflow"]
async fn edge_rbac_denied_outside_own_edge() -> Result<()> {
    let mut client = edge_client(env("DANUBE_EDGE_TOKEN")).await?;

    let other_topic = format!("/{OTHER_EDGE}/data");
    assert_denied(
        client
            .register_edge(register_request(OTHER_EDGE, &[&other_topic]))
            .await,
        "register_edge as another edge",
    );
    assert_denied(
        client
            .edge_heartbeat(EdgeHeartbeatRequest {
                edge_name: OTHER_EDGE.to_string(),
                config_version: 1,
            })
            .await,
        "edge_heartbeat as another edge",
    );
    assert_denied(
        replicate_one(&mut client, batch(&other_topic, 1)).await,
        "replicate into another edge's namespace",
    );
    assert_denied(
        replicate_one(&mut client, batch(&format!("/{EDGE}/never-registered"), 1)).await,
        "replicate into an unregistered topic of its own namespace",
    );
    Ok(())
}

/// A token without any binding is refused on every RPC.
#[tokio::test]
#[ignore = "requires security e2e workflow"]
async fn edge_rbac_denied_without_binding() -> Result<()> {
    let mut client = edge_client(env("DANUBE_DENIED_TOKEN")).await?;
    let topic = format!("/{EDGE}/data");

    assert_denied(
        client
            .register_edge(register_request(EDGE, &[&topic]))
            .await,
        "register_edge without binding",
    );
    assert_denied(
        client
            .edge_heartbeat(EdgeHeartbeatRequest {
                edge_name: EDGE.to_string(),
                config_version: 1,
            })
            .await,
        "edge_heartbeat without binding",
    );
    assert_denied(
        replicate_one(&mut client, batch(&topic, 2)).await,
        "replicate without binding",
    );
    Ok(())
}
