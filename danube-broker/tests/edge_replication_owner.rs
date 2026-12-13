//! Edge replication goes to the topic's owner only.
//!
//! Sends the same replicated batch straight to each broker of the 3-node test
//! cluster (127.0.0.1:6650-6652, no auth): exactly one broker, the owner,
//! accepts it; the others answer `Unavailable` so the edge looks the owner up
//! again. Before, any broker wrote the batch into a WAL of its own.
//!
//! The edge is named `default` so its topic lives in the existing `default`
//! namespace (an edge's topics must be in the namespace named after it).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use danube_core::edge_proto::edge_replicator_service_client::EdgeReplicatorServiceClient;
use danube_core::edge_proto::{EdgeTopicDeclaration, RegisterEdgeRequest, ReplicateBatch};
use danube_core::proto::{MsgId, StreamMessage};
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use tonic::{Code, Status};

const BROKERS: [&str; 3] = [
    "http://127.0.0.1:6650",
    "http://127.0.0.1:6651",
    "http://127.0.0.1:6652",
];

async fn client(endpoint: &str) -> Result<EdgeReplicatorServiceClient<Channel>> {
    Ok(EdgeReplicatorServiceClient::connect(endpoint.to_string()).await?)
}

fn batch(topic: &str) -> ReplicateBatch {
    ReplicateBatch {
        topic_name: topic.to_string(),
        messages: vec![StreamMessage {
            msg_id: Some(MsgId {
                topic_name: topic.to_string(),
                topic_offset: 0,
                ..Default::default()
            }),
            payload: b"edge-owner".to_vec().into(),
            publish_time: 1,
            producer_name: "edge-owner-test".to_string(),
            ..Default::default()
        }],
        batch_last_offset: 0,
    }
}

async fn replicate_one(endpoint: &str, topic: &str) -> Result<u64, Status> {
    let mut c = client(endpoint)
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let mut responses = c
        .replicate_data(tokio_stream::iter(vec![batch(topic)]))
        .await?
        .into_inner();
    match responses.next().await {
        Some(Ok(ack)) => Ok(ack.acked_offset),
        Some(Err(status)) => Err(status),
        None => Err(Status::unknown("stream closed without a response")),
    }
}

#[tokio::test]
async fn only_the_owner_accepts_replicated_batches() -> Result<()> {
    let id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let topic = format!("/default/edge-owner-{id}");

    client(BROKERS[0])
        .await?
        .register_edge(RegisterEdgeRequest {
            edge_name: "default".to_string(),
            topics: vec![EdgeTopicDeclaration {
                topic_name: topic.clone(),
                schema_subject: None,
            }],
        })
        .await?;

    // The load manager assigns the new topic asynchronously.
    let mut results = Vec::new();
    for _ in 0..40 {
        results.clear();
        for endpoint in BROKERS {
            results.push((endpoint, replicate_one(endpoint, &topic).await));
        }
        if results.iter().any(|(_, r)| r.is_ok()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let accepted: Vec<_> = results.iter().filter(|(_, r)| r.is_ok()).collect();
    assert_eq!(
        accepted.len(),
        1,
        "exactly one owner must accept: {results:?}"
    );
    for (endpoint, result) in &results {
        if let Err(status) = result {
            assert_eq!(
                status.code(),
                Code::Unavailable,
                "{endpoint}: a non-owner must ask for a new lookup, got {status:?}"
            );
        }
    }

    // A resend to the owner (lost ack) is acknowledged again.
    let owner = accepted[0].0;
    assert_eq!(replicate_one(owner, &topic).await?, 0);
    Ok(())
}
