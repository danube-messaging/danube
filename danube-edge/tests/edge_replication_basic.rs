//! Edge Replication — MQTT in, cloud out
//!
//! Devices publish over MQTT to the edge node; the edge writes its WAL and
//! replicates to the cloud cluster, where a Danube consumer reads.
//! An edge node has no local Danube producers or consumers (ADR 0012), so
//! MQTT is the only way in and the cloud is the only way out.
//!
//! Uses the mappings of the `edge-replication-e2e.yml` workflow:
//! `device/+/raw` -> `/edge1/raw` (no schema) and `device/+/telemetry` ->
//! `/edge1/telemetry` (schema `telemetry-events`). Other tests share these
//! topics, so each test only looks at payloads tagged with its run id.
//!
//! Requires: edge-replication-e2e workflow (3 cluster brokers + 1 edge node).

extern crate danube_client;

use anyhow::{anyhow, Result};
use danube_client::SubType;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout, Duration, Instant};

#[path = "test_utils.rs"]
mod test_utils;

fn run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

/// Subscribe on the cloud before publishing (a new subscription starts at
/// the end of the topic). Retries while the edge has not registered yet.
async fn cloud_consumer(topic: &str, sub: &str) -> Result<danube_client::Consumer> {
    let cloud = test_utils::cloud_client().await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut consumer = cloud
            .new_consumer()
            .with_topic(topic)
            .with_consumer_name(format!("{sub}-consumer"))
            .with_subscription(sub)
            .with_subscription_type(SubType::Exclusive)
            .build()?;
        match consumer.subscribe().await {
            Ok(_) => return Ok(consumer),
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(500)).await,
            Err(e) => return Err(anyhow!("topic '{topic}' not available on cloud: {e}")),
        }
    }
}

/// Payloads from the cloud that start with `prefix`, until `count` arrived.
async fn receive_tagged(
    consumer: &mut danube_client::Consumer,
    prefix: &[u8],
    count: usize,
) -> Result<Vec<Vec<u8>>> {
    let mut stream = consumer.receive().await?;
    let mut out = Vec::new();
    timeout(Duration::from_secs(30), async {
        while out.len() < count {
            let Some(msg) = stream.recv().await else {
                break;
            };
            let _ = consumer.ack(&msg).await;
            if msg.payload.starts_with(prefix) {
                out.push(msg.payload.to_vec());
            }
        }
    })
    .await
    .map_err(|_| {
        anyhow!(
            "cloud received {} of {count} messages within 30s",
            out.len()
        )
    })?;
    Ok(out)
}

/// 20 QoS 1 publishes on one connection reach the cloud, in publish order.
#[tokio::test]
#[ignore = "requires edge replication e2e workflow"]
async fn mqtt_publishes_reach_cloud_in_order() -> Result<()> {
    let id = run_id();
    let mut consumer = cloud_consumer("/edge1/raw", &format!("basic-{id}")).await?;

    let prefix = format!("basic-{id}-");
    let messages: Vec<(String, Vec<u8>)> = (0..20)
        .map(|i| {
            (
                format!("device/basic-{id}/raw"),
                format!("{prefix}{i:02}").into_bytes(),
            )
        })
        .collect();
    test_utils::mqtt_publish_all(&format!("basic-{id}"), &messages).await?;

    let got = receive_tagged(&mut consumer, prefix.as_bytes(), messages.len()).await?;
    let sent: Vec<Vec<u8>> = messages.into_iter().map(|(_, p)| p).collect();
    assert_eq!(got, sent, "every message once, in publish order");
    Ok(())
}

/// A schema topic (`telemetry-events`) is ready only after the edge resolved
/// the schema from the cluster; valid JSON is replicated.
#[tokio::test]
#[ignore = "requires edge replication e2e workflow"]
async fn mqtt_schema_topic_replication() -> Result<()> {
    let id = run_id();
    let mut consumer = cloud_consumer("/edge1/telemetry", &format!("schema-{id}")).await?;

    let messages: Vec<(String, Vec<u8>)> = (0..10)
        .map(|i| {
            let payload = format!(
                r#"{{"temperature": {:.1}, "device_id": "schema-{id}-{i}"}}"#,
                20.0 + i as f64 * 0.5
            );
            (
                format!("device/schema-{id}/telemetry"),
                payload.into_bytes(),
            )
        })
        .collect();
    test_utils::mqtt_publish_all(&format!("schema-{id}"), &messages).await?;

    let got = receive_tagged(&mut consumer, br#"{"temperature""#, messages.len()).await?;
    let tag = format!("schema-{id}-");
    let ours = got
        .iter()
        .filter(|p| String::from_utf8_lossy(p).contains(&tag))
        .count();
    assert_eq!(ours, messages.len(), "all telemetry messages replicated");
    Ok(())
}

/// A 100 KB binary payload arrives byte for byte.
#[tokio::test]
#[ignore = "requires edge replication e2e workflow"]
async fn mqtt_payload_integrity() -> Result<()> {
    let id = run_id();
    let mut consumer = cloud_consumer("/edge1/raw", &format!("blob-{id}")).await?;

    let prefix = format!("blob-{id}:");
    let mut blob = prefix.clone().into_bytes();
    blob.extend((0..100_000u32).map(|i| (i % 256) as u8));
    let messages = [(format!("device/blob-{id}/raw"), blob.clone())];
    test_utils::mqtt_publish_all(&format!("blob-{id}"), &messages).await?;

    let got = receive_tagged(&mut consumer, prefix.as_bytes(), 1).await?;
    assert_eq!(got[0].len(), blob.len(), "payload size");
    assert!(got[0] == blob, "payload content");
    Ok(())
}

/// The edge's Danube port refuses producers and consumers with a clear
/// error: MQTT is the only ingest path, consumers belong on the cluster.
#[tokio::test]
#[ignore = "requires edge replication e2e workflow"]
async fn edge_port_refuses_danube_producers_and_consumers() -> Result<()> {
    let edge = test_utils::edge_client().await?;

    let mut producer = edge
        .new_producer()
        .with_topic("/edge1/raw")
        .with_name("edge-local-producer")
        .build()?;
    let err = producer
        .create()
        .await
        .expect_err("edge must refuse producers");
    assert!(
        format!("{err:?}").contains("edge nodes ingest MQTT only"),
        "producer error: {err:?}"
    );

    let mut consumer = edge
        .new_consumer()
        .with_topic("/edge1/raw")
        .with_consumer_name("edge-local-consumer")
        .with_subscription("edge-local-sub")
        .with_subscription_type(SubType::Exclusive)
        .build()?;
    let err = consumer
        .subscribe()
        .await
        .expect_err("edge must refuse consumers");
    assert!(
        format!("{err:?}").contains("edge nodes ingest MQTT only"),
        "consumer error: {err:?}"
    );
    Ok(())
}
