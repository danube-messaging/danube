//! Shared test utilities for danube-edge integration tests.
//!
//! These tests run against a live cluster + edge broker started by the
//! `edge-replication-e2e.yml` GitHub Actions workflow.
//!
//! Environment variables (set by the workflow):
//!   EDGE_BROKER_ENDPOINT   — e.g. "http://127.0.0.1:6653" (edge broker)
//!   CLOUD_BROKER_ENDPOINT  — e.g. "http://127.0.0.1:6650" (cluster entry point)

extern crate danube_client;

use anyhow::Result;
use danube_client::DanubeClient;
use std::time::{SystemTime, UNIX_EPOCH};

/// Connect to the edge broker (local producers write here).
#[allow(dead_code)]
pub async fn edge_client() -> Result<DanubeClient> {
    let endpoint =
        std::env::var("EDGE_BROKER_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6653".into());

    let client = DanubeClient::builder()
        .service_url(&endpoint)
        .build()
        .await?;

    Ok(client)
}

/// Connect to a cloud cluster broker (consumers read from here).
#[allow(dead_code)]
pub async fn cloud_client() -> Result<DanubeClient> {
    let endpoint =
        std::env::var("CLOUD_BROKER_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6650".into());

    let client = DanubeClient::builder()
        .service_url(&endpoint)
        .build()
        .await?;

    Ok(client)
}

/// Generate a unique topic name under a namespace.
#[allow(dead_code)]
pub fn unique_topic(namespace: &str, prefix: &str) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("/{}/{}-{}", namespace, prefix, now)
}

/// MQTT port of the edge node (`EDGE_MQTT_PORT`, default 1883).
#[allow(dead_code)]
pub fn mqtt_port() -> u16 {
    std::env::var("EDGE_MQTT_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1883)
}

/// Publish every `(mqtt_topic, payload)` with QoS 1 over one MQTT v3.1.1
/// connection, in order, and wait until all of them got a `PUBACK`.
#[allow(dead_code)]
pub async fn mqtt_publish_all(client_id: &str, messages: &[(String, Vec<u8>)]) -> Result<()> {
    use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
    let mut opts = MqttOptions::new(client_id, "127.0.0.1", mqtt_port());
    opts.set_keep_alive(std::time::Duration::from_secs(10));
    opts.set_max_packet_size(1 << 20, 1 << 20);
    let (client, mut eventloop) = AsyncClient::new(opts, messages.len().max(1) + 10);
    for (topic, payload) in messages {
        client
            .publish(topic, QoS::AtLeastOnce, false, payload.clone())
            .await?;
    }
    let mut acked = 0;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while acked < messages.len() {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::PubAck(_))) => acked += 1,
                Ok(_) => {}
                Err(e) => return Err(anyhow::anyhow!("MQTT connection error: {e}")),
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("{acked} of {} PUBACKs within 30s", messages.len()))??;
    let _ = client.disconnect().await;
    Ok(())
}
