//! Real-MQTT smoke test: devices publish over MQTT, the cloud receives it.
//!
//! Publishes with `rumqttc` over MQTT v3.1.1 and v5.0 to `danube up edge`,
//! then checks that each message reaches the cloud topic with its
//! `mqtt.topic` and `edge.node_id` attributes. Before `mqtt-frame` 0.2 a v5
//! client could not even connect, and no test noticed: this one would.
//!
//! Uses the mapping `device/+/raw` -> `/edge1/raw` (no schema) from the
//! `edge-replication-e2e.yml` workflow.
//!
//! Requires: edge-replication-e2e workflow (3 cluster brokers + 1 edge node
//! with its MQTT listener on `EDGE_MQTT_PORT`, default 1883).

extern crate danube_client;

use anyhow::{anyhow, Result};
use danube_client::SubType;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout, Duration, Instant};

#[path = "test_utils.rs"]
mod test_utils;

const CLOUD_TOPIC: &str = "/edge1/raw";
const EDGE_NAME: &str = "edge1";

fn mqtt_port() -> u16 {
    std::env::var("EDGE_MQTT_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1883)
}

fn run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

/// Subscribe on the cloud before publishing: a new subscription starts at
/// the end of the topic. Retries while the topic is not registered yet.
async fn cloud_consumer(sub: &str) -> Result<danube_client::Consumer> {
    let cloud = test_utils::cloud_client().await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut consumer = cloud
            .new_consumer()
            .with_topic(CLOUD_TOPIC)
            .with_consumer_name(format!("{sub}-consumer"))
            .with_subscription(sub)
            .with_subscription_type(SubType::Exclusive)
            .build()?;
        match consumer.subscribe().await {
            Ok(_) => return Ok(consumer),
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(500)).await,
            Err(e) => return Err(anyhow!("cannot subscribe to {CLOUD_TOPIC}: {e}")),
        }
    }
}

/// Publish one QoS 1 message over MQTT v3.1.1 and wait for its PUBACK.
async fn publish_v311(client_id: &str, topic: &str, payload: &str) -> Result<()> {
    use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
    let mut opts = MqttOptions::new(client_id, "127.0.0.1", mqtt_port());
    opts.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(opts, 10);
    client
        .publish(topic, QoS::AtLeastOnce, false, payload.as_bytes().to_vec())
        .await?;
    let acked = timeout(Duration::from_secs(15), async {
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::PubAck(_))) => return Ok(()),
                Ok(_) => {}
                Err(e) => return Err(anyhow!("MQTT v3.1.1 connection error: {e}")),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("MQTT v3.1.1: no PUBACK within 15s"))?;
    let _ = client.disconnect().await;
    acked
}

/// Publish one QoS 1 message over MQTT v5.0 and wait for a successful PUBACK.
async fn publish_v5(client_id: &str, topic: &str, payload: &str) -> Result<()> {
    use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason};
    use rumqttc::v5::mqttbytes::QoS;
    use rumqttc::v5::{AsyncClient, Event, MqttOptions};
    let mut opts = MqttOptions::new(client_id, "127.0.0.1", mqtt_port());
    opts.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(opts, 10);
    client
        .publish(topic, QoS::AtLeastOnce, false, payload.as_bytes().to_vec())
        .await?;
    let acked = timeout(Duration::from_secs(15), async {
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::PubAck(ack))) => {
                    return match ack.reason {
                        PubAckReason::Success => Ok(()),
                        other => Err(anyhow!("MQTT v5 PUBACK reason {other:?}")),
                    }
                }
                Ok(_) => {}
                Err(e) => return Err(anyhow!("MQTT v5 connection error: {e}")),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("MQTT v5: no PUBACK within 15s (CONNACK not accepted?)"))?;
    let _ = client.disconnect().await;
    acked
}

/// Receive from the cloud until every expected payload arrived, returning
/// the attributes of each. Other messages on the shared topic are skipped.
async fn receive_payloads(
    consumer: &mut danube_client::Consumer,
    expected: &[String],
) -> Result<HashMap<String, HashMap<String, String>>> {
    let mut stream = consumer.receive().await?;
    let mut found = HashMap::new();
    timeout(Duration::from_secs(30), async {
        while found.len() < expected.len() {
            let Some(msg) = stream.recv().await else {
                break;
            };
            let payload = String::from_utf8_lossy(&msg.payload).to_string();
            let _ = consumer.ack(&msg).await;
            if expected.contains(&payload) {
                found.insert(payload, msg.attributes.clone());
            }
        }
    })
    .await
    .map_err(|_| {
        anyhow!(
            "cloud received {} of {} MQTT messages within 30s",
            found.len(),
            expected.len()
        )
    })?;
    Ok(found)
}

#[tokio::test]
#[ignore = "requires edge replication e2e workflow"]
async fn mqtt_v311_and_v5_publish_reaches_cloud() -> Result<()> {
    let id = run_id();
    let mut consumer = cloud_consumer(&format!("mqtt-smoke-{id}")).await?;

    let cases = [
        ("v311", format!("device/smoke-v311-{id}/raw")),
        ("v5", format!("device/smoke-v5-{id}/raw")),
    ];
    let mut expected = Vec::new();
    for (version, topic) in &cases {
        let payload = format!("mqtt-smoke-{version}-{id}");
        let client_id = format!("smoke-{version}-{id}");
        match *version {
            "v311" => publish_v311(&client_id, topic, &payload).await?,
            _ => publish_v5(&client_id, topic, &payload).await?,
        }
        expected.push(payload);
    }

    let found = receive_payloads(&mut consumer, &expected).await?;
    for ((version, topic), payload) in cases.iter().zip(&expected) {
        let attrs = &found[payload];
        assert_eq!(
            attrs.get("mqtt.topic").map(String::as_str),
            Some(topic.as_str()),
            "{version}: mqtt.topic attribute"
        );
        assert_eq!(
            attrs.get("edge.node_id").map(String::as_str),
            Some(EDGE_NAME),
            "{version}: edge.node_id attribute"
        );
    }
    Ok(())
}
