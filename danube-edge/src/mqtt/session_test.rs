//! Session tests over a real TCP socket with raw MQTT v3.1.1 packets:
//! `PUBACK` follows the WAL write, keeps `PUBLISH` order, is withheld when the
//! write fails, and still goes out for messages flushed at shutdown.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;

use crate::config::TopicMapping;
use crate::mqtt::bridge::TopicRouter;
use crate::mqtt::ingester::tests::{ingester_with, MockStorage, TOPIC};
use crate::mqtt::ingester::{MqttIngester, MqttIngesterConfig};

const PUBACK: u8 = 0x40;
const PINGRESP: u8 = 0xD0;

struct Harness {
    client: TcpStream,
    ingester: Arc<MqttIngester>,
    shutdown: watch::Sender<bool>,
    session: JoinHandle<()>,
    _flush: Option<JoinHandle<()>>,
}

/// One session on a local socket, connected (CONNACK read). With
/// `batch_timeout`, the ingester flush loop runs; without, only explicit
/// flushes write.
async fn start(storage: Arc<MockStorage>, batch_timeout: Option<Duration>) -> Harness {
    let config = MqttIngesterConfig {
        batch_size: 100,
        batch_timeout: batch_timeout.unwrap_or(Duration::from_secs(3600)),
    };
    let ingester = ingester_with(config, storage).await;
    let router = Arc::new(TopicRouter::new(&[TopicMapping {
        mqtt_pattern: "device/#".into(),
        danube_topic: TOPIC.into(),
        schema_subject: None,
        validation_policy: None,
        extract_attributes: HashMap::new(),
    }]));
    let (shutdown, shutdown_rx) = watch::channel(false);
    let flush =
        batch_timeout.map(|_| tokio::spawn(ingester.clone().run_flush_loop(shutdown_rx.clone())));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let session_ingester = ingester.clone();
    let session = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        super::run_session(socket, peer, router, session_ingester, 1 << 20, shutdown_rx).await;
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&connect("c1")).await.unwrap();
    let (kind, body) = read_packet(&mut client).await.expect("CONNACK");
    assert_eq!((kind, body), (0x20, vec![0, 0]), "CONNACK accepted");

    Harness {
        client,
        ingester,
        shutdown,
        session,
        _flush: flush,
    }
}

fn with_len(first: u8, body: Vec<u8>) -> Vec<u8> {
    assert!(body.len() < 128);
    let mut out = vec![first, body.len() as u8];
    out.extend(body);
    out
}

fn str_field(s: &str) -> Vec<u8> {
    let mut out = (s.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect(client_id: &str) -> Vec<u8> {
    let mut body = str_field("MQTT");
    body.extend([4, 0x02, 0, 60]); // v3.1.1, clean session, keep-alive 60s
    body.extend(str_field(client_id));
    with_len(0x10, body)
}

fn publish_qos1(packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = str_field("device/d1/raw");
    body.extend(packet_id.to_be_bytes());
    body.extend_from_slice(payload);
    with_len(0x32, body)
}

/// Next packet as (first byte, body); `None` on EOF or after 300 ms.
async fn read_packet(client: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    tokio::time::timeout(Duration::from_millis(300), async {
        let mut head = [0u8; 2];
        client.read_exact(&mut head).await.ok()?;
        assert!(head[1] < 128, "test reads short packets only");
        let mut body = vec![0u8; head[1] as usize];
        client.read_exact(&mut body).await.ok()?;
        Some((head[0], body))
    })
    .await
    .ok()
    .flatten()
}

fn puback(packet_id: u16) -> (u8, Vec<u8>) {
    (PUBACK, packet_id.to_be_bytes().to_vec())
}

#[tokio::test]
async fn puback_waits_for_the_wal_write_and_keeps_publish_order() {
    let gate = Arc::new(Semaphore::new(0));
    let storage = Arc::new(MockStorage {
        gate: Some(gate.clone()),
        ..Default::default()
    });
    let mut h = start(storage.clone(), Some(Duration::from_millis(10))).await;

    for pid in 1..=3u16 {
        h.client.write_all(&publish_qos1(pid, b"x")).await.unwrap();
    }
    assert_eq!(
        read_packet(&mut h.client).await,
        None,
        "PUBACK before the WAL write"
    );

    gate.add_permits(100);
    for pid in 1..=3u16 {
        assert_eq!(read_packet(&mut h.client).await, Some(puback(pid)));
    }
    assert_eq!(storage.appended_count(), 3);
}

#[tokio::test]
async fn failed_wal_write_withholds_puback() {
    let storage = Arc::new(MockStorage::default());
    storage.fail.store(true, Ordering::SeqCst);
    let mut h = start(storage, Some(Duration::from_millis(10))).await;

    h.client.write_all(&publish_qos1(7, b"x")).await.unwrap();
    h.client.write_all(&[0xC0, 0x00]).await.unwrap(); // PINGREQ
                                                      // The writer skips the failed PUBACK, so the ping answer comes first.
    assert_eq!(read_packet(&mut h.client).await, Some((PINGRESP, vec![])));
    assert_eq!(read_packet(&mut h.client).await, None);
}

#[tokio::test]
async fn shutdown_flush_still_sends_the_pending_puback() {
    let storage = Arc::new(MockStorage::default());
    let mut h = start(storage.clone(), None).await;

    h.client.write_all(&publish_qos1(5, b"x")).await.unwrap();
    assert_eq!(
        read_packet(&mut h.client).await,
        None,
        "nothing flushed yet"
    );

    // What EdgeService::shutdown does: stop sessions, then flush.
    h.shutdown.send(true).unwrap();
    h.ingester.flush_all().await;

    assert_eq!(read_packet(&mut h.client).await, Some(puback(5)));
    assert_eq!(read_packet(&mut h.client).await, None, "connection closed");
    tokio::time::timeout(Duration::from_secs(2), h.session)
        .await
        .expect("session did not end")
        .unwrap();
    assert_eq!(storage.appended_count(), 1);
}
