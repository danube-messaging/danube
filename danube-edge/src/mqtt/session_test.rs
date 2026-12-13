//! Session tests over a real TCP socket with raw MQTT 3.1.1 and 5.0 packets:
//! durable PUBACK (order, failure, shutdown) and protocol hygiene (CONNECT
//! timeout, v5 CONNACK properties, takeover, topic aliases, QoS 2, retain,
//! UNSUBSCRIBE, oversized packets).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinHandle;

use super::{resolve_topic, SessionEnv};
use crate::config::{MqttAuth, TopicMapping};
use crate::mqtt::auth::DeviceAuth;
use crate::mqtt::bridge::TopicRouter;
use crate::mqtt::ingester::tests::{ingester_with_disk, MockStorage, TOPIC};
use crate::mqtt::ingester::{MqttIngester, MqttIngesterConfig};

const CONNACK: u8 = 0x20;
const PUBACK: u8 = 0x40;
const UNSUBACK: u8 = 0xB0;
const PINGRESP: u8 = 0xD0;
const DISCONNECT: u8 = 0xE0;

struct Server {
    addr: SocketAddr,
    ingester: Arc<MqttIngester>,
    env: Arc<SessionEnv>,
    shutdown: watch::Sender<bool>,
    sessions: mpsc::UnboundedReceiver<JoinHandle<()>>,
    _flush: Option<JoinHandle<()>>,
}

/// A gateway on a local socket: every accepted connection runs a session.
/// With `batch_timeout`, the ingester flusher runs; without, only explicit
/// flushes write.
async fn serve(
    storage: Arc<MockStorage>,
    batch_timeout: Option<Duration>,
    max_payload_size: usize,
) -> Server {
    serve_with_disk(storage, batch_timeout, max_payload_size, None).await
}

async fn serve_with_disk(
    storage: Arc<MockStorage>,
    batch_timeout: Option<Duration>,
    max_payload_size: usize,
    disk: Option<Arc<crate::disk::DiskGuard>>,
) -> Server {
    serve_full(
        storage,
        batch_timeout,
        max_payload_size,
        disk,
        MqttAuth::default(),
        None,
    )
    .await
}

/// A gateway with device auth and, with `tls`, TLS on the socket (the
/// listener's handshake path, `server::serve_tls`).
async fn serve_full(
    storage: Arc<MockStorage>,
    batch_timeout: Option<Duration>,
    max_payload_size: usize,
    disk: Option<Arc<crate::disk::DiskGuard>>,
    auth: MqttAuth,
    tls: Option<tokio_rustls::TlsAcceptor>,
) -> Server {
    let config = MqttIngesterConfig {
        batch_size: 100,
        batch_timeout: batch_timeout.unwrap_or(Duration::from_secs(3600)),
    };
    let ingester = ingester_with_disk(config, storage, disk).await;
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
    let env = Arc::new(SessionEnv {
        router,
        ingester: ingester.clone(),
        max_payload_size,
        registry: Default::default(),
        auth: DeviceAuth::new(&auth),
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (session_tx, sessions) = mpsc::unbounded_channel();
    let env_accept = env.clone();
    tokio::spawn(async move {
        loop {
            let (socket, peer) = listener.accept().await.unwrap();
            let (env, shutdown) = (env_accept.clone(), shutdown_rx.clone());
            let session = match tls.clone() {
                None => tokio::spawn(super::run_session(socket, peer, None, env, shutdown)),
                Some(acceptor) => tokio::spawn(crate::mqtt::server::serve_tls(
                    acceptor, socket, peer, env, shutdown,
                )),
            };
            let _ = session_tx.send(session);
        }
    });

    Server {
        addr,
        ingester,
        env,
        shutdown,
        sessions,
        _flush: flush,
    }
}

async fn serve_default(storage: Arc<MockStorage>, batch_timeout: Option<Duration>) -> Server {
    serve(storage, batch_timeout, 1 << 20).await
}

// ---- raw packets ----------------------------------------------------------

fn with_len(first: u8, body: Vec<u8>) -> Vec<u8> {
    let mut out = vec![first];
    let mut n = body.len();
    loop {
        let byte = (n % 128) as u8;
        n /= 128;
        out.push(if n > 0 { byte | 0x80 } else { byte });
        if n == 0 {
            break;
        }
    }
    out.extend(body);
    out
}

fn str_field(s: &str) -> Vec<u8> {
    let mut out = (s.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect(client_id: &str, v5: bool) -> Vec<u8> {
    let mut body = str_field("MQTT");
    body.extend([if v5 { 5 } else { 4 }, 0x02, 0, 60]); // clean, keep-alive 60s
    if v5 {
        body.push(0); // no CONNECT properties
    }
    body.extend(str_field(client_id));
    with_len(0x10, body)
}

/// PUBLISH with QoS `qos`, optional retain and (v5) topic alias.
fn publish(
    v5: bool,
    topic: &str,
    qos: u8,
    packet_id: u16,
    retain: bool,
    alias: Option<u16>,
    payload: &[u8],
) -> Vec<u8> {
    let mut body = str_field(topic);
    if qos > 0 {
        body.extend(packet_id.to_be_bytes());
    }
    if v5 {
        match alias {
            Some(a) => body.extend([3, 0x23, (a >> 8) as u8, a as u8]),
            None => body.push(0),
        }
    }
    body.extend_from_slice(payload);
    with_len(0x30 | (qos << 1) | u8::from(retain), body)
}

fn publish_qos1(packet_id: u16, payload: &[u8]) -> Vec<u8> {
    publish(false, "device/d1/raw", 1, packet_id, false, None, payload)
}

/// Next packet as (first byte, body); `None` on EOF or after 500 ms.
async fn read_packet<S: tokio::io::AsyncRead + Unpin>(client: &mut S) -> Option<(u8, Vec<u8>)> {
    tokio::time::timeout(Duration::from_millis(500), async {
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

/// `true` once the server closed the connection (EOF within 1 s).
async fn closed<S: tokio::io::AsyncRead + Unpin>(client: &mut S) -> bool {
    let mut buf = [0u8; 64];
    matches!(
        tokio::time::timeout(Duration::from_secs(1), client.read(&mut buf)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

/// Connect and return the CONNACK body.
async fn client(server: &Server, client_id: &str, v5: bool) -> (TcpStream, Vec<u8>) {
    let mut c = TcpStream::connect(server.addr).await.unwrap();
    c.write_all(&connect(client_id, v5)).await.unwrap();
    let (kind, body) = read_packet(&mut c).await.expect("CONNACK");
    assert_eq!(kind, CONNACK);
    assert_eq!(&body[..2], &[0, 0], "CONNACK accepted");
    (c, body)
}

fn puback(packet_id: u16) -> (u8, Vec<u8>) {
    (PUBACK, packet_id.to_be_bytes().to_vec())
}

/// The v5 DISCONNECT reason code, if the next packet is a DISCONNECT.
async fn disconnect_reason<S: tokio::io::AsyncRead + Unpin>(c: &mut S) -> Option<u8> {
    match read_packet(c).await {
        Some((DISCONNECT, body)) => body.first().copied(),
        other => panic!("expected DISCONNECT, got {other:?}"),
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

// ---- durable PUBACK ---------------------------------------------------------

#[tokio::test]
async fn puback_waits_for_the_wal_write_and_keeps_publish_order() {
    let gate = Arc::new(Semaphore::new(0));
    let storage = Arc::new(MockStorage {
        gate: Some(gate.clone()),
        ..Default::default()
    });
    let server = serve_default(storage.clone(), Some(Duration::from_millis(10))).await;
    let (mut c, _) = client(&server, "c1", false).await;

    for pid in 1..=3u16 {
        c.write_all(&publish_qos1(pid, b"x")).await.unwrap();
    }
    assert_eq!(
        read_packet(&mut c).await,
        None,
        "PUBACK before the WAL write"
    );

    gate.add_permits(100);
    for pid in 1..=3u16 {
        assert_eq!(read_packet(&mut c).await, Some(puback(pid)));
    }
    assert_eq!(storage.appended_count(), 3);
}

#[tokio::test]
async fn failed_wal_write_withholds_puback() {
    let storage = Arc::new(MockStorage::default());
    storage.fail.store(true, Ordering::SeqCst);
    let server = serve_default(storage, Some(Duration::from_millis(10))).await;
    let (mut c, _) = client(&server, "c1", false).await;

    c.write_all(&publish_qos1(7, b"x")).await.unwrap();
    c.write_all(&[0xC0, 0x00]).await.unwrap(); // PINGREQ
                                               // The writer skips the failed PUBACK, so the ping answer comes first.
    assert_eq!(read_packet(&mut c).await, Some((PINGRESP, vec![])));
    assert_eq!(read_packet(&mut c).await, None);
}

#[tokio::test]
async fn shutdown_flush_still_sends_the_pending_puback() {
    let storage = Arc::new(MockStorage::default());
    let mut server = serve_default(storage.clone(), None).await;
    let (mut c, _) = client(&server, "c1", false).await;
    let session = server.sessions.recv().await.unwrap();

    c.write_all(&publish_qos1(5, b"x")).await.unwrap();
    assert_eq!(read_packet(&mut c).await, None, "nothing flushed yet");

    // What EdgeService::shutdown does: stop sessions, then flush.
    server.shutdown.send(true).unwrap();
    server.ingester.flush_all().await;

    assert_eq!(read_packet(&mut c).await, Some(puback(5)));
    assert!(closed(&mut c).await, "connection closed");
    tokio::time::timeout(Duration::from_secs(2), session)
        .await
        .expect("session did not end")
        .unwrap();
    assert_eq!(storage.appended_count(), 1);
}

// ---- protocol hygiene -------------------------------------------------------

#[tokio::test]
async fn idle_socket_without_connect_is_closed() {
    let server = serve_default(Arc::new(MockStorage::default()), None).await;
    let mut c = TcpStream::connect(server.addr).await.unwrap();
    assert!(
        closed(&mut c).await,
        "no CONNECT: closed after the CONNECT timeout"
    );
}

#[tokio::test]
async fn v5_connack_advertises_gateway_capabilities() {
    let server = serve(Arc::new(MockStorage::default()), None, 4096).await;
    let (_c, connack) = client(&server, "c5", true).await;
    let props = &connack[3..];
    assert!(contains(props, &[0x24, 1]), "maximum QoS 1: {props:?}");
    assert!(contains(props, &[0x25, 0]), "retain not available");
    assert!(
        contains(props, &[0x27, 0, 0, 0x10, 0]),
        "maximum packet size 4096"
    );
    assert!(contains(props, &[0x22, 0, 64]), "topic alias maximum 64");
    assert!(
        !contains(props, &[0x12]),
        "no assigned id for a named client"
    );

    let (_c, connack) = client(&server, "", true).await;
    assert!(
        contains(&connack[3..], b"danube-edge-"),
        "empty v5 client id gets one assigned"
    );
}

#[tokio::test]
async fn reconnect_with_the_same_client_id_takes_over() {
    let storage = Arc::new(MockStorage::default());
    let server = serve_default(storage.clone(), Some(Duration::from_millis(10))).await;
    let (mut old, _) = client(&server, "sensor-1", true).await;
    let (mut new, _) = client(&server, "sensor-1", true).await;

    assert_eq!(
        disconnect_reason(&mut old).await,
        Some(0x8E),
        "session taken over"
    );
    assert!(closed(&mut old).await);

    new.write_all(&publish(true, "device/d1/raw", 1, 1, false, None, b"x"))
        .await
        .unwrap();
    assert_eq!(read_packet(&mut new).await, Some(puback(1)));
    assert_eq!(
        server.env.registry.len(),
        1,
        "the old session must not remove the new one"
    );
}

#[tokio::test]
async fn topic_alias_sets_and_reuses_the_topic() {
    let storage = Arc::new(MockStorage::default());
    let server = serve_default(storage.clone(), Some(Duration::from_millis(10))).await;
    let (mut c, _) = client(&server, "c5", true).await;

    c.write_all(&publish(true, "device/d7/raw", 1, 1, false, Some(3), b"a"))
        .await
        .unwrap();
    c.write_all(&publish(true, "", 1, 2, false, Some(3), b"b"))
        .await
        .unwrap();
    assert_eq!(read_packet(&mut c).await, Some(puback(1)));
    assert_eq!(read_packet(&mut c).await, Some(puback(2)));
    let topics: Vec<String> = storage
        .appended
        .lock()
        .unwrap()
        .iter()
        .map(|m| m.attributes["mqtt.topic"].clone())
        .collect();
    assert_eq!(topics, ["device/d7/raw", "device/d7/raw"]);

    c.write_all(&publish(true, "device/d7/raw", 1, 3, false, Some(65), b"c"))
        .await
        .unwrap();
    assert_eq!(
        disconnect_reason(&mut c).await,
        Some(0x94),
        "alias above the maximum"
    );
}

#[tokio::test]
async fn qos2_is_refused_not_left_hanging() {
    let storage = Arc::new(MockStorage::default());
    let server = serve_default(storage.clone(), Some(Duration::from_millis(10))).await;

    let (mut v5, _) = client(&server, "q5", true).await;
    v5.write_all(&publish(true, "device/d1/raw", 2, 1, false, None, b"x"))
        .await
        .unwrap();
    assert_eq!(
        disconnect_reason(&mut v5).await,
        Some(0x9B),
        "QoS not supported"
    );

    let (mut v3, _) = client(&server, "q3", false).await;
    v3.write_all(&publish(false, "device/d1/raw", 2, 1, false, None, b"x"))
        .await
        .unwrap();
    assert!(
        closed(&mut v3).await,
        "v3.1.1 has no reason code: the connection closes"
    );
    assert_eq!(storage.appended_count(), 0);
}

#[tokio::test]
async fn retain_is_refused_on_v5_and_ignored_on_v311() {
    let storage = Arc::new(MockStorage::default());
    let server = serve_default(storage.clone(), Some(Duration::from_millis(10))).await;

    let (mut v5, _) = client(&server, "r5", true).await;
    v5.write_all(&publish(true, "device/d1/raw", 1, 1, true, None, b"x"))
        .await
        .unwrap();
    assert_eq!(
        disconnect_reason(&mut v5).await,
        Some(0x9A),
        "retain not supported"
    );

    let (mut v3, _) = client(&server, "r3", false).await;
    v3.write_all(&publish(false, "device/d1/raw", 1, 1, true, None, b"x"))
        .await
        .unwrap();
    assert_eq!(
        read_packet(&mut v3).await,
        Some(puback(1)),
        "ingested, flag ignored"
    );
    assert_eq!(storage.appended_count(), 1);
}

#[tokio::test]
async fn unsubscribe_gets_unsuback() {
    let server = serve_default(Arc::new(MockStorage::default()), None).await;
    let (mut c, _) = client(&server, "u5", true).await;
    let mut body = 9u16.to_be_bytes().to_vec();
    body.push(0); // no properties
    body.extend(str_field("device/#"));
    c.write_all(&with_len(0xA2, body)).await.unwrap();
    let (kind, body) = read_packet(&mut c).await.expect("UNSUBACK");
    assert_eq!(kind, UNSUBACK);
    assert_eq!(&body[..2], &9u16.to_be_bytes());
}

#[tokio::test]
async fn oversized_packet_gets_disconnect_0x95_on_v5() {
    let server = serve(Arc::new(MockStorage::default()), None, 64).await;
    let (mut c, _) = client(&server, "big", true).await;
    c.write_all(&publish(
        true,
        "device/d1/raw",
        1,
        1,
        false,
        None,
        &[0u8; 100],
    ))
    .await
    .unwrap();
    assert_eq!(
        disconnect_reason(&mut c).await,
        Some(0x95),
        "packet too large"
    );
}

#[test]
fn resolve_topic_rules() {
    use mqtt_frame::packet::Publish;
    use mqtt_frame::Property;
    let p = |topic: &str, alias: Option<u16>| Publish {
        dup: false,
        qos: 1,
        retain: false,
        topic: topic.into(),
        packet_id: Some(1),
        properties: alias.map(Property::TopicAlias).into_iter().collect(),
        payload: bytes::Bytes::new(),
    };
    let mut aliases = HashMap::new();
    assert_eq!(
        resolve_topic(&mut aliases, &p("a/b", None)),
        Ok("a/b".into())
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("", None)),
        Err(0x82),
        "empty topic, no alias"
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("", Some(5))),
        Err(0x82),
        "unknown alias"
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("x/y", Some(5))),
        Ok("x/y".into())
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("", Some(5))),
        Ok("x/y".into())
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("z", Some(0))),
        Err(0x94),
        "alias 0"
    );
    assert_eq!(
        resolve_topic(&mut aliases, &p("z", Some(65))),
        Err(0x94),
        "above maximum"
    );
}

// ---- metric labels ------------------------------------------------------------

/// Records every metric key (name and labels) registered in this process.
static METRIC_KEYS: std::sync::Mutex<Vec<metrics::Key>> = std::sync::Mutex::new(Vec::new());

struct CaptureRecorder;

impl metrics::Recorder for CaptureRecorder {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        METRIC_KEYS.lock().unwrap().push(key.clone());
        metrics::Counter::noop()
    }
    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        METRIC_KEYS.lock().unwrap().push(key.clone());
        metrics::Gauge::noop()
    }
    fn register_histogram(
        &self,
        key: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        METRIC_KEYS.lock().unwrap().push(key.clone());
        metrics::Histogram::noop()
    }
}

#[tokio::test]
async fn metric_labels_use_danube_topics_not_device_topics() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        metrics::set_global_recorder(CaptureRecorder).expect("no other recorder in edge tests");
    });

    let storage = Arc::new(MockStorage::default());
    storage.fail.store(true, Ordering::SeqCst); // also exercise the drop path
    let server = serve_default(storage, Some(Duration::from_millis(10))).await;
    let (mut c, _) = client(&server, "many-devices", false).await;
    for i in 0..50u16 {
        let topic = format!("device/sensor-{i}/raw");
        c.write_all(&publish(false, &topic, 1, i + 1, false, None, b"x"))
            .await
            .unwrap();
    }
    c.write_all(&publish(false, "elsewhere/x", 1, 99, false, None, b"x"))
        .await
        .unwrap();
    c.write_all(&[0xC0, 0x00]).await.unwrap(); // PINGREQ: all PUBLISHes handled before it
    while let Some((kind, _)) = read_packet(&mut c).await {
        if kind == PINGRESP {
            break;
        }
    }
    tokio::time::sleep(Duration::from_millis(100)).await; // failed WAL writes recorded

    let keys = METRIC_KEYS.lock().unwrap();
    let topics: std::collections::BTreeSet<String> = keys
        .iter()
        .filter(|k| k.name().starts_with("mqtt_messages_"))
        .flat_map(|k| {
            k.labels()
                .filter(|l| l.key() == "topic")
                .map(|l| l.value().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    let allowed = [TOPIC, super::metrics::UNMAPPED, super::metrics::SESSION];
    assert!(
        topics.contains(TOPIC) && topics.contains(super::metrics::UNMAPPED),
        "{topics:?}"
    );
    assert!(
        topics.iter().all(|t| allowed.contains(&t.as_str())),
        "a device topic leaked into a metric label: {topics:?}"
    );
}

#[tokio::test]
async fn full_disk_withholds_puback_and_drops_qos0() {
    use crate::disk::{DiskGuard, DiskReserve};
    let storage = Arc::new(MockStorage::default());
    let guard = DiskGuard::new("/unused", DiskReserve::Bytes(1 << 30));
    let server = serve_with_disk(
        storage.clone(),
        Some(Duration::from_millis(10)),
        1 << 20,
        Some(guard.clone()),
    )
    .await;
    let (mut c, _) = client(&server, "full", false).await;

    guard.update(0, 100 << 30); // disk full
    c.write_all(&publish_qos1(1, b"x")).await.unwrap();
    c.write_all(&publish(false, "device/d1/raw", 0, 0, false, None, b"q0"))
        .await
        .unwrap();
    c.write_all(&[0xC0, 0x00]).await.unwrap(); // PINGREQ
    assert_eq!(
        read_packet(&mut c).await,
        Some((PINGRESP, vec![])),
        "no PUBACK first"
    );
    assert_eq!(read_packet(&mut c).await, None, "and none later");
    assert_eq!(
        storage.appended_count(),
        0,
        "nothing written into the reserve"
    );

    // Space freed: the device's retry is accepted. The session stayed open.
    guard.update(10 << 30, 100 << 30);
    c.write_all(&publish_qos1(1, b"x")).await.unwrap();
    assert_eq!(read_packet(&mut c).await, Some(puback(1)));
    assert_eq!(storage.appended_count(), 1);
}

#[tokio::test]
async fn shutdown_closes_a_socket_that_never_sent_connect() {
    let mut server = serve(Arc::new(MockStorage::default()), None, 1 << 20).await;
    let mut idle = TcpStream::connect(server.addr).await.unwrap();
    let session = server.sessions.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let start = std::time::Instant::now();
    server.shutdown.send(true).unwrap();
    session.await.unwrap();
    // CONNECT_TIMEOUT is 300 ms in test builds (10 s in release, as long as
    // the whole SIGTERM drain limit).
    assert!(
        start.elapsed() < Duration::from_millis(150),
        "session ended only after {:?}",
        start.elapsed()
    );
    assert!(closed(&mut idle).await);
}

// ---- device auth and TLS ----------------------------------------------------

mod device_auth {
    use super::*;
    use crate::config::{MqttAuthMode, MqttTls};
    use danube_core::jwt::{create_token, Claims};
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};

    const SECRET: &str = "device-secret";
    const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/mqtt/testdata");

    fn token(sub: &str, secret: &str) -> String {
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        let claims = Claims {
            iss: "danube-auth".into(),
            exp,
            sub: sub.into(),
            principal_type: "service_account".into(),
            principal_name: sub.into(),
        };
        create_token(&claims, secret).unwrap()
    }

    fn connect_with_password(client_id: &str, v5: bool, password: &str) -> Vec<u8> {
        let mut body = str_field("MQTT");
        // clean session + username + password, keep-alive 60s
        body.extend([if v5 { 5 } else { 4 }, 0x02 | 0x80 | 0x40, 0, 60]);
        if v5 {
            body.push(0);
        }
        body.extend(str_field(client_id));
        body.extend(str_field("device"));
        body.extend(str_field(password));
        with_len(0x10, body)
    }

    /// CONNACK code of a CONNECT with `password` (`None`: no credentials).
    async fn connack_code<S>(c: &mut S, client_id: &str, v5: bool, password: Option<&str>) -> u8
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let packet = match password {
            Some(p) => connect_with_password(client_id, v5, p),
            None => connect(client_id, v5),
        };
        c.write_all(&packet).await.unwrap();
        let (kind, body) = read_packet(c).await.expect("CONNACK");
        assert_eq!(kind, CONNACK);
        body[1]
    }

    fn jwt_auth(allowed: Option<&str>) -> MqttAuth {
        MqttAuth {
            mode: MqttAuthMode::Jwt,
            jwt_secret: Some(SECRET.into()),
            allowed_topics: allowed.map(str::to_string),
        }
    }

    async fn serve_auth(storage: Arc<MockStorage>, auth: MqttAuth) -> Server {
        serve_full(
            storage,
            Some(Duration::from_millis(5)),
            1 << 20,
            None,
            auth,
            None,
        )
        .await
    }

    #[tokio::test]
    async fn jwt_refuses_bad_credentials_with_the_version_s_code() {
        let server = serve_auth(Arc::new(MockStorage::default()), jwt_auth(None)).await;
        for (v5, code) in [(false, 0x04), (true, 0x86)] {
            let mut c = TcpStream::connect(server.addr).await.unwrap();
            assert_eq!(connack_code(&mut c, "d1", v5, None).await, code, "no token");
            assert!(closed(&mut c).await);
            let mut c = TcpStream::connect(server.addr).await.unwrap();
            let wrong = token("d1", "the-cluster-secret");
            assert_eq!(
                connack_code(&mut c, "d1", v5, Some(&wrong)).await,
                code,
                "wrong secret"
            );
            assert!(closed(&mut c).await);
        }
    }

    #[tokio::test]
    async fn jwt_device_is_accepted_and_its_identity_is_stamped() {
        let storage = Arc::new(MockStorage::default());
        let server = serve_auth(storage.clone(), jwt_auth(None)).await;
        let mut c = TcpStream::connect(server.addr).await.unwrap();
        let t = token("press-3", SECRET);
        assert_eq!(connack_code(&mut c, "d1", false, Some(&t)).await, 0);
        c.write_all(&publish_qos1(1, b"x")).await.unwrap();
        assert_eq!(read_packet(&mut c).await, Some(puback(1)));
        let msgs = storage.appended.lock().unwrap();
        assert_eq!(
            msgs[0].attributes.get("mqtt.identity").map(String::as_str),
            Some("press-3")
        );
    }

    #[tokio::test]
    async fn publish_outside_the_allowed_topics_v5_puback_0x87() {
        let storage = Arc::new(MockStorage::default());
        let server = serve_auth(storage.clone(), jwt_auth(Some("device/{id}/#"))).await;
        let mut c = TcpStream::connect(server.addr).await.unwrap();
        let t = token("d1", SECRET);
        assert_eq!(connack_code(&mut c, "c1", true, Some(&t)).await, 0);

        c.write_all(&publish(true, "device/d2/raw", 1, 1, false, None, b"no"))
            .await
            .unwrap();
        // v5 PUBACK: packet id, reason code, empty properties.
        assert_eq!(
            read_packet(&mut c).await,
            Some((PUBACK, vec![0, 1, 0x87, 0]))
        );
        c.write_all(&publish(true, "device/d1/raw", 1, 2, false, None, b"yes"))
            .await
            .unwrap();
        let (kind, body) = read_packet(&mut c).await.unwrap();
        assert_eq!((kind, &body[..2]), (PUBACK, &[0u8, 2][..]));
        assert_eq!(
            storage.appended_count(),
            1,
            "only the allowed message is stored"
        );
    }

    #[tokio::test]
    async fn publish_outside_the_allowed_topics_v3_closes_the_connection() {
        let storage = Arc::new(MockStorage::default());
        let server = serve_auth(storage.clone(), jwt_auth(Some("device/{id}/#"))).await;
        let mut c = TcpStream::connect(server.addr).await.unwrap();
        let t = token("d1", SECRET);
        assert_eq!(connack_code(&mut c, "c1", false, Some(&t)).await, 0);
        c.write_all(&publish(false, "device/d2/raw", 1, 1, false, None, b"no"))
            .await
            .unwrap();
        assert!(
            closed(&mut c).await,
            "no PUBACK: the device must not see success"
        );
        assert_eq!(storage.appended_count(), 0);
    }

    #[tokio::test]
    async fn another_device_cannot_take_over_a_session_by_client_id() {
        let server = serve_auth(Arc::new(MockStorage::default()), jwt_auth(None)).await;
        let (a, b) = (token("dev-a", SECRET), token("dev-b", SECRET));
        let mut first = TcpStream::connect(server.addr).await.unwrap();
        assert_eq!(connack_code(&mut first, "same-id", true, Some(&a)).await, 0);
        let mut other = TcpStream::connect(server.addr).await.unwrap();
        assert_eq!(connack_code(&mut other, "same-id", true, Some(&b)).await, 0);
        // dev-a's session is still open: PINGREQ gets PINGRESP.
        first.write_all(&[0xC0, 0]).await.unwrap();
        assert_eq!(read_packet(&mut first).await, Some((PINGRESP, vec![])));

        // The same device reconnecting does take over.
        let mut again = TcpStream::connect(server.addr).await.unwrap();
        assert_eq!(connack_code(&mut again, "same-id", true, Some(&a)).await, 0);
        assert_eq!(disconnect_reason(&mut first).await, Some(0x8E));
    }

    #[tokio::test]
    async fn the_session_ends_when_the_token_expires() {
        let server = serve_auth(Arc::new(MockStorage::default()), jwt_auth(None)).await;
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 2;
        let claims = Claims {
            iss: "danube-auth".into(),
            exp,
            sub: "short-lived".into(),
            principal_type: "service_account".into(),
            principal_name: "short-lived".into(),
        };
        let t = create_token(&claims, SECRET).unwrap();

        let mut v5 = TcpStream::connect(server.addr).await.unwrap();
        assert_eq!(connack_code(&mut v5, "c5", true, Some(&t)).await, 0);
        let mut v3 = TcpStream::connect(server.addr).await.unwrap();
        assert_eq!(connack_code(&mut v3, "c3", false, Some(&t)).await, 0);

        // Keep-alive traffic does not extend the session past the token.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        let reason = loop {
            v5.write_all(&[0xC0, 0]).await.unwrap(); // PINGREQ
            match read_packet(&mut v5).await {
                Some((PINGRESP, _)) => {}
                Some((DISCONNECT, body)) => break body.first().copied(),
                other => panic!("unexpected {other:?}"),
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "session outlived its token"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!(reason, Some(0x87), "v5 DISCONNECT Not authorized");
        assert!(closed(&mut v3).await, "v3.1.1 session closed too");
    }

    // ---- TLS ----

    fn mqtt_tls(client_ca: bool) -> tokio_rustls::TlsAcceptor {
        crate::mqtt::tls::build_acceptor(&MqttTls {
            cert: format!("{DIR}/server.pem"),
            key: format!("{DIR}/server-key.pem"),
            client_ca: client_ca.then(|| format!("{DIR}/ca.pem")),
        })
        .unwrap()
    }

    /// TLS client trusting the test CA, with an optional device certificate.
    async fn tls_client(
        server: &Server,
        device: Option<&str>,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(format!("{DIR}/ca.pem")).unwrap())
            .unwrap();
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots);
        let config = match device {
            Some(name) => builder
                .with_client_auth_cert(
                    vec![CertificateDer::from_pem_file(format!("{DIR}/{name}.pem")).unwrap()],
                    PrivateKeyDer::from_pem_file(format!("{DIR}/{name}-key.pem")).unwrap(),
                )
                .unwrap(),
            None => builder.with_no_client_auth(),
        };
        let tcp = TcpStream::connect(server.addr).await?;
        let mut tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await?;
        // With TLS 1.3 a refused client certificate shows up on first use.
        tls.flush().await?;
        Ok(tls)
    }

    async fn serve_tls_auth(storage: Arc<MockStorage>, auth: MqttAuth, client_ca: bool) -> Server {
        serve_full(
            storage,
            Some(Duration::from_millis(5)),
            1 << 20,
            None,
            auth,
            Some(mqtt_tls(client_ca)),
        )
        .await
    }

    #[tokio::test]
    async fn mqtt_over_tls_delivers() {
        let storage = Arc::new(MockStorage::default());
        let server = serve_tls_auth(storage.clone(), MqttAuth::default(), false).await;
        let mut c = tls_client(&server, None).await.unwrap();
        assert_eq!(connack_code(&mut c, "d1", false, None).await, 0);
        c.write_all(&publish_qos1(1, b"over tls")).await.unwrap();
        assert_eq!(read_packet(&mut c).await, Some(puback(1)));
        assert_eq!(storage.appended_count(), 1);
    }

    #[tokio::test]
    async fn plain_mqtt_on_the_tls_port_is_closed() {
        let server =
            serve_tls_auth(Arc::new(MockStorage::default()), MqttAuth::default(), false).await;
        let mut c = TcpStream::connect(server.addr).await.unwrap();
        c.write_all(&connect("d1", false)).await.unwrap();
        // The server answers with a TLS alert (not a CONNACK), then closes.
        let mut seen = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(1), c.read_to_end(&mut seen)).await;
        assert!(matches!(read, Ok(Ok(_)) | Ok(Err(_))), "connection closed");
        assert_ne!(seen.first(), Some(&CONNACK), "no MQTT session");
        assert_eq!(seen.first(), Some(&0x15), "TLS alert record");
    }

    #[tokio::test]
    async fn mtls_takes_the_certificate_identity_and_refuses_others() {
        let storage = Arc::new(MockStorage::default());
        let auth = MqttAuth {
            mode: MqttAuthMode::Mtls,
            jwt_secret: None,
            allowed_topics: Some("device/{id}/#".into()),
        };
        let server = serve_tls_auth(storage.clone(), auth, true).await;

        // A device certificate from the CA: CN press-3.
        let mut c = tls_client(&server, Some("device-cn")).await.unwrap();
        assert_eq!(connack_code(&mut c, "c1", true, None).await, 0);
        c.write_all(&publish(true, "device/press-3/t", 1, 1, false, None, b"ok"))
            .await
            .unwrap();
        let (kind, body) = read_packet(&mut c).await.unwrap();
        assert_eq!((kind, &body[..2]), (PUBACK, &[0u8, 1][..]));
        c.write_all(&publish(true, "device/press-4/t", 1, 2, false, None, b"no"))
            .await
            .unwrap();
        assert_eq!(
            read_packet(&mut c).await,
            Some((PUBACK, vec![0, 2, 0x87, 0]))
        );
        assert_eq!(
            storage.appended.lock().unwrap()[0]
                .attributes
                .get("mqtt.identity")
                .map(String::as_str),
            Some("press-3")
        );

        // No certificate, or one from another CA: no MQTT session.
        for device in [None, Some("intruder")] {
            let refused = match tls_client(&server, device).await {
                Err(_) => true,
                Ok(mut c) => {
                    let _ = c.write_all(&connect("c2", false)).await;
                    closed(&mut c).await
                }
            };
            assert!(refused, "device {device:?} must be refused");
        }

        // A certificate from the CA without CN or SAN: CONNACK not authorized.
        let mut c = tls_client(&server, Some("device-anon")).await.unwrap();
        assert_eq!(connack_code(&mut c, "c3", true, None).await, 0x87);
        assert_eq!(storage.appended_count(), 1);
    }
}
