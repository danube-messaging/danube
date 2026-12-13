//! Per-connection MQTT session state machine.
//!
//! Handles the lifecycle of a single MQTT device connection:
//! - CONNECT → CONNACK handshake
//! - PINGREQ → PINGRESP keep-alive
//! - PUBLISH → topic mapping + ingestion
//! - SUBSCRIBE → rejected (telemetry-only ingestion)
//! - DISCONNECT → graceful teardown
//!
//! Production features:
//! - **Keep-alive timeout**: session closes if no packet arrives within
//!   1.5× the client's `keep_alive` value (per MQTT spec §3.1.2.10).
//! - **Max payload size**: oversized packets rejected at codec level.
//! - **Metrics**: connection/message counters instrumented via `metrics.rs`.
//! - **Durable QoS 1**: `PUBACK` is sent only after the message's batch is in
//!   the WAL (its [`CommitTicket`] resolved `Ok`). The connection is split: the
//!   reader keeps reading while a writer task sends outgoing packets in arrival
//!   order (MQTT §4.6 requires `PUBACK`s in `PUBLISH` order), waiting on each
//!   ticket. The queue between them is bounded, which caps unacknowledged
//!   messages per connection and pushes back on the device when full.
//! - **Shutdown**: on the server shutdown signal the reader stops; the final
//!   ingester flush resolves pending tickets so their `PUBACK`s still go out.
//! - **Protocol hygiene**: `CONNECT` must arrive within `CONNECT_TIMEOUT`
//!   (idle sockets cannot hold connection slots); a reconnect with the same
//!   client id takes over the old session (MQTT 3.1.4-2); v5 `CONNACK`
//!   advertises what the gateway supports (QoS 1, no retain, packet size,
//!   topic aliases); QoS 2 and (on v5) retain are refused; `UNSUBSCRIBE` gets
//!   `UNSUBACK`. On v5 every server-side close sends `DISCONNECT` with its
//!   reason code.

use std::sync::Arc;
use std::time::Duration;

use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use mqtt_frame::packet::{ConnAck, ConnAckProperties, Disconnect, PubAck, Publish, UnsubAck};
use mqtt_frame::{MqttCodec, MqttError, MqttPacket, ProtocolLevel};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio_util::codec::Framed;
use tracing::{debug, info, warn};

use crate::mqtt::auth::DeviceAuth;
use crate::mqtt::bridge::{self, TopicRouter};
use crate::mqtt::ingester::{CommitTicket, IngestError, MqttIngester};
use crate::mqtt::metrics;

/// Default keep-alive timeout when the client sends `keep_alive: 0`.
/// Per MQTT spec, 0 means "no keep-alive" but we still enforce a server-side
/// timeout to prevent zombie sessions.
const DEFAULT_KEEP_ALIVE_SECS: u64 = 300; // 5 minutes

/// Outgoing packets queued between the reader and the writer task. Bounds
/// the unacknowledged QoS 1 messages of one connection: when full, the reader
/// stops reading until the WAL catches up.
const MAX_PENDING_OUTGOING: usize = 256;

/// How long a closing session waits for its pending `PUBACK`s to be sent.
const WRITER_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Time a new connection has to finish its TLS handshake and send `CONNECT`
/// (short in tests).
pub(crate) const CONNECT_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(10)
};

/// Topic aliases a v5 client may use per connection (advertised in CONNACK).
pub(crate) const TOPIC_ALIAS_MAXIMUM: u16 = 64;

/// MQTT v5 reason codes the gateway sends.
mod reason {
    pub const MALFORMED_PACKET: u8 = 0x81;
    /// PUBACK: publish outside the device's allowed topics.
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const RETAIN_NOT_SUPPORTED: u8 = 0x9A;
    pub const QOS_NOT_SUPPORTED: u8 = 0x9B;
    /// UNSUBACK: the gateway never has subscriptions.
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
}

/// What every session of one listener shares.
pub struct SessionEnv {
    pub router: Arc<TopicRouter>,
    pub ingester: Arc<MqttIngester>,
    pub max_payload_size: usize,
    pub registry: SessionRegistry,
    pub auth: DeviceAuth,
}

/// Live sessions by client id, so a reconnecting client replaces its stale
/// session (MQTT 3.1.4-2) instead of running next to it.
#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: std::sync::Mutex<std::collections::HashMap<String, (u64, watch::Sender<bool>)>>,
    next_id: std::sync::atomic::AtomicU64,
}

impl SessionRegistry {
    /// Register a session for `client_id`, telling a previous one to close.
    /// Returns this session's id and its takeover signal.
    fn register(&self, client_id: &str) -> (u64, watch::Receiver<bool>) {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tx, rx) = watch::channel(false);
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, old)) = sessions.insert(client_id.to_string(), (id, tx)) {
            let _ = old.send(true);
        }
        (id, rx)
    }

    /// Forget the session, unless a newer one already took its place.
    fn unregister(&self, client_id: &str, id: u64) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if sessions.get(client_id).is_some_and(|(cur, _)| *cur == id) {
            sessions.remove(client_id);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }
}

/// The MQTT topic of a PUBLISH, applying v5 topic aliases: a non-empty topic
/// with an alias sets it, an empty topic uses it. `Err` is the v5 reason code
/// to disconnect with.
pub(crate) fn resolve_topic(
    aliases: &mut std::collections::HashMap<u16, String>,
    publish: &Publish,
) -> Result<String, u8> {
    let alias = publish.properties.iter().find_map(|p| match p {
        mqtt_frame::Property::TopicAlias(a) => Some(*a),
        _ => None,
    });
    match alias {
        Some(a) if a == 0 || a > TOPIC_ALIAS_MAXIMUM => Err(reason::TOPIC_ALIAS_INVALID),
        Some(a) if publish.topic.is_empty() => {
            aliases.get(&a).cloned().ok_or(reason::PROTOCOL_ERROR)
        }
        Some(a) => {
            aliases.insert(a, publish.topic.clone());
            Ok(publish.topic.clone())
        }
        None if publish.topic.is_empty() => Err(reason::PROTOCOL_ERROR),
        None => Ok(publish.topic.clone()),
    }
}

/// v5: queue a `DISCONNECT` with `reason_code` (sent after pending PUBACKs).
/// v3.1.1 has no server DISCONNECT: the caller just closes.
async fn send_disconnect(
    out_tx: &mpsc::Sender<Outgoing>,
    protocol: ProtocolLevel,
    reason_code: u8,
) {
    if protocol == ProtocolLevel::V5 {
        let _ = out_tx
            .send(Outgoing::Packet(MqttPacket::Disconnect(Disconnect {
                reason_code: Some(reason_code),
                ..Default::default()
            })))
            .await;
    }
}

/// The device's token expired: v5 DISCONNECT `0x87`, then close. The device
/// reconnects with a new token.
async fn close_expired(
    out_tx: &mpsc::Sender<Outgoing>,
    peer: &std::net::SocketAddr,
    client_id: &str,
    protocol: ProtocolLevel,
) {
    info!(peer = %peer, client_id = %client_id, "device token expired, closing session");
    metrics::message_dropped(metrics::SESSION, "token_expired");
    send_disconnect(out_tx, protocol, reason::NOT_AUTHORIZED).await;
}

/// A packet for the writer task, sent in queue order.
enum Outgoing {
    /// Send as is.
    Packet(MqttPacket),
    /// `PUBACK`, sent once `commit` resolves `Ok` (immediately if `None`).
    /// A failed or dropped ticket withholds it, so the device retries.
    PubAck {
        packet_id: u16,
        reason_code: Option<u8>,
        commit: Option<CommitTicket>,
        danube_topic: String,
    },
}

/// Counter for client ids assigned to v5 clients that sent none.
static ASSIGNED_IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

type MqttSink<S> = SplitSink<Framed<S, MqttCodec>, MqttPacket>;

/// Writer task: sends queued packets in order until the queue closes.
async fn run_writer<S: AsyncRead + AsyncWrite + Unpin>(
    mut sink: MqttSink<S>,
    mut rx: mpsc::Receiver<Outgoing>,
    peer: std::net::SocketAddr,
    client_id: String,
) {
    while let Some(item) = rx.recv().await {
        let packet = match item {
            Outgoing::Packet(packet) => packet,
            Outgoing::PubAck {
                packet_id,
                reason_code,
                commit,
                danube_topic,
            } => {
                if let Some(ticket) = commit {
                    match ticket.await {
                        Ok(Ok(())) => {}
                        Ok(Err(reason)) => {
                            warn!(
                                peer = %peer,
                                client_id = %client_id,
                                packet_id,
                                reason = %reason,
                                "WAL write failed, withholding PUBACK (device retries)"
                            );
                            metrics::message_dropped(&danube_topic, "wal_write_failed");
                            continue;
                        }
                        Err(_) => {
                            debug!(
                                peer = %peer,
                                client_id = %client_id,
                                packet_id,
                                "message not written before shutdown, withholding PUBACK"
                            );
                            continue;
                        }
                    }
                }
                MqttPacket::PubAck(PubAck {
                    packet_id,
                    reason_code,
                })
            }
        };
        if let Err(e) = sink.send(packet).await {
            warn!(peer = %peer, client_id = %client_id, error = %e, "failed to send packet, closing writer");
            break;
        }
    }
    let _ = sink.close().await;
}

/// Resolves when the server signals shutdown; never if the signal can no
/// longer come (sender dropped).
pub(crate) async fn shutdown_signal(shutdown: &mut watch::Receiver<bool>) {
    if shutdown.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Run the session loop for a single MQTT connection.
///
/// This function owns the connection (TCP, or TLS over TCP) for its
/// lifetime. It:
/// 1. Waits for CONNECT (must be the first packet)
/// 2. Authenticates the device and replies with CONNACK
/// 3. Enters the main packet loop (PUBLISH, PINGREQ, etc.)
/// 4. Returns when the client disconnects, times out, or an error occurs
///
/// `cert_identity` is the identity of the device's verified TLS client
/// certificate, if it presented one.
pub async fn run_session<S>(
    socket: S,
    peer: std::net::SocketAddr,
    cert_identity: Option<String>,
    env: Arc<SessionEnv>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let SessionEnv {
        router,
        ingester,
        max_payload_size,
        registry,
        auth,
    } = &*env;
    let max_payload_size = *max_payload_size;
    let mut framed = Framed::new(socket, MqttCodec::with_max_packet_size(max_payload_size));

    // ---- Step 1: CONNECT handshake (bounded wait) ----
    // Also ends on shutdown: the listener waits for every session, and a
    // socket that never sends CONNECT must not hold up SIGTERM.
    let first = tokio::select! {
        first = tokio::time::timeout(CONNECT_TIMEOUT, framed.next()) => match first {
            Ok(first) => first,
            Err(_) => {
                debug!(peer = %peer, timeout_secs = CONNECT_TIMEOUT.as_secs(), "no CONNECT in time, closing");
                metrics::message_dropped(metrics::SESSION, "connect_timeout");
                return;
            }
        },
        _ = shutdown_signal(&mut shutdown) => {
            debug!(peer = %peer, "shutting down before CONNECT, closing");
            return;
        }
    };
    let connect = match first {
        Some(Ok(MqttPacket::Connect(connect))) => {
            debug!(
                peer = %peer,
                client_id = %connect.client_id,
                protocol = ?connect.protocol_level,
                keep_alive = connect.keep_alive,
                "MQTT CONNECT received"
            );
            connect
        }
        Some(Ok(other)) => {
            warn!(peer = %peer, packet = ?other, "expected CONNECT as first packet, closing");
            return;
        }
        Some(Err(e)) => {
            warn!(peer = %peer, error = %e, "error reading first packet, closing");
            return;
        }
        None => {
            debug!(peer = %peer, "connection closed before CONNECT");
            return;
        }
    };

    let (client_id, protocol_level, keep_alive) = (
        connect.client_id.clone(),
        connect.protocol_level,
        connect.keep_alive,
    );

    // ---- Step 2: authenticate, then CONNACK ----
    let device = match auth.authenticate(&connect, cert_identity.as_deref()) {
        Ok(device) => device,
        Err(refusal) => {
            warn!(
                peer = %peer,
                client_id = %client_id,
                auth = auth.mode().as_str(),
                cert_identity = cert_identity.as_deref().unwrap_or("-"),
                reason = refusal.metric_reason(),
                "MQTT CONNECT refused"
            );
            metrics::message_dropped(metrics::SESSION, refusal.metric_reason());
            let code = refusal.connack_code(protocol_level == ProtocolLevel::V5);
            let _ = framed
                .send(MqttPacket::ConnAck(ConnAck::new(false, code)))
                .await;
            return;
        }
    };
    drop(connect); // the password is not kept
                   // Stamped on every message of this session.
    let identity = device.identity.clone().or(cert_identity);

    // v5 clients may send an empty client id: assign one.
    let (client_id, assigned) = if client_id.is_empty() && protocol_level == ProtocolLevel::V5 {
        let id = format!(
            "danube-edge-{}-{}",
            std::process::id(),
            ASSIGNED_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        (id.clone(), Some(id))
    } else {
        (client_id, None)
    };
    let mut connack = ConnAck::new(false, 0); // 0 = Connection Accepted
    if protocol_level == ProtocolLevel::V5 {
        let mut props = ConnAckProperties::new()
            .with_maximum_qos(1)
            .with_retain_available(false)
            .with_maximum_packet_size(u32::try_from(max_payload_size).unwrap_or(u32::MAX))
            .with_topic_alias_maximum(TOPIC_ALIAS_MAXIMUM);
        if let Some(id) = assigned {
            props = props.with_assigned_client_identifier(id);
        }
        connack = connack.with_properties(props);
    }
    if let Err(e) = framed.send(MqttPacket::ConnAck(connack)).await {
        warn!(peer = %peer, error = %e, "failed to send CONNACK");
        return;
    }

    // A reconnect with the same client id replaces the old session. An empty
    // v3.1.1 client id cannot be taken over. With an identity, only the same
    // device can take a session over, not any device using that client id.
    let session_key = match &device.identity {
        Some(id) => format!("{id}\u{0}{client_id}"),
        None => client_id.clone(),
    };
    let registration = (!client_id.is_empty()).then(|| registry.register(&session_key));
    let mut taken_over = registration.as_ref().map(|(_, rx)| rx.clone());

    // Calculate keep-alive timeout: 1.5× client value (per MQTT spec §3.1.2.10).
    // If client sends 0, use a server-side default to prevent zombie sessions.
    let timeout_secs = if keep_alive == 0 {
        DEFAULT_KEEP_ALIVE_SECS
    } else {
        (keep_alive as u64 * 3) / 2
    };
    let session_timeout = Duration::from_secs(timeout_secs);

    info!(
        peer = %peer,
        client_id = %client_id,
        identity = identity.as_deref().unwrap_or("-"),
        keep_alive_secs = keep_alive,
        timeout_secs,
        "MQTT session established"
    );

    metrics::connection_opened();

    // ---- Step 3: split into reader (this loop) and writer task ----
    let (sink, mut stream) = framed.split();
    let (out_tx, out_rx) = mpsc::channel::<Outgoing>(MAX_PENDING_OUTGOING);
    let writer = tokio::spawn(run_writer(sink, out_rx, peer, client_id.clone()));

    // ---- Step 4: Main packet loop (with keep-alive timeout) ----
    let mut aliases: std::collections::HashMap<u16, String> = std::collections::HashMap::new();
    loop {
        // Wait for the next packet, time out if the device goes silent, or
        // stop on server shutdown or takeover by a newer session.
        let result = tokio::select! {
            biased;
            _ = shutdown_signal(&mut shutdown) => {
                info!(peer = %peer, client_id = %client_id, "server shutting down, closing session");
                send_disconnect(&out_tx, protocol_level, reason::SERVER_SHUTTING_DOWN).await;
                break;
            }
            _ = async {
                match device.time_left() {
                    Some(left) => tokio::time::sleep(left).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                close_expired(&out_tx, &peer, &client_id, protocol_level).await;
                break;
            }
            _ = async {
                match taken_over.as_mut() {
                    Some(rx) => { let _ = rx.wait_for(|t| *t).await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                info!(peer = %peer, client_id = %client_id, "client reconnected, closing the old session");
                send_disconnect(&out_tx, protocol_level, reason::SESSION_TAKEN_OVER).await;
                break;
            }
            result = tokio::time::timeout(session_timeout, stream.next()) => result,
        };

        let packet = match result {
            // Timeout: device missed keep-alive
            Err(_) => {
                warn!(
                    peer = %peer,
                    client_id = %client_id,
                    timeout_secs,
                    "keep-alive timeout, closing session"
                );
                metrics::message_dropped(metrics::SESSION, "keep_alive_timeout");
                send_disconnect(&out_tx, protocol_level, reason::KEEP_ALIVE_TIMEOUT).await;
                break;
            }
            // Stream ended (TCP closed)
            Ok(None) => {
                debug!(peer = %peer, client_id = %client_id, "connection closed by peer");
                break;
            }
            // Decode error
            Ok(Some(Err(e))) => {
                warn!(
                    peer = %peer,
                    client_id = %client_id,
                    error = %e,
                    "MQTT decode error, closing session"
                );
                let code = match e {
                    MqttError::PayloadTooLarge { .. } => reason::PACKET_TOO_LARGE,
                    MqttError::ProtocolError(_) => reason::PROTOCOL_ERROR,
                    _ => reason::MALFORMED_PACKET,
                };
                send_disconnect(&out_tx, protocol_level, code).await;
                break;
            }
            // Got a packet
            Ok(Some(Ok(p))) => p,
        };

        match packet {
            // The timer above can lose a race with a packet already read.
            MqttPacket::Publish(_) if device.expired() => {
                close_expired(&out_tx, &peer, &client_id, protocol_level).await;
                break;
            }
            MqttPacket::Publish(publish) => {
                let qos = publish.qos;
                let packet_id = publish.packet_id;

                // QoS 2 is not supported (ingest-only gateway, ADR 0012):
                // refuse instead of leaving the device waiting for PUBREC.
                if qos > 1 {
                    warn!(peer = %peer, client_id = %client_id, "QoS 2 PUBLISH refused, closing session");
                    metrics::message_dropped(metrics::SESSION, "qos2_refused");
                    send_disconnect(&out_tx, protocol_level, reason::QOS_NOT_SUPPORTED).await;
                    break;
                }
                // v5 clients were told retain is not available.
                if publish.retain && protocol_level == ProtocolLevel::V5 {
                    warn!(peer = %peer, client_id = %client_id, "retained PUBLISH refused, closing session");
                    metrics::message_dropped(metrics::SESSION, "retain_refused");
                    send_disconnect(&out_tx, protocol_level, reason::RETAIN_NOT_SUPPORTED).await;
                    break;
                }
                let mqtt_topic = match resolve_topic(&mut aliases, &publish) {
                    Ok(topic) => topic,
                    Err(code) => {
                        warn!(peer = %peer, client_id = %client_id, reason_code = code, "invalid topic alias, closing session");
                        send_disconnect(&out_tx, protocol_level, code).await;
                        break;
                    }
                };

                // The device's topic rule (--mqtt-allowed-topics).
                if !device.may_publish(&mqtt_topic) {
                    warn!(
                        peer = %peer,
                        client_id = %client_id,
                        identity = identity.as_deref().unwrap_or("-"),
                        mqtt_topic = %mqtt_topic,
                        "PUBLISH outside the device's allowed topics refused"
                    );
                    metrics::message_dropped(metrics::SESSION, "not_authorized");
                    if protocol_level != ProtocolLevel::V5 {
                        // v3.1.1 has no refusal: a PUBACK would look like
                        // success, so the connection closes.
                        break;
                    }
                    if let (1, Some(pid)) = (qos, packet_id) {
                        let ack = Outgoing::PubAck {
                            packet_id: pid,
                            reason_code: Some(reason::NOT_AUTHORIZED),
                            commit: None,
                            danube_topic: String::new(),
                        };
                        if out_tx.send(ack).await.is_err() {
                            break;
                        }
                    }
                    continue;
                }

                let mut validation_failed = false;
                let mut commit: Option<CommitTicket> = None;
                let mut danube_topic = String::new();

                // Route the MQTT topic to a Danube topic
                match router.resolve(&mqtt_topic) {
                    Some(match_result) => {
                        metrics::message_received(&match_result.danube_topic);
                        // Merge MQTT v5 properties into attributes
                        let mut attributes = match_result.attributes;
                        if let Some(id) = &identity {
                            attributes.insert("mqtt.identity".to_string(), id.clone());
                        }
                        for prop in &publish.properties {
                            match prop {
                                mqtt_frame::Property::ContentType(v) => {
                                    attributes.insert("mqtt.content_type".to_string(), v.clone());
                                }
                                mqtt_frame::Property::ResponseTopic(v) => {
                                    attributes.insert("mqtt.response_topic".to_string(), v.clone());
                                }
                                mqtt_frame::Property::UserProperty(k, v) => {
                                    attributes.insert(format!("mqtt.user.{}", k), v.clone());
                                }
                                _ => {} // Other properties are metadata, not user attributes
                            }
                        }

                        // Build StreamMessage
                        let stream_msg = bridge::build_stream_message(
                            &match_result.danube_topic,
                            publish.payload,
                            attributes,
                        );

                        // Ingest (batched). The ticket resolves once the batch
                        // is in the WAL; QoS 1 waits for it before PUBACK.
                        match ingester
                            .ingest(&match_result.danube_topic, stream_msg)
                            .await
                        {
                            Ok(ticket) => {
                                commit = Some(ticket);
                                danube_topic = match_result.danube_topic.clone();
                            }
                            Err(IngestError::ValidationFailed(reason)) => {
                                // Permanent error: payload will never be valid.
                                // - MQTT v5: send PUBACK with reason_code 0x99
                                //   (Payload format invalid) so the device knows why.
                                // - MQTT v3.1.1: send normal PUBACK to stop retries
                                //   (v3.1.1 has no rejection mechanism).
                                // In both cases, the message is dropped (not ingested).
                                warn!(
                                    peer = %peer,
                                    client_id = %client_id,
                                    mqtt_topic = %mqtt_topic,
                                    reason = %reason,
                                    protocol = ?protocol_level,
                                    "payload validation failed, acknowledging to stop retries"
                                );
                                validation_failed = true;
                                metrics::message_dropped(
                                    &match_result.danube_topic,
                                    "validation_failed",
                                );
                                // Fall through to PUBACK (with reason_code for v5)
                            }
                            Err(e) => {
                                // Transient error (not ready, full disk, WAL
                                // failure). Withhold PUBACK so QoS 1 clients
                                // retry later; a QoS 0 message is dropped.
                                if matches!(e, IngestError::DiskFull) {
                                    // DiskGuard logs the transition once; one
                                    // line per message would flood the log.
                                    debug!(peer = %peer, mqtt_topic = %mqtt_topic, "WAL disk full, message refused");
                                } else {
                                    warn!(
                                        peer = %peer,
                                        client_id = %client_id,
                                        mqtt_topic = %mqtt_topic,
                                        error = %e,
                                        "ingestion failed (transient), withholding PUBACK"
                                    );
                                }
                                metrics::message_dropped(
                                    &match_result.danube_topic,
                                    e.metric_reason(),
                                );
                                continue;
                            }
                        }
                    }
                    None => {
                        debug!(
                            peer = %peer,
                            mqtt_topic = %mqtt_topic,
                            "no topic mapping found, dropping message"
                        );
                        metrics::message_received(metrics::UNMAPPED);
                        metrics::message_dropped(metrics::UNMAPPED, "no_mapping");
                        // Still send PUBACK so the client doesn't retry forever
                    }
                }

                // QoS 1: acknowledge
                if qos == 1 {
                    if let Some(pid) = packet_id {
                        // For MQTT v5 validation failures, set reason_code 0x99
                        // (Payload format invalid). For v3.1.1 or success, None.
                        let reason_code =
                            if validation_failed && protocol_level == ProtocolLevel::V5 {
                                Some(0x99) // Payload format invalid
                            } else {
                                None // Success (or v3.1.1 accept-but-drop)
                            };

                        let ack = Outgoing::PubAck {
                            packet_id: pid,
                            reason_code,
                            commit,
                            danube_topic,
                        };
                        if out_tx.send(ack).await.is_err() {
                            debug!(peer = %peer, "writer closed, ending session");
                            break;
                        }
                    }
                }
            }

            MqttPacket::PingReq => {
                if out_tx
                    .send(Outgoing::Packet(MqttPacket::PingResp))
                    .await
                    .is_err()
                {
                    debug!(peer = %peer, "writer closed, ending session");
                    break;
                }
            }

            MqttPacket::Subscribe(sub) => {
                // Reject subscriptions — this is a telemetry-only ingestion gateway.
                let return_codes = vec![0x80u8; sub.filters.len()]; // 0x80 = Failure
                let suback = MqttPacket::SubAck(mqtt_frame::packet::SubAck {
                    packet_id: sub.packet_id,
                    return_codes,
                });
                if out_tx.send(Outgoing::Packet(suback)).await.is_err() {
                    debug!(peer = %peer, "writer closed, ending session");
                    break;
                }
                debug!(
                    peer = %peer,
                    client_id = %client_id,
                    "SUBSCRIBE rejected (telemetry-only mode)"
                );
            }

            MqttPacket::Unsubscribe(unsub) => {
                // No subscriptions exist on an ingest-only gateway.
                let unsuback = MqttPacket::UnsubAck(UnsubAck {
                    packet_id: unsub.packet_id,
                    reason_codes: vec![reason::NO_SUBSCRIPTION_EXISTED; unsub.filters.len()],
                });
                if out_tx.send(Outgoing::Packet(unsuback)).await.is_err() {
                    debug!(peer = %peer, "writer closed, ending session");
                    break;
                }
            }

            MqttPacket::Disconnect(_) => {
                info!(
                    peer = %peer,
                    client_id = %client_id,
                    "MQTT client disconnected gracefully"
                );
                break;
            }

            other => {
                debug!(
                    peer = %peer,
                    packet = ?other,
                    "ignoring unsupported packet type"
                );
            }
        }
    }

    if let Some((id, _)) = registration {
        registry.unregister(&session_key, id);
    }

    // Close the queue and let the writer send the PUBACKs still pending
    // (their tickets resolve with the next flush, or the shutdown flush).
    drop(out_tx);
    if tokio::time::timeout(WRITER_DRAIN_TIMEOUT, writer)
        .await
        .is_err()
    {
        warn!(peer = %peer, client_id = %client_id, "pending PUBACKs not sent in time");
    }

    metrics::connection_closed();
    debug!(
        peer = %peer,
        client_id = %client_id,
        "MQTT session ended"
    );
}

#[cfg(test)]
#[path = "session_test.rs"]
mod tests;
