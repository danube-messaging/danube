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
//!
//! Files: `connect.rs` (CONNECT to CONNACK), `publish.rs` (one PUBLISH, from
//! checks to its PUBACK), `writer.rs` (the writer task); this file holds the
//! session's outline and its packet loop.

mod connect;
mod publish;
mod writer;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};
use mqtt_frame::packet::{Publish, UnsubAck};
use mqtt_frame::{MqttCodec, MqttError, MqttPacket, ProtocolLevel};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio_util::codec::Framed;
use tracing::{debug, info, warn};

use crate::mqtt::auth::{Device, DeviceAuth};
use crate::mqtt::bridge::TopicRouter;
use crate::mqtt::ingester::MqttIngester;
use crate::mqtt::metrics;
use writer::{run_writer, Outgoing};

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
    /// PUBACK: the payload failed schema validation.
    pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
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

/// Resolves when the server signals shutdown; never if the signal can no
/// longer come (sender dropped).
pub(crate) async fn shutdown_signal(shutdown: &mut watch::Receiver<bool>) {
    if shutdown.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Run one MQTT connection (TCP, or TLS over TCP) until it ends: the device
/// disconnects or goes silent, its token expires, a newer session takes it
/// over, the server shuts down, or an error occurs.
///
/// `cert_identity` is the identity of the device's verified TLS client
/// certificate, if it presented one.
pub async fn run_session<S>(
    socket: S,
    peer: SocketAddr,
    cert_identity: Option<String>,
    env: Arc<SessionEnv>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut framed = Framed::new(
        socket,
        MqttCodec::with_max_packet_size(env.max_payload_size),
    );
    let Some(connect) = connect::read_connect(&mut framed, peer, &mut shutdown).await else {
        return;
    };
    let Some(accepted) = connect::accept(&mut framed, peer, connect, cert_identity, &env).await
    else {
        return;
    };

    // A reconnect with the same client id replaces the old session. An empty
    // v3.1.1 client id cannot be taken over.
    let session_key = accepted.session_key();
    let registration =
        (!accepted.client_id.is_empty()).then(|| env.registry.register(&session_key));
    let taken_over = registration.as_ref().map(|(_, rx)| rx.clone());

    let timeout = keep_alive_timeout(accepted.keep_alive);
    info!(
        peer = %peer,
        client_id = %accepted.client_id,
        identity = accepted.identity.as_deref().unwrap_or("-"),
        keep_alive_secs = accepted.keep_alive,
        timeout_secs = timeout.as_secs(),
        "MQTT session established"
    );
    metrics::connection_opened();

    // The reader is this task; a writer task sends packets in queue order.
    let (sink, stream) = framed.split();
    let (out_tx, out_rx) = mpsc::channel::<Outgoing>(MAX_PENDING_OUTGOING);
    let writer = tokio::spawn(run_writer(sink, out_rx, peer, accepted.client_id.clone()));

    let session = Session {
        env: env.clone(),
        peer,
        client_id: accepted.client_id,
        protocol: accepted.protocol,
        device: accepted.device,
        identity: accepted.identity,
        out_tx,
        aliases: HashMap::new(),
    };
    session.run(stream, timeout, taken_over, shutdown).await;

    if let Some((id, _)) = registration {
        env.registry.unregister(&session_key, id);
    }
    // `run` dropped the queue: the writer sends the PUBACKs still pending
    // (their tickets resolve with the next flush, or the shutdown flush).
    if tokio::time::timeout(WRITER_DRAIN_TIMEOUT, writer)
        .await
        .is_err()
    {
        warn!(peer = %peer, "pending PUBACKs not sent in time");
    }
    metrics::connection_closed();
    debug!(peer = %peer, "MQTT session ended");
}

/// 1.5 times the client's keep-alive (MQTT 3.1.2.10). A client sending 0
/// gets a server default, so a silent session still ends.
fn keep_alive_timeout(keep_alive: u16) -> Duration {
    let secs = if keep_alive == 0 {
        DEFAULT_KEEP_ALIVE_SECS
    } else {
        (keep_alive as u64 * 3) / 2
    };
    Duration::from_secs(secs)
}

/// Whether the packet loop goes on.
enum Flow {
    Continue,
    Close,
}

/// An accepted session: what the packet handlers need.
struct Session {
    env: Arc<SessionEnv>,
    peer: SocketAddr,
    client_id: String,
    protocol: ProtocolLevel,
    device: Device,
    /// Stamped on every message as `mqtt.identity`.
    identity: Option<String>,
    out_tx: mpsc::Sender<Outgoing>,
    /// v5 topic aliases of this connection.
    aliases: HashMap<u16, String>,
}

impl Session {
    /// The packet loop. Returns when the session should close; dropping
    /// `self` closes the writer's queue.
    async fn run<St>(
        mut self,
        mut stream: St,
        timeout: Duration,
        mut taken_over: Option<watch::Receiver<bool>>,
        mut shutdown: watch::Receiver<bool>,
    ) where
        St: Stream<Item = Result<MqttPacket, MqttError>> + Unpin,
    {
        loop {
            let read = tokio::select! {
                biased;
                _ = shutdown_signal(&mut shutdown) => {
                    info!(peer = %self.peer, client_id = %self.client_id, "server shutting down, closing session");
                    return self.disconnect(reason::SERVER_SHUTTING_DOWN).await;
                }
                _ = sleep_for(self.device.time_left()) => return self.close_expired().await,
                _ = takeover_signal(&mut taken_over) => {
                    info!(peer = %self.peer, client_id = %self.client_id, "client reconnected, closing the old session");
                    return self.disconnect(reason::SESSION_TAKEN_OVER).await;
                }
                read = tokio::time::timeout(timeout, stream.next()) => read,
            };
            let packet = match read {
                Err(_) => return self.close_silent(timeout).await,
                Ok(None) => {
                    debug!(peer = %self.peer, client_id = %self.client_id, "connection closed by peer");
                    return;
                }
                Ok(Some(Err(e))) => return self.close_undecodable(e).await,
                Ok(Some(Ok(packet))) => packet,
            };
            if let Flow::Close = self.handle_packet(packet).await {
                return;
            }
        }
    }

    async fn handle_packet(&mut self, packet: MqttPacket) -> Flow {
        match packet {
            // The expiry timer can lose a race with a packet already read.
            MqttPacket::Publish(_) if self.device.expired() => {
                self.close_expired().await;
                Flow::Close
            }
            MqttPacket::Publish(publish) => self.handle_publish(publish).await,
            MqttPacket::PingReq => self.send(Outgoing::Packet(MqttPacket::PingResp)).await,
            MqttPacket::Subscribe(sub) => {
                // Ingest-only gateway (ADR 0012): every filter fails (0x80).
                debug!(peer = %self.peer, client_id = %self.client_id, "SUBSCRIBE rejected (ingest-only)");
                let suback = mqtt_frame::packet::SubAck {
                    packet_id: sub.packet_id,
                    return_codes: vec![0x80u8; sub.filters.len()],
                };
                self.send(Outgoing::Packet(MqttPacket::SubAck(suback)))
                    .await
            }
            MqttPacket::Unsubscribe(unsub) => {
                let unsuback = UnsubAck {
                    packet_id: unsub.packet_id,
                    reason_codes: vec![reason::NO_SUBSCRIPTION_EXISTED; unsub.filters.len()],
                };
                self.send(Outgoing::Packet(MqttPacket::UnsubAck(unsuback)))
                    .await
            }
            MqttPacket::Disconnect(_) => {
                info!(peer = %self.peer, client_id = %self.client_id, "MQTT client disconnected gracefully");
                Flow::Close
            }
            other => {
                debug!(peer = %self.peer, packet = ?other, "ignoring unsupported packet type");
                Flow::Continue
            }
        }
    }

    /// Queue a packet for the writer; `Close` once the writer is gone.
    async fn send(&self, item: Outgoing) -> Flow {
        if self.out_tx.send(item).await.is_err() {
            debug!(peer = %self.peer, "writer closed, ending session");
            return Flow::Close;
        }
        Flow::Continue
    }

    /// v5: queue a `DISCONNECT` with `reason_code` (sent after pending
    /// PUBACKs). v3.1.1 has no server DISCONNECT: the session just closes.
    async fn disconnect(&self, reason_code: u8) {
        if self.protocol == ProtocolLevel::V5 {
            let disconnect = mqtt_frame::packet::Disconnect {
                reason_code: Some(reason_code),
                ..Default::default()
            };
            let _ = self
                .out_tx
                .send(Outgoing::Packet(MqttPacket::Disconnect(disconnect)))
                .await;
        }
    }

    /// The device's token expired: v5 DISCONNECT `0x87`. The device
    /// reconnects with a new token.
    async fn close_expired(&self) {
        info!(peer = %self.peer, client_id = %self.client_id, "device token expired, closing session");
        metrics::message_dropped(metrics::SESSION, "token_expired");
        self.disconnect(reason::NOT_AUTHORIZED).await;
    }

    /// No packet within the keep-alive timeout.
    async fn close_silent(&self, timeout: Duration) {
        warn!(
            peer = %self.peer,
            client_id = %self.client_id,
            timeout_secs = timeout.as_secs(),
            "keep-alive timeout, closing session"
        );
        metrics::message_dropped(metrics::SESSION, "keep_alive_timeout");
        self.disconnect(reason::KEEP_ALIVE_TIMEOUT).await;
    }

    async fn close_undecodable(&self, error: MqttError) {
        warn!(peer = %self.peer, client_id = %self.client_id, error = %error, "MQTT decode error, closing session");
        let code = match error {
            MqttError::PayloadTooLarge { .. } => reason::PACKET_TOO_LARGE,
            MqttError::ProtocolError(_) => reason::PROTOCOL_ERROR,
            _ => reason::MALFORMED_PACKET,
        };
        self.disconnect(code).await;
    }
}

/// Sleeps for `left`; never resolves for `None` (no expiry).
async fn sleep_for(left: Option<Duration>) {
    match left {
        Some(left) => tokio::time::sleep(left).await,
        None => std::future::pending().await,
    }
}

/// Resolves when a newer session with the same key registers; never for a
/// session that cannot be taken over.
async fn takeover_signal(taken_over: &mut Option<watch::Receiver<bool>>) {
    match taken_over {
        Some(rx) => {
            let _ = rx.wait_for(|t| *t).await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "session_test.rs"]
mod tests;
