//! CONNECT to CONNACK: wait for the first packet, authenticate the device,
//! and accept it.

use futures::{SinkExt, StreamExt};
use mqtt_frame::packet::{ConnAck, ConnAckProperties, Connect};

use super::*;

/// Counter for client ids assigned to v5 clients that sent none.
static ASSIGNED_IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// A device that passed CONNECT and got its CONNACK.
pub(super) struct Accepted {
    pub client_id: String,
    pub protocol: ProtocolLevel,
    pub keep_alive: u16,
    pub device: Device,
    /// The token's identity, else the certificate's.
    pub identity: Option<String>,
}

impl Accepted {
    /// The session registry key. With an identity, only the same device can
    /// take a session over, not any device using that client id.
    pub fn session_key(&self) -> String {
        match &self.device.identity {
            Some(id) => format!("{id}\u{0}{}", self.client_id),
            None => self.client_id.clone(),
        }
    }
}

/// Waits for CONNECT, at most `CONNECT_TIMEOUT`. Also gives up on shutdown:
/// the listener waits for every session, and a socket that never sends
/// CONNECT must not hold up SIGTERM. `None` closes the connection.
pub(super) async fn read_connect<S>(
    framed: &mut Framed<S, MqttCodec>,
    peer: SocketAddr,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<Connect>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let first = tokio::select! {
        first = tokio::time::timeout(CONNECT_TIMEOUT, framed.next()) => match first {
            Ok(first) => first,
            Err(_) => {
                debug!(peer = %peer, timeout_secs = CONNECT_TIMEOUT.as_secs(), "no CONNECT in time, closing");
                metrics::message_dropped(metrics::SESSION, "connect_timeout");
                return None;
            }
        },
        _ = shutdown_signal(shutdown) => {
            debug!(peer = %peer, "shutting down before CONNECT, closing");
            return None;
        }
    };
    match first {
        Some(Ok(MqttPacket::Connect(connect))) => {
            debug!(
                peer = %peer,
                client_id = %connect.client_id,
                protocol = ?connect.protocol_level,
                keep_alive = connect.keep_alive,
                "MQTT CONNECT received"
            );
            Some(connect)
        }
        Some(Ok(other)) => {
            warn!(peer = %peer, packet = ?other, "expected CONNECT as first packet, closing");
            None
        }
        Some(Err(e)) => {
            warn!(peer = %peer, error = %e, "error reading first packet, closing");
            None
        }
        None => {
            debug!(peer = %peer, "connection closed before CONNECT");
            None
        }
    }
}

/// Authenticates the device and answers CONNACK: accepted, or refused with
/// the reason code. `None` closes the connection.
pub(super) async fn accept<S>(
    framed: &mut Framed<S, MqttCodec>,
    peer: SocketAddr,
    connect: Connect,
    cert_identity: Option<String>,
    env: &SessionEnv,
) -> Option<Accepted>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let protocol = connect.protocol_level;
    let keep_alive = connect.keep_alive;
    let device = match env.auth.authenticate(&connect, cert_identity.as_deref()) {
        Ok(device) => device,
        Err(refusal) => {
            warn!(
                peer = %peer,
                client_id = %connect.client_id,
                auth = env.auth.mode().as_str(),
                cert_identity = cert_identity.as_deref().unwrap_or("-"),
                reason = refusal.metric_reason(),
                "MQTT CONNECT refused"
            );
            metrics::message_dropped(metrics::SESSION, refusal.metric_reason());
            let code = refusal.connack_code(protocol == ProtocolLevel::V5);
            let _ = framed
                .send(MqttPacket::ConnAck(ConnAck::new(false, code)))
                .await;
            return None;
        }
    };
    let (client_id, assigned) = client_id_of(connect, protocol); // the password is dropped here
    let identity = device.identity.clone().or(cert_identity);

    let connack = connack(protocol, assigned, env.max_payload_size);
    if let Err(e) = framed.send(MqttPacket::ConnAck(connack)).await {
        warn!(peer = %peer, error = %e, "failed to send CONNACK");
        return None;
    }
    Some(Accepted {
        client_id,
        protocol,
        keep_alive,
        device,
        identity,
    })
}

/// The session's client id. A v5 client may send an empty one: it gets an
/// assigned id, also returned to send in CONNACK.
fn client_id_of(connect: Connect, protocol: ProtocolLevel) -> (String, Option<String>) {
    if connect.client_id.is_empty() && protocol == ProtocolLevel::V5 {
        let id = format!(
            "danube-edge-{}-{}",
            std::process::id(),
            ASSIGNED_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        (id.clone(), Some(id))
    } else {
        (connect.client_id, None)
    }
}

/// CONNACK "accepted". On v5 it advertises what the gateway supports: QoS 1,
/// no retain, the packet size and topic aliases.
fn connack(protocol: ProtocolLevel, assigned: Option<String>, max_payload_size: usize) -> ConnAck {
    let connack = ConnAck::new(false, 0);
    if protocol != ProtocolLevel::V5 {
        return connack;
    }
    let mut props = ConnAckProperties::new()
        .with_maximum_qos(1)
        .with_retain_available(false)
        .with_maximum_packet_size(u32::try_from(max_payload_size).unwrap_or(u32::MAX))
        .with_topic_alias_maximum(TOPIC_ALIAS_MAXIMUM);
    if let Some(id) = assigned {
        props = props.with_assigned_client_identifier(id);
    }
    connack.with_properties(props)
}
