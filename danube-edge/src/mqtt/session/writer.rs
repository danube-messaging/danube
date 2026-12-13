//! The writer task: sends a session's outgoing packets in queue order, and a
//! QoS 1 `PUBACK` only once its message is in the WAL.

use futures::stream::SplitSink;
use futures::SinkExt;
use mqtt_frame::packet::PubAck;
use mqtt_frame::{MqttCodec, MqttPacket};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::codec::Framed;
use tracing::{debug, warn};

use crate::mqtt::ingester::CommitTicket;
use crate::mqtt::metrics;

/// A packet for the writer task, sent in queue order.
pub(super) enum Outgoing {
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

type MqttSink<S> = SplitSink<Framed<S, MqttCodec>, MqttPacket>;

/// Sends queued packets in order until the queue closes.
pub(super) async fn run_writer<S: AsyncRead + AsyncWrite + Unpin>(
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
                    if !committed(ticket, &peer, &client_id, packet_id, &danube_topic).await {
                        continue;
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

/// Waits for the message's batch to reach the WAL. `false` withholds the
/// PUBACK, so the device retries.
async fn committed(
    ticket: CommitTicket,
    peer: &std::net::SocketAddr,
    client_id: &str,
    packet_id: u16,
    danube_topic: &str,
) -> bool {
    match ticket.await {
        Ok(Ok(())) => true,
        Ok(Err(reason)) => {
            warn!(
                peer = %peer,
                client_id = %client_id,
                packet_id,
                reason = %reason,
                "WAL write failed, withholding PUBACK (device retries)"
            );
            metrics::message_dropped(danube_topic, "wal_write_failed");
            false
        }
        Err(_) => {
            debug!(
                peer = %peer,
                client_id = %client_id,
                packet_id,
                "message not written before shutdown, withholding PUBACK"
            );
            false
        }
    }
}
