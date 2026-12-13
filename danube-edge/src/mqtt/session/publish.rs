//! One PUBLISH: protocol checks, the device's topic rule, routing to a Danube
//! topic, ingestion, and the QoS 1 `PUBACK`.

use std::collections::HashMap;

use bytes::Bytes;
use mqtt_frame::Property;

use super::*;
use crate::mqtt::bridge::{self, MatchResult};
use crate::mqtt::ingester::{CommitTicket, IngestError};

/// The `PUBACK` of a QoS 1 PUBLISH.
struct Ack {
    reason_code: Option<u8>,
    /// Sent once the message's batch is in the WAL; `None`: at once.
    commit: Option<CommitTicket>,
    danube_topic: String,
}

impl Ack {
    /// Acknowledged without storing the message, so the device stops
    /// retrying a message that will never be accepted.
    fn not_stored(reason_code: Option<u8>) -> Self {
        Self {
            reason_code,
            commit: None,
            danube_topic: String::new(),
        }
    }
}

impl Session {
    pub(super) async fn handle_publish(&mut self, publish: Publish) -> Flow {
        if let Some((why, code)) = self.unsupported(&publish) {
            warn!(peer = %self.peer, client_id = %self.client_id, reason = why, "PUBLISH refused, closing session");
            metrics::message_dropped(metrics::SESSION, why);
            self.disconnect(code).await;
            return Flow::Close;
        }
        let mqtt_topic = match resolve_topic(&mut self.aliases, &publish) {
            Ok(topic) => topic,
            Err(code) => {
                warn!(peer = %self.peer, client_id = %self.client_id, reason_code = code, "invalid topic alias, closing session");
                self.disconnect(code).await;
                return Flow::Close;
            }
        };
        let Publish {
            qos,
            packet_id,
            payload,
            properties,
            ..
        } = publish;
        if !self.device.may_publish(&mqtt_topic) {
            return self.refuse_outside_rule(&mqtt_topic, qos, packet_id).await;
        }

        let ack = match self.env.router.resolve(&mqtt_topic) {
            Some(route) => match self.ingest(route, &mqtt_topic, payload, &properties).await {
                Some(ack) => ack,
                None => return Flow::Continue, // transient: no PUBACK, the device retries
            },
            None => {
                debug!(peer = %self.peer, mqtt_topic = %mqtt_topic, "no topic mapping found, dropping message");
                metrics::message_received(metrics::UNMAPPED);
                metrics::message_dropped(metrics::UNMAPPED, "no_mapping");
                Ack::not_stored(None)
            }
        };
        match (qos, packet_id) {
            (1, Some(packet_id)) => {
                self.send(Outgoing::PubAck {
                    packet_id,
                    reason_code: ack.reason_code,
                    commit: ack.commit,
                    danube_topic: ack.danube_topic,
                })
                .await
            }
            _ => Flow::Continue,
        }
    }

    /// QoS 2 (ingest-only gateway, ADR 0012) and, on v5 where CONNACK said
    /// it is not available, retain: the metric reason and the DISCONNECT code.
    fn unsupported(&self, publish: &Publish) -> Option<(&'static str, u8)> {
        if publish.qos > 1 {
            Some(("qos2_refused", reason::QOS_NOT_SUPPORTED))
        } else if publish.retain && self.protocol == ProtocolLevel::V5 {
            Some(("retain_refused", reason::RETAIN_NOT_SUPPORTED))
        } else {
            None
        }
    }

    /// A topic outside the device's `--mqtt-allowed-topics`: v5 PUBACK `0x87`.
    /// v3.1.1 has no refusal (a PUBACK would look like success), so the
    /// connection closes.
    async fn refuse_outside_rule(&self, mqtt_topic: &str, qos: u8, packet_id: Option<u16>) -> Flow {
        warn!(
            peer = %self.peer,
            client_id = %self.client_id,
            identity = self.identity.as_deref().unwrap_or("-"),
            mqtt_topic = %mqtt_topic,
            "PUBLISH outside the device's allowed topics refused"
        );
        metrics::message_dropped(metrics::SESSION, "not_authorized");
        if self.protocol != ProtocolLevel::V5 {
            return Flow::Close;
        }
        match (qos, packet_id) {
            (1, Some(packet_id)) => {
                self.send(Outgoing::PubAck {
                    packet_id,
                    reason_code: Some(reason::NOT_AUTHORIZED),
                    commit: None,
                    danube_topic: String::new(),
                })
                .await
            }
            _ => Flow::Continue,
        }
    }

    /// Hands the message to the batching ingester. `None` is a transient
    /// failure (not ready, disk full, WAL error): no PUBACK, so a QoS 1
    /// device retries later and a QoS 0 message is dropped.
    async fn ingest(
        &self,
        route: MatchResult,
        mqtt_topic: &str,
        payload: Bytes,
        properties: &[Property],
    ) -> Option<Ack> {
        let MatchResult {
            danube_topic,
            mut attributes,
        } = route;
        metrics::message_received(&danube_topic);
        add_mqtt_attributes(&mut attributes, self.identity.as_deref(), properties);
        let message = bridge::build_stream_message(&danube_topic, payload, attributes);

        match self.env.ingester.ingest(&danube_topic, message).await {
            Ok(ticket) => Some(Ack {
                reason_code: None,
                commit: Some(ticket),
                danube_topic,
            }),
            Err(IngestError::ValidationFailed(reason)) => {
                // Permanent: the payload will never be valid. Acknowledge so
                // the device stops retrying; v5 learns why (0x99), v3.1.1 has
                // no way to refuse. The message is dropped.
                warn!(
                    peer = %self.peer,
                    client_id = %self.client_id,
                    mqtt_topic = %mqtt_topic,
                    reason = %reason,
                    protocol = ?self.protocol,
                    "payload validation failed, acknowledging to stop retries"
                );
                metrics::message_dropped(&danube_topic, "validation_failed");
                let code =
                    (self.protocol == ProtocolLevel::V5).then_some(reason::PAYLOAD_FORMAT_INVALID);
                Some(Ack::not_stored(code))
            }
            Err(e) => {
                if matches!(e, IngestError::DiskFull) {
                    // DiskGuard logs the transition once; one line per
                    // message would flood the log.
                    debug!(peer = %self.peer, mqtt_topic = %mqtt_topic, "WAL disk full, message refused");
                } else {
                    warn!(
                        peer = %self.peer,
                        client_id = %self.client_id,
                        mqtt_topic = %mqtt_topic,
                        error = %e,
                        "ingestion failed (transient), withholding PUBACK"
                    );
                }
                metrics::message_dropped(&danube_topic, e.metric_reason());
                None
            }
        }
    }
}

/// The device identity and the v5 user-facing properties, as message
/// attributes. Other properties are protocol metadata.
fn add_mqtt_attributes(
    attributes: &mut HashMap<String, String>,
    identity: Option<&str>,
    properties: &[Property],
) {
    if let Some(id) = identity {
        attributes.insert("mqtt.identity".to_string(), id.to_string());
    }
    for property in properties {
        match property {
            Property::ContentType(v) => {
                attributes.insert("mqtt.content_type".to_string(), v.clone());
            }
            Property::ResponseTopic(v) => {
                attributes.insert("mqtt.response_topic".to_string(), v.clone());
            }
            Property::UserProperty(k, v) => {
                attributes.insert(format!("mqtt.user.{k}"), v.clone());
            }
            _ => {}
        }
    }
}
