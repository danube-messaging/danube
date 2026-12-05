use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::{self, Display, Formatter};

use crate::proto::{MsgId, StreamMessage as ProtoStreamMessage};

// TODO! messageID is very important as it will be used to identify the message
// it should be constructed by producer, amended maybe by the broker and sent back to the consumer
// the consumer will used the messageID in the ack mechanism so the Broker will easily identify the acked message
// the below struct will be used by both client SDK and broker to identify the message.

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MessageID {
    // Identifies the producer, associated with a unique topic
    pub producer_id: u64,
    // topic_name is the name of the topic the message belongs to
    // this is required by the broker to send the ack to the correct topic
    pub topic_name: String,
    // broker_addr is the address of the broker that sent the message to the consumer
    // this is required by the consumer to send the ack to the correct broker
    pub broker_addr: String,
    // Topic offset is the offset of the message within the topic
    pub topic_offset: u64,
}

impl Display for MessageID {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "topic:_{}_producer:_{}_topic_offset:_{}",
            self.topic_name, self.producer_id, self.topic_offset,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamMessage {
    // Unique ID for tracking the message request
    pub request_id: u64,
    // Identifies the message, associated with a unique topic, subscription and the broker
    pub msg_id: MessageID,
    // The actual payload of the message
    pub payload: Bytes,
    // Timestamp for when the message was published
    pub publish_time: u64,
    // Identifies the producer’s name
    pub producer_name: String,
    // subscription_name is the name of the subscription the consumer is subscribed to
    // this is required by the broker to send the ack to the correct subscription
    pub subscription_name: Option<String>,
    // User-defined properties/attributes
    pub attributes: HashMap<String, String>,
    // Schema identification from schema registry
    pub schema_id: Option<u64>,
    pub schema_version: Option<u32>,
    // Routing key for Key-Shared dispatch and application-level keying
    pub routing_key: Option<String>,
    /// How many times the broker has sent this message on this subscription,
    /// this send included: 1 on the first delivery, 2 on the first redelivery.
    ///
    /// Best effort ("at least this many attempts"): the count lives in broker
    /// memory and restarts at 1 after a broker restart or a topic move. A send to
    /// a consumer that then disconnected counts as an attempt. Always 1 on
    /// non-reliable topics; 0 when the broker does not report it.
    ///
    /// Set only on delivery: it is not stored with the message, so the WAL and
    /// segment format do not change.
    #[serde(skip)]
    pub delivery_count: u32,
}

pub const ATTR_CORRELATION_ID: &str = "x-danube-correlation-id";
pub const ATTR_REPLY_TO: &str = "x-danube-reply-to";
pub const ATTR_PARENT_MSG_ID: &str = "x-danube-parent-msg-id";
pub const ATTR_ROOT_MSG_ID: &str = "x-danube-root-msg-id";
pub const ATTR_DEADLINE_MS: &str = "x-danube-deadline-ms";
pub const ATTR_COMPUTE_COST_UNITS: &str = "x-danube-compute-cost-units";
pub const ATTR_CHECKPOINT_B64: &str = "x-danube-checkpoint-b64";

impl StreamMessage {
    pub fn size(&self) -> usize {
        self.payload.len()
    }
    pub fn add_subscription_name(&mut self, subscription_name: &String) {
        self.subscription_name = Some(subscription_name.into());
    }
    /// Returns the effective routing key for dispatch decisions.
    /// Falls back to producer_name if no explicit routing_key is set.
    pub fn effective_routing_key(&self) -> &str {
        self.routing_key.as_deref().unwrap_or(&self.producer_name)
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.attributes.get(ATTR_CORRELATION_ID).map(String::as_str)
    }

    pub fn with_correlation_id(mut self, id: impl Into<String>) -> Self {
        self.attributes
            .insert(ATTR_CORRELATION_ID.to_string(), id.into());
        self
    }

    pub fn reply_to(&self) -> Option<&str> {
        self.attributes.get(ATTR_REPLY_TO).map(String::as_str)
    }

    pub fn with_reply_to(mut self, topic: impl Into<String>) -> Self {
        self.attributes
            .insert(ATTR_REPLY_TO.to_string(), topic.into());
        self
    }

    pub fn parent_msg_id(&self) -> Option<&str> {
        self.attributes.get(ATTR_PARENT_MSG_ID).map(String::as_str)
    }

    pub fn with_parent_msg_id(mut self, id: impl Into<String>) -> Self {
        self.attributes
            .insert(ATTR_PARENT_MSG_ID.to_string(), id.into());
        self
    }

    pub fn root_msg_id(&self) -> Option<&str> {
        self.attributes.get(ATTR_ROOT_MSG_ID).map(String::as_str)
    }

    pub fn with_root_msg_id(mut self, id: impl Into<String>) -> Self {
        self.attributes
            .insert(ATTR_ROOT_MSG_ID.to_string(), id.into());
        self
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.attributes
            .get(ATTR_DEADLINE_MS)
            .and_then(|s| s.parse::<u64>().ok())
    }

    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.attributes
            .insert(ATTR_DEADLINE_MS.to_string(), deadline_ms.to_string());
        self
    }

    pub fn compute_cost_units(&self) -> Option<u32> {
        self.attributes
            .get(ATTR_COMPUTE_COST_UNITS)
            .and_then(|s| s.parse::<u32>().ok())
    }

    pub fn with_compute_cost_units(mut self, units: u32) -> Self {
        self.attributes
            .insert(ATTR_COMPUTE_COST_UNITS.to_string(), units.to_string());
        self
    }

    pub fn checkpoint_b64(&self) -> Option<&str> {
        self.attributes.get(ATTR_CHECKPOINT_B64).map(String::as_str)
    }
}

impl From<MsgId> for MessageID {
    fn from(proto_msg_id: MsgId) -> Self {
        MessageID {
            producer_id: proto_msg_id.producer_id,
            topic_name: proto_msg_id.topic_name,
            broker_addr: proto_msg_id.broker_addr,
            topic_offset: proto_msg_id.topic_offset,
        }
    }
}

impl From<ProtoStreamMessage> for StreamMessage {
    fn from(proto_stream_msg: ProtoStreamMessage) -> Self {
        StreamMessage {
            request_id: proto_stream_msg.request_id,
            msg_id: proto_stream_msg.msg_id.map_or_else(
                || panic!("Message ID cannot be None"),
                |msg_id| msg_id.into(),
            ),
            payload: proto_stream_msg.payload,
            publish_time: proto_stream_msg.publish_time,
            producer_name: proto_stream_msg.producer_name,
            subscription_name: Some(proto_stream_msg.subscription_name),
            attributes: proto_stream_msg.attributes,
            schema_id: proto_stream_msg.schema_id,
            schema_version: proto_stream_msg.schema_version,
            routing_key: proto_stream_msg.routing_key,
            delivery_count: proto_stream_msg.delivery_count,
        }
    }
}

impl From<MessageID> for MsgId {
    fn from(msg_id: MessageID) -> Self {
        MsgId {
            producer_id: msg_id.producer_id,
            topic_name: msg_id.topic_name,
            broker_addr: msg_id.broker_addr,
            topic_offset: msg_id.topic_offset,
        }
    }
}

impl From<StreamMessage> for ProtoStreamMessage {
    fn from(stream_msg: StreamMessage) -> Self {
        ProtoStreamMessage {
            request_id: stream_msg.request_id,
            msg_id: Some(stream_msg.msg_id.into()), // Convert MessageID into MsgId
            payload: stream_msg.payload,
            publish_time: stream_msg.publish_time,
            producer_name: stream_msg.producer_name,
            subscription_name: stream_msg.subscription_name.unwrap_or_default(),
            attributes: stream_msg.attributes,
            schema_id: stream_msg.schema_id,
            schema_version: stream_msg.schema_version,
            routing_key: stream_msg.routing_key,
            delivery_count: stream_msg.delivery_count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_count_crosses_the_wire() {
        let msg = StreamMessage {
            request_id: 1,
            msg_id: MessageID {
                producer_id: 1,
                topic_name: "/default/t".to_string(),
                broker_addr: "b".to_string(),
                topic_offset: 4,
            },
            payload: Bytes::from_static(b"x"),
            publish_time: 0,
            producer_name: "p".to_string(),
            subscription_name: Some("s".to_string()),
            attributes: HashMap::new(),
            schema_id: None,
            schema_version: None,
            routing_key: None,
            delivery_count: 3,
        };
        let proto: ProtoStreamMessage = msg.into();
        assert_eq!(proto.delivery_count, 3);
        let back: StreamMessage = proto.into();
        assert_eq!(back.delivery_count, 3);
    }
}
