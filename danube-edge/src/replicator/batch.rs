//! Batching rules for edge-to-cloud replication.
//!
//! The cloud cluster may serve hundreds of edges, so an edge sends few, large
//! batches rather than many small ones: cloud freshness is measured in
//! seconds, not milliseconds (ADR 0012). A batch is sent when the first of
//! these is reached:
//!
//! - its oldest message has waited `max_wait` (a deadline from the first
//!   message, not an idle timer, so a steady trickle cannot hold it back),
//! - it holds `max_messages`,
//! - it holds about `max_bytes` (a message that would go over is sent with the
//!   next batch; a single larger message is sent alone).

use std::time::Duration;

use danube_core::message::StreamMessage;
use tokio::time::Instant;

/// Limits of one replication batch.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_messages: usize,
    pub max_bytes: usize,
    pub max_wait: Duration,
}

/// Approximate size of a message on the wire (payload, attributes, names).
pub(crate) fn approx_size(msg: &StreamMessage) -> usize {
    const FIXED: usize = 64; // ids, offsets, timestamps, framing
    FIXED
        + msg.payload.len()
        + msg.producer_name.len()
        + msg.msg_id.topic_name.len()
        + msg.routing_key.as_ref().map_or(0, String::len)
        + msg
            .attributes
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
}

/// The batch being collected.
#[derive(Debug)]
pub(crate) struct BatchBuilder {
    limits: BatchLimits,
    messages: Vec<StreamMessage>,
    bytes: usize,
    deadline: Option<Instant>,
}

impl BatchBuilder {
    pub(crate) fn new(limits: BatchLimits) -> Self {
        Self {
            limits: BatchLimits {
                max_messages: limits.max_messages.max(1),
                ..limits
            },
            messages: Vec::new(),
            bytes: 0,
            deadline: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// When the current batch must be sent; `None` while empty.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// `true` if `msg` does not fit, so the current batch must be sent first.
    pub(crate) fn must_send_before(&self, msg: &StreamMessage) -> bool {
        !self.messages.is_empty() && self.bytes + approx_size(msg) > self.limits.max_bytes
    }

    pub(crate) fn push(&mut self, msg: StreamMessage) {
        if self.messages.is_empty() {
            self.deadline = Some(Instant::now() + self.limits.max_wait);
        }
        self.bytes += approx_size(&msg);
        self.messages.push(msg);
    }

    /// `true` once the batch reached its message or byte limit.
    pub(crate) fn is_full(&self) -> bool {
        self.messages.len() >= self.limits.max_messages || self.bytes >= self.limits.max_bytes
    }

    /// Take the batch and start a new one.
    pub(crate) fn take(&mut self) -> Vec<StreamMessage> {
        self.bytes = 0;
        self.deadline = None;
        std::mem::take(&mut self.messages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn msg(payload_len: usize) -> StreamMessage {
        crate::mqtt::bridge::build_stream_message(
            "/edge1/ingest",
            Bytes::from(vec![0u8; payload_len]),
            Default::default(),
        )
    }

    fn limits(max_messages: usize, max_bytes: usize) -> BatchLimits {
        BatchLimits {
            max_messages,
            max_bytes,
            max_wait: Duration::from_secs(2),
        }
    }

    #[test]
    fn full_by_message_count() {
        let mut b = BatchBuilder::new(limits(3, 1 << 20));
        for _ in 0..2 {
            b.push(msg(10));
            assert!(!b.is_full());
        }
        b.push(msg(10));
        assert!(b.is_full());
        assert_eq!(b.take().len(), 3);
        assert!(b.is_empty() && !b.is_full());
    }

    #[test]
    fn a_message_that_would_go_over_the_byte_limit_waits_for_the_next_batch() {
        let one = approx_size(&msg(400));
        let mut b = BatchBuilder::new(limits(1000, one * 2 + one / 2));
        b.push(msg(400));
        b.push(msg(400));
        assert!(!b.is_full());
        assert!(b.must_send_before(&msg(400)));
        assert_eq!(b.take().len(), 2);
        assert!(
            !b.must_send_before(&msg(400)),
            "an empty batch takes any message"
        );
    }

    #[test]
    fn a_message_larger_than_the_limit_is_sent_alone() {
        let mut b = BatchBuilder::new(limits(1000, 100));
        assert!(!b.must_send_before(&msg(5000)));
        b.push(msg(5000));
        assert!(b.is_full());
        assert!(b.must_send_before(&msg(1)));
    }

    #[tokio::test]
    async fn deadline_runs_from_the_first_message_not_the_last() {
        let mut b = BatchBuilder::new(limits(1000, 1 << 20));
        assert_eq!(b.deadline(), None);
        let before = Instant::now();
        b.push(msg(1));
        let deadline = b.deadline().unwrap();
        assert!(deadline >= before + Duration::from_secs(2));
        assert!(deadline <= Instant::now() + Duration::from_secs(2));

        tokio::time::sleep(Duration::from_millis(20)).await;
        b.push(msg(1));
        assert_eq!(
            b.deadline(),
            Some(deadline),
            "a new message must not extend it"
        );

        b.take();
        assert_eq!(b.deadline(), None);
    }
}
