//! What a topic has carried since this broker loaded it.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counted on the publish and delivery paths, without locks. Read for load reports.
#[derive(Debug, Default)]
pub(crate) struct TopicTraffic {
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    /// Messages published plus messages delivered.
    messages: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TrafficTotals {
    pub(crate) bytes_in: u64,
    pub(crate) bytes_out: u64,
    pub(crate) messages: u64,
}

impl TopicTraffic {
    /// A producer published a message.
    pub(crate) fn published(&self, bytes: usize) {
        self.messages.fetch_add(1, Ordering::Relaxed);
        self.bytes_in.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// A message was sent to one consumer. Ten subscriptions count ten times.
    pub(crate) fn delivered(&self, bytes: usize) {
        self.messages.fetch_add(1, Ordering::Relaxed);
        self.bytes_out.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn totals(&self) -> TrafficTotals {
        TrafficTotals {
            bytes_in: self.bytes_in.load(Ordering::Relaxed),
            bytes_out: self.bytes_out.load(Ordering::Relaxed),
            messages: self.messages.load(Ordering::Relaxed),
        }
    }
}
