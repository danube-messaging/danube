//! MQTT gateway Prometheus metrics.
//!
//! All MQTT-related counters, gauges, and histograms are defined here.
//! Instrumented by `session.rs` (per-connection) and `ingester.rs` (batching).
//!
//! **Bounded labels.** The `topic` label is always a mapped **Danube** topic
//! (a fixed set from the config), [`UNMAPPED`] or [`SESSION`]. Never the
//! device's MQTT topic: with thousands of devices, one time series per MQTT
//! topic grows Prometheus without bound. The MQTT topic is kept on each
//! message (`mqtt.topic` attribute) and in logs instead.

use metrics::{counter, gauge, histogram};

// ---------------------------------------------------------------------------
// Connection metrics
// ---------------------------------------------------------------------------

/// Increment when a new MQTT session is established (after CONNACK).
pub fn connection_opened() {
    counter!("mqtt_connections_total").increment(1);
    gauge!("mqtt_connections_active").increment(1.0);
}

/// Decrement when an MQTT session ends (disconnect, timeout, error).
pub fn connection_closed() {
    gauge!("mqtt_connections_active").decrement(1.0);
}

/// Increment when a connection is rejected (max connections reached).
pub fn connection_rejected() {
    counter!("mqtt_connections_rejected_total").increment(1);
}

// ---------------------------------------------------------------------------
// Message metrics
// ---------------------------------------------------------------------------

/// `topic` label for a PUBLISH whose MQTT topic matched no mapping.
pub const UNMAPPED: &str = "_unmapped";

/// `topic` label for session-level events (timeouts, refused packets).
pub const SESSION: &str = "_session";

/// Increment on each PUBLISH received from a device. `danube_topic` is the
/// mapped Danube topic or [`UNMAPPED`].
pub fn message_received(danube_topic: &str) {
    counter!("mqtt_messages_received_total", "topic" => danube_topic.to_string()).increment(1);
}

/// Increment when a message is dropped (validation failure, no mapping, etc.).
/// `danube_topic` is the mapped Danube topic, [`UNMAPPED`] or [`SESSION`].
pub fn message_dropped(danube_topic: &str, reason: &str) {
    counter!("mqtt_messages_dropped_total",
             "topic" => danube_topic.to_string(),
             "reason" => reason.to_string())
    .increment(1);
}

// ---------------------------------------------------------------------------
// Ingester metrics
// ---------------------------------------------------------------------------

/// Record a batch flush to WAL.
pub fn batch_flushed(topic: &str, size: usize) {
    counter!("mqtt_ingester_batch_flushes_total", "topic" => topic.to_string()).increment(1);
    histogram!("mqtt_ingester_batch_size", "topic" => topic.to_string()).record(size as f64);
}

/// Last offset written to a topic's WAL. With `edge_replicated_offset`
/// (set by the replicator): unreplicated messages = head - replicated.
pub fn wal_head_offset(topic: &str, offset: u64) {
    gauge!("edge_wal_head_offset", "topic" => topic.to_string()).set(offset as f64);
}

/// Record flush latency in milliseconds.
pub fn flush_latency_ms(topic: &str, duration_ms: f64) {
    histogram!("mqtt_ingester_flush_latency_ms", "topic" => topic.to_string()).record(duration_ms);
}
