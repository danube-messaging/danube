//! Per-topic batching ingester for MQTT messages.
//!
//! Sessions hand validated messages to `ingest()`, which buffers them per
//! Danube topic and returns a [`CommitTicket`]. One flusher task writes the
//! buffers to the local WAL with `append_batch()`:
//!
//! - **Natural batching**: the first message into an empty buffer wakes the
//!   flusher, which writes at once. Messages that arrive while a write (and its
//!   fsync) is in progress form the next batch. Low load gets low latency, high
//!   load gets large batches, with no timer to tune. `batch_size` caps one
//!   `append_batch()`; `batch_timeout` is only a fallback tick.
//! - **Durability**: the WAL acks a batch after its group commit (flush, plus
//!   `fdatasync` in `FsyncBatch` mode, the edge default). Tickets resolve `Ok`
//!   only then, and a QoS 1 session sends `PUBACK` only after that. A failed
//!   write resolves them `Err`: no `PUBACK`, the device retries.
//! - **Order**: one flusher at a time (`flush_lock`), so a topic's batches
//!   reach the WAL in arrival order. The buffer lock is not held during writes,
//!   so sessions keep buffering while the disk syncs.
//!
//! The `EdgeReplicator`'s WAL tail reader picks up new data on its own.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use std::fmt;

use anyhow::Result;
use danube_core::message::StreamMessage;
use danube_core::storage::PersistentStorage;
use danube_persistent_storage::StorageFactory;
use tokio::sync::{oneshot, Mutex, Notify};
use tracing::{debug, error, info};

use crate::disk::DiskGuard;
use crate::mqtt::metrics;
use crate::readiness::TopicReadiness;

/// Ingestion error categories.
///
/// MQTT v3.1.1 has no way to signal rejection in PUBACK, so the session
/// layer must decide whether to acknowledge (and drop) vs. withhold PUBACK
/// (so the device retries) based on the error category:
///
/// - **Permanent** (`ValidationFailed`): payload will never be valid;
///   send PUBACK to stop retries, but don't ingest.
/// - **Transient** (`NotReady`, `InternalError`): might succeed later;
///   withhold PUBACK so QoS 1 clients retry.
#[derive(Debug)]
pub enum IngestError {
    /// Topic is not ready (cluster registration or schema resolution pending).
    NotReady(String),
    /// Payload failed schema validation. This is a permanent error —
    /// retrying the same payload will always fail.
    ValidationFailed(String),
    /// The WAL disk is below its free-space reserve (transient: the device
    /// retries once replication frees space or an operator adds some).
    DiskFull,
    /// WAL write or internal error (transient).
    InternalError(anyhow::Error),
}

impl IngestError {
    /// Returns `true` for errors where the payload is permanently invalid.
    /// The MQTT session should send PUBACK to stop the device from retrying.
    pub fn is_permanent(&self) -> bool {
        matches!(self, IngestError::ValidationFailed(_))
    }

    /// The `reason` label of `mqtt_messages_dropped_total`.
    pub fn metric_reason(&self) -> &'static str {
        match self {
            IngestError::NotReady(_) => "not_ready",
            IngestError::ValidationFailed(_) => "validation_failed",
            IngestError::DiskFull => "disk_full",
            IngestError::InternalError(_) => "transient_error",
        }
    }
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IngestError::NotReady(msg) => write!(f, "topic not ready: {}", msg),
            IngestError::ValidationFailed(msg) => write!(f, "validation failed: {}", msg),
            IngestError::DiskFull => write!(f, "edge WAL disk below its free-space reserve"),
            IngestError::InternalError(err) => write!(f, "internal error: {}", err),
        }
    }
}

impl std::error::Error for IngestError {}

/// Configuration for the ingester's batching behavior.
#[derive(Debug, Clone)]
pub struct MqttIngesterConfig {
    /// Most messages written by one `append_batch()` call.
    pub batch_size: usize,
    /// Fallback interval at which the flusher checks the buffers even
    /// without a wake-up. Writes normally start as soon as a message arrives.
    pub batch_timeout: Duration,
}

impl Default for MqttIngesterConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            batch_timeout: Duration::from_millis(500),
        }
    }
}

type Waiter = oneshot::Sender<std::result::Result<(), String>>;

/// Resolves when the message's batch is written to the WAL: `Ok(())` once
/// `append_batch()` succeeded, `Err(reason)` if it failed. Dropped without a
/// value if the ingester shut down before flushing it.
pub type CommitTicket = oneshot::Receiver<std::result::Result<(), String>>;

/// Per-topic in-memory buffer.
struct TopicBuffer {
    messages: Vec<StreamMessage>,
    /// One sender per buffered message, resolved when its batch is written.
    waiters: Vec<Waiter>,
    storage: Arc<dyn PersistentStorage>,
}

/// High-throughput MQTT message ingester.
///
/// Accepts validated `StreamMessage`s from MQTT sessions, buffers them
/// per-Danube-topic, and flushes batches to the WAL. This avoids the
/// per-message overhead of `Topic::publish_message_async` (producer
/// registry locks, single appends, etc.).
pub struct MqttIngester {
    storage_factory: StorageFactory,
    config: MqttIngesterConfig,
    buffers: Arc<Mutex<HashMap<String, TopicBuffer>>>,
    /// Shared readiness tracker. Messages for not-ready topics are rejected.
    readiness: TopicReadiness,
    /// Set by the final shutdown flush; later messages are refused.
    closed: AtomicBool,
    /// Wakes the flusher when a message lands in an empty buffer.
    wake: Notify,
    /// Held while draining and writing, so a topic's batches stay in order
    /// even when the shutdown flush runs next to the flusher task.
    flush_lock: Mutex<()>,
    /// Refuses new messages while the WAL disk is below its reserve.
    disk: Option<Arc<DiskGuard>>,
}

impl MqttIngester {
    /// Create a new ingester.
    ///
    /// Call `provision_topic()` for each Danube topic from the config
    /// before accepting MQTT traffic, then spawn `run_flush_loop()`.
    pub fn new(
        storage_factory: StorageFactory,
        config: MqttIngesterConfig,
        readiness: TopicReadiness,
    ) -> Self {
        Self {
            storage_factory,
            config,
            buffers: Arc::new(Mutex::new(HashMap::new())),
            readiness,
            closed: AtomicBool::new(false),
            wake: Notify::new(),
            flush_lock: Mutex::new(()),
            disk: None,
        }
    }

    /// Refuse new messages while `disk` is below its free-space reserve.
    pub fn with_disk_guard(mut self, disk: Arc<DiskGuard>) -> Self {
        self.disk = Some(disk);
        self
    }

    /// Pre-provision a Danube topic: resolve its WAL handle and create
    /// an empty buffer. Called at edge bootstrap for each topic in the
    /// MQTT config's `topic_mappings`.
    pub async fn provision_topic(&self, topic_name: &str) -> Result<()> {
        let storage = self
            .storage_factory
            .for_topic(topic_name)
            .await
            .map_err(|e| {
                anyhow::anyhow!("failed to get storage for topic '{}': {}", topic_name, e)
            })?;

        let mut buffers = self.buffers.lock().await;
        buffers
            .entry(topic_name.to_string())
            .or_insert(TopicBuffer {
                messages: Vec::with_capacity(self.config.batch_size),
                waiters: Vec::with_capacity(self.config.batch_size),
                storage,
            });

        info!(topic = %topic_name, "MQTT ingester: topic provisioned");
        Ok(())
    }

    /// Enqueue a message for batched WAL ingestion.
    ///
    /// **Readiness gate**: returns `NotReady` if the topic is not fully ready.
    /// **Validation gate**: returns `ValidationFailed` if the payload fails
    /// schema enforcement. This is a permanent error — the session should
    /// still send PUBACK (MQTT v3.1.1 has no rejection mechanism).
    ///
    /// **Schema stamping**: if a schema is configured for this topic, stamps
    /// `schema_id` and `schema_version` on the message before buffering.
    ///
    /// The flusher writes the message right away, or with the next batch if
    /// a write is in progress. Returns a [`CommitTicket`] that resolves when the batch is in the WAL.
    pub async fn ingest(
        &self,
        topic_name: &str,
        mut message: StreamMessage,
    ) -> std::result::Result<CommitTicket, IngestError> {
        // Gate: full disk. Refuse rather than write into the reserve; nothing
        // already stored is ever deleted to make room (ADR 0012).
        if self.disk.as_ref().is_some_and(|d| d.is_low()) {
            return Err(IngestError::DiskFull);
        }

        // Gate: reject if topic is not ready (transient — device should retry)
        if !self.readiness.is_ready(topic_name).await {
            return Err(IngestError::NotReady(format!(
                "topic '{}' is not ready for ingestion (waiting for cluster registration or schema resolution)",
                topic_name
            )));
        }

        // Validate payload against schema (if enforce mode is active for this topic).
        // Validation failures are permanent — the same payload will always fail.
        if let Err(e) = self
            .readiness
            .validate_payload(topic_name, &message.payload)
            .await
        {
            return Err(IngestError::ValidationFailed(e.to_string()));
        }

        // Stamp schema metadata if a schema is configured for this topic
        if let Some(schema_info) = self.readiness.get_schema_info(topic_name).await {
            message.schema_id = Some(schema_info.schema_id);
            message.schema_version = Some(schema_info.schema_version);
        }

        let mut buffers = self.buffers.lock().await;

        // Checked under the lock: the final shutdown flush sets `closed` while
        // holding it, so nothing can be buffered after that flush.
        if self.closed.load(Ordering::Acquire) {
            return Err(IngestError::InternalError(anyhow::anyhow!(
                "MQTT ingester is shutting down"
            )));
        }

        let buffer = buffers.get_mut(topic_name).ok_or_else(|| {
            IngestError::InternalError(anyhow::anyhow!(
                "MQTT ingester: topic '{}' not provisioned (no mapping in config)",
                topic_name
            ))
        })?;

        let (tx, ticket) = oneshot::channel();
        buffer.messages.push(message);
        buffer.waiters.push(tx);
        if buffer.messages.len() == 1 {
            // Empty before: the flusher may be idle. A stored permit covers
            // the case where it is busy and checks again afterwards.
            self.wake.notify_one();
        }

        Ok(ticket)
    }

    /// The flusher task. Writes pending messages whenever `ingest()` wakes
    /// it (or every `batch_timeout` as a fallback) until `shutdown`, then
    /// runs the final flush.
    pub async fn run_flush_loop(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let interval = self.config.batch_timeout;
        info!(
            batch_size = self.config.batch_size,
            fallback_tick_ms = interval.as_millis() as u64,
            "MQTT ingester: starting flusher"
        );

        loop {
            tokio::select! {
                biased;

                _ = shutdown.changed() => {
                    info!("MQTT ingester: shutdown signal received, flushing all buffers");
                    self.flush_all().await;
                    return;
                }

                _ = self.wake.notified() => {}

                _ = tokio::time::sleep(interval) => {}
            }
            self.flush_pending().await;
        }
    }

    /// Final flush on shutdown: refuse new messages, then write everything
    /// buffered so the sessions can still send its `PUBACK`s. Idempotent.
    pub async fn flush_all(&self) {
        {
            // Under the buffer lock: no `ingest()` can buffer after this.
            let _buffers = self.buffers.lock().await;
            self.closed.store(true, Ordering::Release);
        }
        let (flushed, failed) = self.flush_pending().await;
        info!(
            flushed,
            not_acknowledged = failed,
            "MQTT ingester: shutdown flush complete"
        );
    }

    /// Drain every non-empty buffer and write it in chunks of `batch_size`.
    /// Returns (messages written, messages whose write failed).
    async fn flush_pending(&self) -> (usize, usize) {
        let _one_flusher = self.flush_lock.lock().await;

        // Take the messages and release the buffer lock before writing.
        let drained: Vec<_> = {
            let mut buffers = self.buffers.lock().await;
            buffers
                .iter_mut()
                .filter(|(_, b)| !b.messages.is_empty())
                .map(|(topic, b)| {
                    (
                        topic.clone(),
                        b.storage.clone(),
                        std::mem::take(&mut b.messages),
                        std::mem::take(&mut b.waiters),
                    )
                })
                .collect()
        };

        let max = self.config.batch_size.max(1);
        let (mut flushed, mut failed) = (0, 0);
        for (topic, storage, mut messages, mut waiters) in drained {
            while !messages.is_empty() {
                let n = messages.len().min(max);
                let rest_messages = messages.split_off(n);
                let rest_waiters = waiters.split_off(n);
                if Self::write_batch(&topic, storage.as_ref(), &messages, waiters).await {
                    flushed += n;
                } else {
                    failed += n;
                }
                messages = rest_messages;
                waiters = rest_waiters;
            }
        }
        (flushed, failed)
    }

    /// Write one batch with `append_batch()` and resolve its tickets.
    /// Returns `true` on success.
    async fn write_batch(
        topic_name: &str,
        storage: &dyn PersistentStorage,
        messages: &[StreamMessage],
        waiters: Vec<Waiter>,
    ) -> bool {
        let count = messages.len();
        let flush_start = Instant::now();
        match storage.append_batch(topic_name, messages).await {
            Ok((first, last)) => {
                for tx in waiters {
                    let _ = tx.send(Ok(()));
                }
                let elapsed_ms = flush_start.elapsed().as_secs_f64() * 1000.0;
                debug!(
                    topic = %topic_name,
                    count,
                    first_offset = first,
                    last_offset = last,
                    elapsed_ms = format!("{:.2}", elapsed_ms),
                    "MQTT ingester: batch written to WAL"
                );
                metrics::batch_flushed(topic_name, count);
                metrics::wal_head_offset(topic_name, last);
                metrics::flush_latency_ms(topic_name, elapsed_ms);
                true
            }
            Err(e) => {
                error!(
                    topic = %topic_name,
                    count,
                    error = %e,
                    "MQTT ingester: WAL append_batch failed, batch not acknowledged (QoS 1 devices retry)"
                );
                let reason = format!("WAL append_batch failed: {}", e);
                for tx in waiters {
                    let _ = tx.send(Err(reason.clone()));
                }
                false
            }
        }
    }
}

#[cfg(test)]
#[path = "ingester_test.rs"]
pub(crate) mod tests;
