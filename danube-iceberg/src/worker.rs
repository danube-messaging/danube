//! Per-topic worker — orchestrates the segment-to-Parquet conversion pipeline.
//!
//! Each `TopicWorker` runs as an independent tokio task:
//! 1. Poll `ListSegmentDescriptors` gRPC for new sealed segments
//! 2. Read each `.dnb1` segment from object storage
//! 3. Resolve schema via Schema Registry (or fallback to envelope)
//! 4. Build Arrow `RecordBatch` → flush to Parquet
//! 5. Commit to Iceberg catalog, with the exported offset in the snapshot
//! 6. Update the checkpoint file in object storage
//!
//! ## Progress tracking
//!
//! The worker keeps one in-memory offset, `covered_through`: the last offset that
//! is either committed or sitting in the buffer (corrupt segment tails count as
//! covered). Polls ask only for segments after it and messages at or before it
//! are dropped, so a segment is buffered once even when flushes are minutes
//! apart. A flush commits everything through `covered_through`.
//!
//! ## Failure handling
//!
//! - A segment that cannot be read (object store error) stops the poll cycle;
//!   the same segment is retried on the next poll, later segments wait.
//! - A failed flush keeps the buffer and blocks reading new segments until a
//!   retry succeeds, so memory does not grow while the catalog is down.
//! - A corrupt segment (CRC mismatch) exports the valid prefix and skips the
//!   rest; the skip is persisted only after the flush succeeds.
//!
//! ## Schema version tracking
//!
//! The worker tracks the `schema_version` from message headers. When a newer
//! version is detected in incoming messages, the current buffer is flushed
//! at the version boundary and the schema is re-resolved from the registry.
//! This prevents mixing data from different schema versions in the same
//! Parquet file.
//!
//! ## Commit ordering
//!
//! The flush sequence is: **Write Parquet → Commit Iceberg (data + offset) →
//! Save Checkpoint file**.
//!
//! - Crash after Parquet write but before the Iceberg commit: the offsets are
//!   exported again on restart. The orphan Parquet file is never referenced.
//! - Crash after the Iceberg commit but before the checkpoint file: on restart
//!   the worker reads the offset from the table's snapshot (`danube.offset.<topic>`),
//!   so the batch is not committed twice.
//! - Parquet-only mode (`catalog.type: none`) has no snapshots and relies on
//!   the checkpoint file alone (at-least-once).

use crate::checkpoint::{Checkpoint, CheckpointStore};
use crate::config::Partitioning;
use crate::config::{CompactionConfig, TopicConfig};
use crate::metrics::{
    record_error, LAKEHOUSE_BUFFERED_BYTES, LAKEHOUSE_COMMITS_TOTAL, LAKEHOUSE_FLUSH_LATENCY_MS,
    LAKEHOUSE_LAST_OFFSET, LAKEHOUSE_PAYLOAD_BYTES_TOTAL, LAKEHOUSE_ROWS_COMMITTED_TOTAL,
};
use crate::schema::{self, SchemaMode};
use crate::schema_resolver::SchemaResolver;
use crate::segment_reader::DecodedMessage;
use crate::source::{RemoteSegmentSource, SegmentRef, SegmentSource};
use crate::storage::StorageHandle;
use crate::table_manager::{self, TableManager};
use crate::writer;
use danube_client::DanubeClient;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, error, info, warn};

/// Maximum number of retries for schema resolution before falling back.
const SCHEMA_RESOLVE_MAX_RETRIES: u32 = 5;

/// Initial backoff duration for schema resolution retries.
const SCHEMA_RESOLVE_INITIAL_BACKOFF: Duration = Duration::from_millis(500);

// ---------------------------------------------------------------------------
// Memory budget
// ---------------------------------------------------------------------------

/// Payload bytes buffered across all workers of one runtime, with a soft cap.
///
/// When the total reaches the cap, every worker with a non-empty buffer flushes
/// early, so the sum of buffers stays near the cap however many topics run.
#[derive(Clone, Debug)]
pub struct MemoryBudget {
    used: Arc<AtomicUsize>,
    cap: usize,
}

impl MemoryBudget {
    pub fn new(cap: usize) -> Self {
        Self {
            used: Arc::new(AtomicUsize::new(0)),
            cap,
        }
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    fn add(&self, bytes: usize) {
        let now = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        metrics::gauge!(LAKEHOUSE_BUFFERED_BYTES.name).set(now as f64);
    }

    /// Releases bytes previously added by the same buffer (callers never release more).
    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let now = self.used.fetch_sub(bytes, Ordering::Relaxed) - bytes;
        metrics::gauge!(LAKEHOUSE_BUFFERED_BYTES.name).set(now as f64);
    }

    fn exceeded(&self) -> bool {
        self.used() >= self.cap
    }
}

// ---------------------------------------------------------------------------
// Buffer state
// ---------------------------------------------------------------------------

/// Accumulated messages waiting to be flushed to Parquet.
struct BufferState {
    messages: Vec<DecodedMessage>,
    bytes: usize,
    last_flush: Instant,
    /// Last offset committed or buffered (corrupt tails included). `None` until
    /// the first segment is seen.
    covered_through: Option<u64>,
    /// The last flush failed; retry it before reading more segments.
    flush_failed: bool,
    budget: Option<MemoryBudget>,
}

impl BufferState {
    fn new(covered_through: Option<u64>, budget: Option<MemoryBudget>) -> Self {
        Self {
            messages: Vec::new(),
            bytes: 0,
            last_flush: Instant::now(),
            covered_through,
            flush_failed: false,
            budget,
        }
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Add decoded messages to the buffer.
    fn extend(&mut self, msgs: Vec<DecodedMessage>, bytes: usize) {
        self.bytes += bytes;
        if let Some(b) = &self.budget {
            b.add(bytes);
        }
        self.messages.extend(msgs);
    }

    /// Marks offsets up to `offset` as covered.
    fn cover_through(&mut self, offset: u64) {
        self.covered_through = Some(self.covered_through.map_or(offset, |c| c.max(offset)));
    }

    /// Reset counters after a successful flush (messages are cleared by flush_buffer).
    fn reset_counters(&mut self) {
        if let Some(b) = &self.budget {
            b.release(self.bytes);
        }
        self.bytes = 0;
        self.last_flush = Instant::now();
    }

    /// Whether the buffer has exceeded the flush threshold.
    fn should_flush(&self, target_size: usize, max_interval: Duration) -> bool {
        !self.is_empty()
            && (self.bytes >= target_size
                || self.last_flush.elapsed() >= max_interval
                || self.budget.as_ref().is_some_and(|b| b.exceeded()))
    }
}

impl Drop for BufferState {
    fn drop(&mut self) {
        if let Some(b) = &self.budget {
            b.release(self.bytes);
        }
    }
}

/// Keeps only messages after `covered_through`.
fn drop_covered(messages: &mut Vec<DecodedMessage>, covered_through: Option<u64>) {
    if let Some(c) = covered_through {
        messages.retain(|m| m.offset > c);
    }
}

// ---------------------------------------------------------------------------
// TopicWorker
// ---------------------------------------------------------------------------

/// A per-topic background worker that converts segments to Parquet.
pub struct TopicWorker {
    topic_config: TopicConfig,
    compaction: CompactionConfig,
    storage: Arc<StorageHandle>,
    output_prefix: String,
    checkpoint_store: CheckpointStore,
    /// Where sealed segments are listed and read.
    source: Arc<dyn SegmentSource>,
    /// Partitioning for a table this worker creates.
    partitioning: Partitioning,
    /// Danube partition number when the topic is `-part-N`.
    partition_id: Option<i32>,
    poll_interval: Duration,
    /// Iceberg table manager (None = Parquet-only mode).
    table_manager: Option<TableManager>,
    /// Schema resolver for fetching schemas from the registry.
    schema_resolver: SchemaResolver,
    /// Shared buffer budget across workers (None = per-topic thresholds only).
    budget: Option<MemoryBudget>,
}

impl TopicWorker {
    pub fn new(
        topic_config: TopicConfig,
        compaction: CompactionConfig,
        storage: Arc<StorageHandle>,
        output_prefix: String,
        danube_client: DanubeClient,
        poll_interval_seconds: u64,
        catalog: Option<Arc<dyn iceberg::Catalog>>,
    ) -> Self {
        let table_manager = catalog.map(TableManager::new);
        let schema_resolver = SchemaResolver::new(danube_client.clone());
        let source: Arc<dyn SegmentSource> =
            Arc::new(RemoteSegmentSource::new(danube_client, storage.clone()));
        let partitioning = topic_config.partition.unwrap_or_default();
        let partition_id = schema::partition_of_topic(&topic_config.fully_qualified_topic());
        Self {
            topic_config,
            compaction,
            storage,
            checkpoint_store: CheckpointStore::new(&output_prefix),
            output_prefix,
            source,
            partitioning,
            partition_id,
            poll_interval: Duration::from_secs(poll_interval_seconds),
            table_manager,
            schema_resolver,
            budget: None,
        }
    }

    /// Lists and reads segments through `source` instead of the broker RPC and
    /// object store (embedded mode uses the broker's own storage).
    pub fn with_segment_source(mut self, source: Arc<dyn SegmentSource>) -> Self {
        self.source = source;
        self
    }

    /// Partitioning used when this worker creates the table.
    pub fn with_partitioning(mut self, partitioning: Partitioning) -> Self {
        self.partitioning = partitioning;
        self
    }

    /// Shares `budget` with other workers: all flush early once it is exceeded.
    pub fn with_memory_budget(mut self, budget: MemoryBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    // -----------------------------------------------------------------------
    // Main loop
    // -----------------------------------------------------------------------

    /// Run the worker loop until shutdown signal.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let fq_topic = self.topic_config.fully_qualified_topic();
        info!(topic = %fq_topic, "starting topic worker");

        let Some(mut checkpoint) = self.load_start_checkpoint(&fq_topic, &mut shutdown).await
        else {
            info!(topic = %fq_topic, "topic worker stopped before start");
            return;
        };

        let mut schema_mode: Option<SchemaMode> = None;
        let mut schema_resolved_successfully = false;
        let mut buf = BufferState::new(checkpoint.last_offset, self.budget.clone());

        let target_size = self.compaction.target_parquet_size_mb * 1024 * 1024;
        let max_flush_interval = Duration::from_secs(self.compaction.max_flush_interval_seconds);

        loop {
            // ── Shutdown check ──────────────────────────────────────────
            if *shutdown.borrow() {
                info!(topic = %fq_topic, "shutdown signal received");
                if let Some(ref mode) = schema_mode {
                    self.try_flush(&mut buf, mode, &mut checkpoint, &fq_topic)
                        .await;
                }
                break;
            }

            // ── Retry a failed flush before reading anything new ────────
            if buf.flush_failed {
                if let Some(ref mode) = schema_mode {
                    self.try_flush(&mut buf, mode, &mut checkpoint, &fq_topic)
                        .await;
                }
                if buf.flush_failed {
                    tokio::select! {
                        _ = tokio::time::sleep(self.poll_interval) => {},
                        _ = shutdown.changed() => {}
                    }
                    continue;
                }
            }

            // ── Poll for new sealed segments ────────────────────────────
            let segments = match self
                .source
                .list_segments(&fq_topic, buf.covered_through)
                .await
            {
                Ok(descs) => {
                    if !descs.is_empty() {
                        debug!(topic = %fq_topic, segments = descs.len(), "discovered new segments");
                    }
                    descs
                }
                Err(e) => {
                    record_error(&fq_topic, "poll");
                    warn!(topic = %fq_topic, error = %e, "segment poll failed, will retry");
                    tokio::select! {
                        _ = tokio::time::sleep(self.poll_interval) => {},
                        _ = shutdown.changed() => {}
                    }
                    continue;
                }
            };

            // ── Process each segment ────────────────────────────────────
            for seg in &segments {
                if *shutdown.borrow() {
                    break;
                }

                if let Err(e) = self
                    .process_segment(
                        seg,
                        &fq_topic,
                        &mut buf,
                        &mut schema_mode,
                        &mut schema_resolved_successfully,
                        &mut checkpoint,
                        target_size,
                        max_flush_interval,
                    )
                    .await
                {
                    warn!(
                        topic = %fq_topic,
                        segment_id = %seg.segment_id,
                        error = %e,
                        "segment processing stopped, will retry on next poll"
                    );
                    break;
                }
            }

            // ── Time-based flush ────────────────────────────────────────
            if buf.should_flush(target_size, max_flush_interval) {
                if let Some(ref mode) = schema_mode {
                    self.try_flush(&mut buf, mode, &mut checkpoint, &fq_topic)
                        .await;
                }
            }

            // ── Wait for next poll interval or shutdown ─────────────────
            tokio::select! {
                _ = tokio::time::sleep(self.poll_interval) => {},
                _ = shutdown.changed() => {}
            }
        }

        info!(topic = %fq_topic, "topic worker stopped");
    }

    /// Loads the starting checkpoint: the checkpoint file, moved forward to the
    /// offset recorded in the Iceberg table's snapshot when that is further along.
    ///
    /// With a catalog, retries until the table can be read so a catalog outage at
    /// startup cannot make the worker export already-committed offsets again.
    /// Returns `None` if shutdown is requested meanwhile.
    async fn load_start_checkpoint(
        &self,
        fq_topic: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Option<Checkpoint> {
        let mut checkpoint = self
            .checkpoint_store
            .load(
                &self.storage,
                &self.topic_config.namespace,
                &self.topic_config.topic,
                fq_topic,
            )
            .await;

        let Some(tm) = self.table_manager.as_ref() else {
            return Some(checkpoint);
        };

        loop {
            match tm
                .load_table_if_exists(&self.topic_config.namespace, &self.topic_config.table_name)
                .await
            {
                Ok(table) => {
                    let committed = table
                        .as_ref()
                        .and_then(|t| table_manager::committed_offset(t, fq_topic));
                    if let Some(c) = committed {
                        if checkpoint.last_offset.is_none_or(|f| c > f) {
                            info!(
                                topic = %fq_topic,
                                snapshot_offset = c,
                                file_offset = ?checkpoint.last_offset,
                                "resuming from the offset committed in the iceberg snapshot"
                            );
                            checkpoint.last_offset = Some(c);
                            // Write it back so `lakehouse status` (which reads the
                            // checkpoint file) is not behind until the next flush.
                            self.save_checkpoint(&checkpoint, fq_topic).await;
                        }
                    }
                    return Some(checkpoint);
                }
                Err(e) => {
                    record_error(fq_topic, "checkpoint");
                    warn!(
                        topic = %fq_topic,
                        error = %e,
                        "failed to read committed offset from iceberg table, retrying"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(self.poll_interval) => {},
                        _ = shutdown.changed() => {}
                    }
                    if *shutdown.borrow() {
                        return None;
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Segment processing
    // -----------------------------------------------------------------------

    /// Process a single segment: read, resolve schema, buffer, and flush if needed.
    ///
    /// Returns `Err` when the segment cannot be read or a flush fails: the caller
    /// stops this poll cycle so later segments are not buffered out of order.
    async fn process_segment(
        &mut self,
        seg: &SegmentRef,
        fq_topic: &str,
        buf: &mut BufferState,
        schema_mode: &mut Option<SchemaMode>,
        schema_resolved_successfully: &mut bool,
        checkpoint: &mut Checkpoint,
        target_size: usize,
        max_flush_interval: Duration,
    ) -> anyhow::Result<()> {
        if buf.covered_through.is_some_and(|c| seg.end_offset <= c) {
            return Ok(());
        }

        let decode_result = match self.source.read_segment(fq_topic, seg).await {
            Ok(result) => result,
            Err(e) => {
                record_error(fq_topic, "read");
                anyhow::bail!("failed to read segment {}: {}", seg.segment_id, e);
            }
        };

        let is_corrupt = decode_result.corrupt_at_offset.is_some();
        let mut messages = decode_result.messages;
        drop_covered(&mut messages, buf.covered_through);

        if is_corrupt {
            warn!(
                topic = %fq_topic,
                segment_id = %seg.segment_id,
                corrupt_at_offset = ?decode_result.corrupt_at_offset,
                good_messages = messages.len(),
                "corrupt segment detected — will flush partial data and skip past segment"
            );
        }

        let payload_bytes: usize = messages.iter().map(|m| m.message.payload.len()).sum();

        debug!(
            topic = %fq_topic,
            segment_id = %seg.segment_id,
            messages = messages.len(),
            bytes = payload_bytes,
            corrupt = is_corrupt,
            "read segment"
        );

        // Schema resolution: first-time, retry on failure, or version bump.
        if !messages.is_empty()
            && self.needs_schema_resolve(schema_mode, schema_resolved_successfully, &messages)
        {
            // Flush buffered data before switching schemas.
            if !buf.is_empty() {
                if let Some(ref mode) = schema_mode {
                    if !self.try_flush(buf, mode, checkpoint, fq_topic).await {
                        anyhow::bail!("flush at schema version boundary failed");
                    }
                    info!(topic = %fq_topic, "flushed buffer at schema version boundary");
                }
            }

            self.resolve_and_update_schema(
                &messages,
                fq_topic,
                schema_mode,
                schema_resolved_successfully,
            )
            .await;
        }

        if !messages.is_empty() {
            buf.extend(messages, payload_bytes);
        }
        // The whole segment is now covered, including a corrupt tail.
        buf.cover_through(seg.end_offset);

        if is_corrupt {
            warn!(
                topic = %fq_topic,
                segment_id = %seg.segment_id,
                skipping_to_offset = seg.end_offset,
                "skipping past corrupt segment"
            );
            if buf.is_empty() {
                // Nothing to commit: record the skip in the checkpoint file directly.
                checkpoint.last_offset = buf.covered_through;
                self.save_checkpoint(checkpoint, fq_topic).await;
            } else if let Some(ref mode) = schema_mode {
                // The skip is persisted by this flush; if it fails, the buffer is
                // retried and the checkpoint stays behind the corrupt segment.
                if !self.try_flush(buf, mode, checkpoint, fq_topic).await {
                    anyhow::bail!("flush after corrupt segment failed");
                }
            }
            return Ok(());
        }

        // Flush if buffer exceeds thresholds.
        if buf.should_flush(target_size, max_flush_interval) {
            if let Some(ref mode) = schema_mode {
                if !self.try_flush(buf, mode, checkpoint, fq_topic).await {
                    anyhow::bail!("size-triggered flush failed");
                }
            }
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Schema resolution helpers
    // -----------------------------------------------------------------------

    /// Determine whether the schema needs (re-)resolution.
    ///
    /// Returns `true` when:
    /// - No schema has been resolved yet
    /// - The previous resolution attempt failed (transient)
    /// - Messages carry a `schema_version` higher than the current one, or
    ///   another `schema_id` (the topic was bound to another subject)
    fn needs_schema_resolve(
        &self,
        schema_mode: &Option<SchemaMode>,
        schema_resolved_successfully: &bool,
        messages: &[DecodedMessage],
    ) -> bool {
        if schema_mode.is_none() || !schema_resolved_successfully {
            return true;
        }

        if let Some(SchemaMode::Registry {
            schema_id: current_id,
            schema_version: current,
            ..
        }) = schema_mode
        {
            messages.iter().any(|dm| match dm.message.schema_id {
                Some(id) if id != *current_id => true,
                Some(_) => dm.message.schema_version.is_some_and(|v| v > *current),
                None => false,
            })
        } else {
            false
        }
    }

    /// Resolve the schema from the registry and update the caller's state.
    async fn resolve_and_update_schema(
        &mut self,
        messages: &[DecodedMessage],
        fq_topic: &str,
        schema_mode: &mut Option<SchemaMode>,
        schema_resolved_successfully: &mut bool,
    ) {
        let stream_msgs: Vec<_> = messages.iter().map(|dm| dm.message.clone()).collect();

        let resolved = match self.resolve_schema_with_retry(&stream_msgs).await {
            Ok(mode) => self.keep_envelope_table(mode, fq_topic).await,
            Err(e) => Err(e),
        };
        match resolved {
            Ok(mode) => {
                let mode_label = match &mode {
                    SchemaMode::Envelope => "envelope",
                    SchemaMode::Registry {
                        schema_id,
                        schema_version,
                        ..
                    } => {
                        debug!(
                            topic = %fq_topic,
                            schema_id,
                            schema_version,
                            "resolved registry schema"
                        );
                        "registry"
                    }
                };
                info!(topic = %fq_topic, mode = mode_label, "schema mode determined");
                *schema_mode = Some(mode);
                *schema_resolved_successfully = true;
            }
            Err(e) => {
                warn!(
                    topic = %fq_topic,
                    error = %e,
                    "schema resolution failed after retries, using envelope for this batch"
                );
                *schema_mode = Some(SchemaMode::Envelope);
            }
        }
    }

    /// A table first written in envelope mode stays in envelope mode.
    ///
    /// Its `payload` column is required, and typed batches do not carry it, so
    /// writing them would fail on every retry and stall the export. This happens when
    /// a topic is bound to a schema after its export started, and the worker restarts
    /// or moves. Typed columns for such a topic need a new table. Parquet-only exports
    /// have no table to check.
    async fn keep_envelope_table(
        &self,
        mode: SchemaMode,
        fq_topic: &str,
    ) -> anyhow::Result<SchemaMode> {
        let (SchemaMode::Registry { .. }, Some(tm)) = (&mode, self.table_manager.as_ref()) else {
            return Ok(mode);
        };
        let table = tm
            .load_table_if_exists(&self.topic_config.namespace, &self.topic_config.table_name)
            .await?;
        let mode = schema::mode_for_table(
            mode,
            table
                .as_ref()
                .map(|t| t.metadata().current_schema().as_ref()),
        );
        if matches!(mode, SchemaMode::Envelope) {
            warn!(
                topic = %fq_topic,
                table = %self.topic_config.table_name,
                "messages carry a schema, but the table was created without one: \
                 exporting raw payloads; use a new table for typed columns"
            );
        }
        Ok(mode)
    }

    /// Resolve schema with exponential backoff retries.
    ///
    /// On transient failures (network blips, broker restarts), this avoids
    /// permanently degrading to envelope mode. Returns Err only after all
    /// retries are exhausted.
    async fn resolve_schema_with_retry(
        &mut self,
        messages: &[danube_core::message::StreamMessage],
    ) -> anyhow::Result<SchemaMode> {
        let fq_topic = self.topic_config.fully_qualified_topic();
        let mut backoff = SCHEMA_RESOLVE_INITIAL_BACKOFF;

        for attempt in 1..=SCHEMA_RESOLVE_MAX_RETRIES {
            match self.schema_resolver.resolve(messages).await {
                Ok(mode) => return Ok(mode),
                Err(e) => {
                    if attempt == SCHEMA_RESOLVE_MAX_RETRIES {
                        return Err(e);
                    }
                    warn!(
                        topic = %fq_topic,
                        attempt,
                        max_retries = SCHEMA_RESOLVE_MAX_RETRIES,
                        backoff_ms = backoff.as_millis() as u64,
                        error = %e,
                        "schema resolution failed, retrying"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, Duration::from_secs(10));
                }
            }
        }

        unreachable!("loop always returns")
    }

    // -----------------------------------------------------------------------
    // Segment polling
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Flush helpers
    // -----------------------------------------------------------------------

    /// Attempt a flush. On failure the buffer is kept and marked so the worker
    /// retries the flush before reading more segments. Returns whether it succeeded.
    async fn try_flush(
        &self,
        buf: &mut BufferState,
        mode: &SchemaMode,
        checkpoint: &mut Checkpoint,
        fq_topic: &str,
    ) -> bool {
        if buf.is_empty() {
            buf.flush_failed = false;
            return true;
        }
        let started = Instant::now();
        match self.flush_buffer(buf, mode, checkpoint).await {
            Ok(()) => {
                metrics::histogram!(LAKEHOUSE_FLUSH_LATENCY_MS.name, "topic" => fq_topic.to_string())
                    .record(started.elapsed().as_secs_f64() * 1000.0);
                buf.reset_counters();
                buf.flush_failed = false;
                true
            }
            Err(e) => {
                record_error(fq_topic, "flush");
                error!(
                    topic = %fq_topic,
                    error = %e,
                    "flush failed, will retry before reading more segments"
                );
                buf.flush_failed = true;
                false
            }
        }
    }

    /// Save the checkpoint file. A failure is logged, not returned: the data is
    /// already committed (and, with a catalog, so is its offset), and the next
    /// successful save catches up.
    async fn save_checkpoint(&self, checkpoint: &Checkpoint, fq_topic: &str) {
        if let Some(offset) = checkpoint.last_offset {
            metrics::gauge!(LAKEHOUSE_LAST_OFFSET.name, "topic" => fq_topic.to_string())
                .set(offset as f64);
        }
        if let Err(e) = self
            .checkpoint_store
            .save(
                &self.storage,
                &self.topic_config.namespace,
                &self.topic_config.topic,
                checkpoint,
            )
            .await
        {
            record_error(fq_topic, "checkpoint");
            warn!(topic = %fq_topic, error = %e, "failed to save checkpoint file");
        }
    }

    /// Records metrics for a successful flush and clears the buffer.
    fn finish_flush(&self, buf: &mut BufferState, fq_topic: &str, rows: usize) {
        let labels = [("topic", fq_topic.to_string())];
        metrics::counter!(LAKEHOUSE_ROWS_COMMITTED_TOTAL.name, &labels).increment(rows as u64);
        metrics::counter!(LAKEHOUSE_PAYLOAD_BYTES_TOTAL.name, &labels).increment(buf.bytes as u64);
        metrics::counter!(LAKEHOUSE_COMMITS_TOTAL.name, &labels).increment(1);
        buf.messages.clear();
    }

    /// Flush the accumulated message buffer to Iceberg data files and update checkpoint.
    ///
    /// The sequence is: **Write Data Files → Commit Iceberg (data + offset) → Save
    /// Checkpoint file**. Everything through `buf.covered_through` is committed.
    async fn flush_buffer(
        &self,
        buf: &mut BufferState,
        mode: &SchemaMode,
        checkpoint: &mut Checkpoint,
    ) -> anyhow::Result<()> {
        let Some(through) = buf.covered_through else {
            return Ok(());
        };
        if buf.messages.is_empty() {
            return Ok(());
        }

        let fq_topic = self.topic_config.fully_qualified_topic();
        let partition_id = self.partition_id;
        let build_batch = |messages: &[DecodedMessage]| {
            let batch = match mode {
                SchemaMode::Envelope => schema::messages_to_envelope_batch(messages),
                SchemaMode::Registry {
                    schema_id,
                    schema,
                    payload_format,
                    ..
                } => {
                    schema::messages_to_registry_batch(messages, schema, payload_format, *schema_id)
                }
            }?;
            schema::append_export_columns(batch, messages, partition_id)
        };

        // Build RecordBatch from buffered messages
        let mut batch = build_batch(&buf.messages)?;
        let target_size = self.compaction.target_parquet_size_mb * 1024 * 1024;

        let Some(tm) = self.table_manager.as_ref() else {
            // Parquet-only mode (`catalog.type == "none"`): write Arrow batch directly to object storage.
            let relative_path = parquet_only_relative_path(
                &self.output_prefix,
                &self.topic_config.namespace,
                // The table name, so every partition of a topic lands in one directory.
                &self.topic_config.table_name,
            );
            write_parquet_only(&self.storage, &relative_path, &batch).await?;

            let num_rows = batch.num_rows();
            checkpoint.advance(through, num_rows);
            self.save_checkpoint(checkpoint, &fq_topic).await;

            info!(
                topic = %fq_topic,
                path = %relative_path,
                rows = num_rows,
                last_offset = through,
                "flushed parquet file (parquet-only mode)"
            );
            self.finish_flush(buf, &fq_topic, num_rows);
            return Ok(());
        };

        // Loaded fresh from the catalog on every flush.
        let mut table = tm
            .get_or_create_partitioned_table(
                &self.topic_config.namespace,
                &self.topic_config.table_name,
                &batch.schema(),
                self.partitioning,
            )
            .await?;

        // Skip offsets another writer already committed (a second node exporting the
        // same topic, or a restarted worker). Narrows duplicates; it is not a fence.
        if let Some(committed) = table_manager::committed_offset(&table, &fq_topic) {
            if committed >= through {
                warn!(
                    topic = %fq_topic,
                    committed,
                    buffered_through = through,
                    "offsets already committed to the iceberg table, dropping buffer"
                );
                checkpoint.last_offset = Some(committed);
                self.save_checkpoint(checkpoint, &fq_topic).await;
                buf.messages.clear();
                buf.cover_through(committed);
                return Ok(());
            }
            if buf.messages.iter().any(|m| m.offset <= committed) {
                warn!(
                    topic = %fq_topic,
                    committed,
                    "part of the buffer is already committed, exporting only newer offsets"
                );
                buf.messages.retain(|m| m.offset > committed);
                if buf.messages.is_empty() {
                    // Everything after `committed` up to `through` is missing from the
                    // segments (a corrupt tail or a clamped end): nothing to write.
                    checkpoint.last_offset = Some(through);
                    self.save_checkpoint(checkpoint, &fq_topic).await;
                    buf.cover_through(through);
                    return Ok(());
                }
                batch = build_batch(&buf.messages)?;
            }
        }
        let num_rows = batch.num_rows();

        // Check and apply schema evolution if new fields are detected.
        match tm.evolve_schema(&table, &batch.schema()).await {
            Ok(Some(updated_table)) => {
                table = updated_table;
            }
            Ok(None) => {}
            Err(e) => {
                warn!(
                    topic = %fq_topic,
                    error = %e,
                    "schema evolution failed or incompatible change detected, data file will \
                     still be committed with current Iceberg table schema"
                );
            }
        }

        // Re-project the batch to the Iceberg table's Arrow schema (field IDs,
        // column order, Large* types). See `project_to_schema`.
        let iceberg_schema = table.metadata().current_schema();
        let iceberg_arrow_schema: arrow_schema::Schema = iceberg_schema
            .as_ref()
            .try_into()
            .map_err(|e| anyhow::anyhow!("failed to convert Iceberg schema to Arrow: {}", e))?;

        let batch = project_to_schema(&batch, std::sync::Arc::new(iceberg_arrow_schema))?;

        // Write data files through iceberg's writer pipeline.
        // This produces Parquet files with full column-level statistics.
        let data_files = writer::write_data_files(&table, batch, target_size).await?;

        // Commit data files and the exported offset in one snapshot.
        // If this fails, nothing advances and the buffer is retried.
        tm.commit_data_files(&table, data_files, &fq_topic, through)
            .await?;

        // Save the checkpoint file last, only after data is safely committed.
        checkpoint.advance(through, num_rows);
        self.save_checkpoint(checkpoint, &fq_topic).await;

        info!(
            topic = %fq_topic,
            rows = num_rows,
            last_offset = through,
            "flushed to iceberg"
        );

        self.finish_flush(buf, &fq_topic, num_rows);
        Ok(())
    }
}

#[cfg(test)]
mod buffer_tests {
    use super::*;
    use danube_core::message::{MessageID, StreamMessage};
    use std::collections::HashMap;

    fn msg(offset: u64) -> DecodedMessage {
        DecodedMessage {
            offset,
            message: StreamMessage {
                request_id: 0,
                msg_id: MessageID {
                    producer_id: 0,
                    topic_name: "/default/t".to_string(),
                    broker_addr: String::new(),
                    topic_offset: offset,
                },
                payload: vec![0u8; 10].into(),
                publish_time: 0,
                producer_name: String::new(),
                subscription_name: None,
                attributes: HashMap::new(),
                schema_id: None,
                schema_version: None,
                routing_key: None,
                delivery_count: 0,
            },
        }
    }

    #[test]
    fn drop_covered_removes_already_covered_offsets() {
        let mut msgs: Vec<_> = (0..10).map(msg).collect();
        drop_covered(&mut msgs, None);
        assert_eq!(msgs.len(), 10);
        drop_covered(&mut msgs, Some(4));
        assert_eq!(msgs.first().map(|m| m.offset), Some(5));
        assert_eq!(msgs.len(), 5);
    }

    #[test]
    fn re_polled_segment_is_not_buffered_twice() {
        let mut buf = BufferState::new(None, None);
        // First poll: segment 0..=9.
        let mut first: Vec<_> = (0..10).map(msg).collect();
        drop_covered(&mut first, buf.covered_through);
        buf.extend(first, 100);
        buf.cover_through(9);
        // A later poll returns the same segment again before any flush.
        let mut again: Vec<_> = (0..10).map(msg).collect();
        drop_covered(&mut again, buf.covered_through);
        assert!(again.is_empty());
        assert_eq!(buf.messages.len(), 10);
    }

    #[test]
    fn budget_tracks_buffers_and_triggers_early_flush() {
        let budget = MemoryBudget::new(25);
        let mut a = BufferState::new(None, Some(budget.clone()));
        let mut b = BufferState::new(None, Some(budget.clone()));
        let long = Duration::from_secs(3600);

        a.extend(vec![msg(0)], 10);
        assert!(!a.should_flush(1 << 20, long));
        b.extend(vec![msg(0)], 20);
        assert_eq!(budget.used(), 30);
        assert!(a.should_flush(1 << 20, long));
        assert!(b.should_flush(1 << 20, long));

        a.messages.clear();
        a.reset_counters();
        assert_eq!(budget.used(), 20);
        drop(b);
        assert_eq!(budget.used(), 0);
    }
}

/// Re-projects `batch` onto the table's Arrow schema, matching columns by name.
///
/// iceberg-rust's ParquetWriter matches columns by Iceberg field ID (stored in
/// Arrow field metadata), which our decoded batches lack, so the batch is rebuilt
/// with the table's schema. Matching by name (not position) keeps older tables
/// working when columns were appended by schema evolution in a different order.
/// Table columns missing from the batch are filled with nulls (they must be
/// optional), and types are cast where they differ (Iceberg maps strings and
/// binaries to the Large variants).
pub(crate) fn project_to_schema(
    batch: &arrow_array::RecordBatch,
    target_schema: Arc<arrow_schema::Schema>,
) -> anyhow::Result<arrow_array::RecordBatch> {
    let mut columns = Vec::with_capacity(target_schema.fields().len());
    for target_field in target_schema.fields() {
        let column = match batch.column_by_name(target_field.name()) {
            Some(source_col) if source_col.data_type() == target_field.data_type() => {
                source_col.clone()
            }
            Some(source_col) => arrow_cast::cast::cast(source_col, target_field.data_type())
                .map_err(|e| {
                    anyhow::anyhow!(
                        "failed to cast column '{}' from {:?} to {:?}: {}",
                        target_field.name(),
                        source_col.data_type(),
                        target_field.data_type(),
                        e
                    )
                })?,
            None if target_field.is_nullable() => {
                arrow_array::new_null_array(target_field.data_type(), batch.num_rows())
            }
            None => anyhow::bail!(
                "table column '{}' is required but missing from the exported batch",
                target_field.name()
            ),
        };
        columns.push(column);
    }
    arrow_array::RecordBatch::try_new(target_schema, columns)
        .map_err(|e| anyhow::anyhow!("failed to re-project batch with Iceberg field IDs: {}", e))
}

pub(crate) fn parquet_only_relative_path(
    output_prefix: &str,
    namespace: &str,
    table: &str,
) -> String {
    let date_partition = chrono::Utc::now().format("%Y-%m-%d");
    let clean_prefix = output_prefix.trim_matches('/');
    let clean_topic = table.trim_start_matches('/');
    if clean_prefix.is_empty() {
        format!(
            "{}/{}/date={}/part-{}.parquet",
            namespace,
            clean_topic,
            date_partition,
            uuid::Uuid::new_v4()
        )
    } else {
        format!(
            "{}/{}/{}/date={}/part-{}.parquet",
            clean_prefix,
            namespace,
            clean_topic,
            date_partition,
            uuid::Uuid::new_v4()
        )
    }
}

pub(crate) async fn write_parquet_only(
    storage: &StorageHandle,
    relative_path: &str,
    batch: &arrow_array::RecordBatch,
) -> anyhow::Result<()> {
    use object_store::buffered::BufWriter;
    use parquet::arrow::AsyncArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;

    let obj_path = storage.path(relative_path);
    // Streams the file: BufWriter switches to a multipart upload past its buffer.
    let writer = BufWriter::new(Arc::clone(&storage.store), obj_path);
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut arrow_writer = AsyncArrowWriter::try_new(writer, batch.schema(), Some(props))?;
    arrow_writer.write(batch).await?;
    arrow_writer.close().await?;
    Ok(())
}

#[cfg(test)]
mod parquet_only_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use object_store::ObjectStoreExt;

    #[tokio::test]
    async fn writes_parquet_directly_in_parquet_only_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = crate::config::StorageConfig {
            backend: "fs".to_string(),
            root: tmp.path().to_string_lossy().into_owned(),
            output_prefix: "warehouse".to_string(),
            options: std::collections::HashMap::new(),
        };
        let storage = Arc::new(crate::storage::build_storage(&cfg).unwrap());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("msg", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let rel = parquet_only_relative_path(&cfg.output_prefix, "default", "events");
        write_parquet_only(&storage, &rel, &batch).await.unwrap();

        let meta = storage.store.head(&storage.path(&rel)).await.unwrap();
        assert!(meta.size > 0);
    }
}

#[cfg(test)]
mod flush_tests {
    use super::*;
    use crate::config::StorageConfig;
    use danube_core::message::{MessageID, StreamMessage};
    use iceberg::io::MemoryStorageFactory;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::CatalogBuilder;
    use std::collections::HashMap;

    fn msg(offset: u64) -> DecodedMessage {
        DecodedMessage {
            offset,
            message: StreamMessage {
                request_id: 0,
                msg_id: MessageID {
                    producer_id: 0,
                    topic_name: "/default/events".to_string(),
                    broker_addr: String::new(),
                    topic_offset: offset,
                },
                payload: format!("m{offset}").into_bytes().into(),
                publish_time: 1_720_000_000_000,
                producer_name: "p".to_string(),
                subscription_name: None,
                attributes: HashMap::new(),
                schema_id: None,
                schema_version: None,
                routing_key: None,
                delivery_count: 0,
            },
        }
    }

    async fn worker(dir: &std::path::Path) -> TopicWorker {
        let catalog: Arc<dyn iceberg::Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(MemoryStorageFactory))
                .load(
                    "c",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "/tmp/flush_tests_warehouse".to_string(),
                    )]),
                )
                .await
                .unwrap(),
        );
        let storage = Arc::new(
            crate::storage::build_storage(&StorageConfig {
                backend: "fs".into(),
                root: dir.to_string_lossy().into_owned(),
                output_prefix: "iceberg".into(),
                options: HashMap::new(),
            })
            .unwrap(),
        );
        let client = DanubeClient::builder()
            .service_url("http://127.0.0.1:1")
            .build()
            .await
            .unwrap();
        TopicWorker::new(
            TopicConfig {
                namespace: "default".into(),
                topic: "events".into(),
                table_name: "events".into(),
                compaction: None,
                partition: None,
            },
            CompactionConfig::default(),
            storage,
            "iceberg".into(),
            client,
            30,
            Some(catalog),
        )
    }

    /// A buffer whose remaining offsets are all already committed, while the
    /// segments it covers end later (a corrupt tail), commits nothing and just
    /// advances the checkpoint.
    #[tokio::test]
    async fn fully_committed_buffer_with_gap_commits_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let w = worker(dir.path()).await;
        let mut checkpoint = Checkpoint::new("/default/events");

        // First flush commits offsets 0..=3.
        let mut buf = BufferState::new(None, None);
        buf.messages = (0..4).map(msg).collect();
        buf.cover_through(3);
        w.flush_buffer(&mut buf, &SchemaMode::Envelope, &mut checkpoint)
            .await
            .unwrap();
        let tm = w.table_manager.as_ref().unwrap();
        let table = tm
            .load_table_if_exists("default", "events")
            .await
            .unwrap()
            .unwrap();
        let snapshots = table.metadata().snapshots().count();
        assert_eq!(
            table_manager::committed_offset(&table, "/default/events"),
            Some(3)
        );

        // Second buffer: offsets 2..=3 again, segment ends at 9 (4..=9 unreadable).
        let mut buf = BufferState::new(None, None);
        buf.messages = (2..4).map(msg).collect();
        buf.cover_through(9);
        w.flush_buffer(&mut buf, &SchemaMode::Envelope, &mut checkpoint)
            .await
            .unwrap();

        let table = tm
            .load_table_if_exists("default", "events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            table.metadata().snapshots().count(),
            snapshots,
            "no empty commit"
        );
        assert_eq!(checkpoint.last_offset, Some(9));
        assert!(buf.messages.is_empty());
    }

    /// An offset recovered from the snapshot is written back to the checkpoint
    /// file, so `lakehouse status` (which reads the file) is current.
    #[tokio::test]
    async fn snapshot_recovery_writes_the_checkpoint_file() {
        let dir = tempfile::tempdir().unwrap();
        let w = worker(dir.path()).await;
        let mut checkpoint = Checkpoint::new("/default/events");
        let mut buf = BufferState::new(None, None);
        buf.messages = (0..5).map(msg).collect();
        buf.cover_through(4);
        w.flush_buffer(&mut buf, &SchemaMode::Envelope, &mut checkpoint)
            .await
            .unwrap();

        // Lose the checkpoint file (crash between commit and checkpoint write).
        let file = dir.path().join("iceberg/checkpoints/default/events.json");
        std::fs::remove_file(&file).unwrap();

        let (_tx, mut rx) = watch::channel(false);
        let recovered = w
            .load_start_checkpoint("/default/events", &mut rx)
            .await
            .unwrap();
        assert_eq!(recovered.last_offset, Some(4));
        let on_disk: Checkpoint = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        assert_eq!(on_disk.last_offset, Some(4));
    }
}
