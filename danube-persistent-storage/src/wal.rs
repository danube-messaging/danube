use bincode;
use danube_core::message::StreamMessage;
use danube_core::storage::{PersistentStorageError, TopicStream};
// serde_json no longer used for checkpoints; using bincode for compactness
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
// use tokio::io::AsyncReadExt; // no longer needed here; file IO for persisted reads moved to uploader
use tokio::sync::{broadcast, mpsc, oneshot, Mutex};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tracing::{info, warn};

// Submodules for writer and reader paths
mod cache;
pub mod deleter;
mod stateful_reader;
mod streaming_reader;
mod writer;
use cache::Cache;
use writer::{LogCommand, WriterInit, WriterResume};

pub use writer::{RotationEvent, WalSyncMode};

use crate::checkpoint::{CheckPoint, CheckpointStore, WalCheckpoint};

/// Write-Ahead Log (WAL) with:
/// - In-memory ordered replay cache
/// - CRC32-protected frames `[u64 offset][u32 len][u32 crc][bytes]`
/// - Batched writes with periodic buffer flush
/// - Optional rotation by size/time and durable checkpoints
/// - Replay from file + cache and live tail via broadcast channel
///
/// Cloning `Wal` is cheap; all state is held in `Arc<WalInner>`.
#[derive(Debug, Clone)]
pub struct Wal {
    inner: Arc<WalInner>,
}

#[derive(Debug)]
pub(crate) struct WalInner {
    next_offset: AtomicU64,
    tx: broadcast::Sender<(u64, StreamMessage)>,
    // In-memory ordered cache for replay (offset -> message)
    cache: Mutex<Cache>,
    cache_capacity: usize,
    flush_interval_ms: u64,
    flush_max_batch_bytes: usize,
    // Rotation state
    rotate_max_bytes: Option<u64>,
    rotate_max_seconds: Option<u64>,
    sync_mode: WalSyncMode,
    // Checkpoint path
    checkpoint_path: Option<PathBuf>,
    // Optional per-topic checkpoint store (cache + atomic persistence)
    ckpt_store: Option<Arc<CheckpointStore>>,
    // Background writer command channel (hot path enqueues; background task performs IO)
    cmd_tx: mpsc::Sender<LogCommand>,
}

#[derive(Debug, Clone, Default)]
pub struct WalConfig {
    /// Root directory for the WAL. When `None`, the WAL operates in memory-only mode
    /// (no file durability and no checkpoint files).
    ///
    /// Default: `None` (in-memory only)
    pub dir: Option<PathBuf>,

    /// Base file name for the active WAL when rotation is disabled. Combined with `dir`
    /// to form `<dir>/<file_name>`. Ignored for rotated files (which use `wal.<seq>.log`).
    ///
    /// Default when `None`: `"wal.log"`
    pub file_name: Option<String>,

    /// Maximum number of recent messages to retain in the in-memory replay cache.
    /// The cache is ordered by offset and older entries are evicted first when capacity
    /// is exceeded.
    ///
    /// Default when `None`: `1024` messages
    pub cache_capacity: Option<usize>,

    /// Maximum time between write-buffer flushes (ms) for the background writer.
    ///
    /// A flush is triggered if either this interval elapses or
    /// `flush_max_batch_bytes` is reached, whichever comes first.
    ///
    /// Default when `None`: `5_000` ms (5 s)
    pub flush_interval_ms: Option<u64>,

    /// Maximum buffered bytes in the writer before forcing a flush. This bounds write latency
    /// and memory usage for the write buffer.
    ///
    /// Default when `None`: `10 * 1024 * 1024` bytes (10 MiB)
    pub flush_max_batch_bytes: Option<usize>,

    /// Size-based rotation threshold in bytes. When set, the writer rotates to a new
    /// `wal.<seq>.log` file after at least this many bytes have been written to the current file.
    ///
    /// Default when `None`: rotation by size is disabled
    pub rotate_max_bytes: Option<u64>,

    /// Time-based rotation threshold in seconds.
    ///
    /// When set, the writer checks this threshold before each write and rotates to a
    /// new `wal.<seq>.log` on the next write after the current file has been open
    /// longer than this duration, even if the size threshold hasn't been reached.
    ///
    /// Default when `None`: rotation by time is disabled
    pub rotate_max_seconds: Option<u64>,

    /// Group-commit durability mode for `Wal::append` and `Wal::append_batch`.
    ///
    /// Default when `None`: `WalSyncMode::OsCacheFlush` if `dir` is set, else `WalSyncMode::Async`.
    pub sync_mode: Option<WalSyncMode>,
}

impl WalConfig {
    /// Resolve full path to the active WAL file (e.g., `<dir>/<file_name>`), if a directory is configured.
    pub(crate) fn wal_file_path(&self) -> Option<PathBuf> {
        let dir = self.dir.as_ref()?;
        let name = self
            .file_name
            .clone()
            .unwrap_or_else(|| "wal.log".to_string());
        Some(dir.join(name))
    }

    /// Return the configured WAL directory, if any.
    fn wal_dir(&self) -> Option<PathBuf> {
        self.dir.clone()
    }
}

// WalCheckpoint moved to crate::checkpoint

impl Default for Wal {
    fn default() -> Self {
        let (tx, _rx) = broadcast::channel(256);
        let (cmd_tx, cmd_rx) = mpsc::channel(4096);
        let wal = Self {
            inner: Arc::new(WalInner {
                next_offset: AtomicU64::new(0),
                tx,
                cache: Mutex::new(Cache::new()),
                cache_capacity: 1024,
                flush_interval_ms: 5_000, // 5s default flush interval
                flush_max_batch_bytes: 10 * 1024 * 1024, // 10 MiB default batch
                rotate_max_bytes: None,
                rotate_max_seconds: None,
                sync_mode: WalSyncMode::Async,
                checkpoint_path: None,
                ckpt_store: None,
                cmd_tx,
            }),
        };
        // Spawn background writer task
        let init = WriterInit {
            wal_path: None,
            checkpoint_path: None,
            flush_interval_ms: wal.inner.flush_interval_ms,
            flush_max_batch_bytes: wal.inner.flush_max_batch_bytes,
            rotate_max_bytes: wal.inner.rotate_max_bytes,
            rotate_max_seconds: wal.inner.rotate_max_seconds,
            sync_mode: WalSyncMode::Async,
            ckpt_store: None,
            rotation_tx: None,
            resume: None,
        };
        tokio::spawn(async move {
            writer::run(init, cmd_rx).await;
        });
        wal
    }
}

impl Wal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a WAL using an optional file for durability.
    ///
    /// Behavior
    /// - If `cfg.dir` is set, ensures the directory exists and prepares the active file path.
    /// - Spawns a background writer task (`writer::run`) that owns I/O state and services `LogCommand`s.
    /// - Initializes in-memory cache and broadcast channel for live tailing.
    /// - If `initial_offset` is provided, starts offset counter from that value (used for topic moves).
    ///
    /// Returns
    /// - `Ok((Wal, rotation_rx))` — the WAL ready for `append()` / `tail_reader()`,
    ///   plus an unbounded receiver of [`RotationEvent`]s. Each event fires when the
    ///   WAL writer rotates the active file, carrying the offset range of the sealed
    ///   file. Callers that don't need rotation events can simply drop the receiver.
    pub async fn with_config_with_store(
        cfg: WalConfig,
        ckpt_store: Option<Arc<CheckpointStore>>,
        initial_offset: Option<u64>,
    ) -> Result<(Self, mpsc::UnboundedReceiver<RotationEvent>), PersistentStorageError> {
        let (tx, _rx) = broadcast::channel(256);
        let (cmd_tx, cmd_rx) = mpsc::channel(4096);
        // Build optional file and wal_path without moving the Option twice
        let wal_path_opt = if let Some(path) = cfg.wal_file_path() {
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await.map_err(|e| {
                    PersistentStorageError::Io(format!("create wal dir failed: {}", e))
                })?;
            }
            info!(
                target = "wal",
                wal_file = %path.display(),
                "initialized WAL file"
            );
            tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .await
                .map_err(|e| {
                    PersistentStorageError::Io(format!(
                        "open wal file during startup validation failed: {}",
                        e
                    ))
                })?;
            Some(path)
        } else {
            warn!(
                target = "wal",
                "WAL configured without a directory: operating in memory-only mode (no durability)"
            );
            None
        };

        let capacity = cfg.cache_capacity.unwrap_or(1024);
        let flush_interval_ms = cfg.flush_interval_ms.unwrap_or(5_000); // 5s default
        let flush_max_batch_bytes = cfg.flush_max_batch_bytes.unwrap_or(10 * 1024 * 1024); // 10 MiB default
        let rotate_max_bytes = cfg.rotate_max_bytes;
        let rotate_max_seconds = cfg.rotate_max_seconds;
        let sync_mode = cfg.sync_mode.unwrap_or_else(|| {
            if wal_path_opt.is_some() {
                WalSyncMode::OsCacheFlush
            } else {
                WalSyncMode::Async
            }
        });
        let checkpoint_path = cfg.wal_dir().map(|mut d| {
            d.push("wal.ckpt");
            d
        });
        let mut ckpt_store = ckpt_store;
        if ckpt_store.is_none() {
            if let Some(wal_ckpt_path) = checkpoint_path.clone() {
                let store = Arc::new(CheckpointStore::new(wal_ckpt_path.clone()));
                if let Err(e) = store.load_from_disk().await {
                    warn!(
                        target = "wal",
                        path = %wal_ckpt_path.display(),
                        error = %e,
                        "failed to preload wal checkpoint store"
                    );
                }
                ckpt_store = Some(store);
            }
        }

        // Determine starting offset:
        // - `initial_offset` given: recovery chose it (sealed handoff, Valkey replay,
        //   durable segments); start a fresh local WAL there.
        // - otherwise resume the local WAL found on disk (normal restart), or start at 0.
        let resume = match (initial_offset, wal_path_opt.as_ref()) {
            (None, Some(default_path)) => {
                let ckpt = match ckpt_store.as_ref() {
                    Some(store) => store.get_wal().await,
                    None => None,
                };
                resume_local_wal(default_path, ckpt.as_ref()).await?
            }
            _ => None,
        };
        let start_offset = match (&resume, initial_offset) {
            (_, Some(off)) => off,
            (Some(r), None) => r.last_offset + 1,
            (None, None) => 0,
        };
        if let Some(r) = &resume {
            info!(
                target = "wal",
                wal_file = %r.path.display(),
                file_seq = r.file_seq,
                next_offset = start_offset,
                "resuming local WAL after restart"
            );
        }

        // Log effective configuration for visibility
        if let Some(dir) = cfg.wal_dir() {
            info!(
                target = "wal",
                wal_dir = %dir.display(),
                cache_capacity = capacity,
                flush_interval_ms,
                flush_max_batch_bytes,
                rotate_max_bytes = rotate_max_bytes.unwrap_or(0),
                rotate_max_seconds = rotate_max_seconds.unwrap_or(0),
                checkpoint = %checkpoint_path.as_ref().map(|p| p.display().to_string()).unwrap_or_else(|| "<none>".to_string()),
                initial_offset = start_offset,
                "WAL configuration applied"
            );
        } else {
            info!(
                target = "wal",
                cache_capacity = capacity,
                flush_interval_ms,
                flush_max_batch_bytes,
                initial_offset = start_offset,
                "WAL configuration applied (no dir)"
            );
        }

        let (rotation_tx, rotation_rx) = mpsc::unbounded_channel();

        let wal = Self {
            inner: Arc::new(WalInner {
                next_offset: AtomicU64::new(start_offset),
                tx,
                cache: Mutex::new(Cache::new()),
                cache_capacity: capacity,
                flush_interval_ms,
                flush_max_batch_bytes,
                rotate_max_bytes,
                rotate_max_seconds,
                sync_mode,
                checkpoint_path,
                ckpt_store: ckpt_store.clone(),
                cmd_tx,
            }),
        };
        // Spawn background writer task
        let init = WriterInit {
            wal_path: wal_path_opt,
            checkpoint_path: wal.inner.checkpoint_path.clone(),
            flush_interval_ms,
            flush_max_batch_bytes,
            rotate_max_bytes,
            rotate_max_seconds,
            sync_mode,
            ckpt_store,
            rotation_tx: Some(rotation_tx),
            resume,
        };
        tokio::spawn(async move {
            writer::run(init, cmd_rx).await;
        });
        Ok((wal, rotation_rx))
    }

    /// Backward-compatible helper that constructs a WAL without passing a CheckpointStore.
    pub async fn with_config(cfg: WalConfig) -> Result<Self, PersistentStorageError> {
        let (wal, _rotation_rx) = Self::with_config_with_store(cfg, None, None).await?;
        Ok(wal)
    }

    /// Append a message and return the assigned offset.
    ///
    /// What happens
    /// - Atomically assigns the next offset and inserts the message into the in-memory cache (evicting if needed).
    /// - Enqueues a `LogCommand::Write { offset, bytes }` to the background writer (non-blocking hot path).
    /// - Broadcasts `(offset, message)` to live tailing readers.
    ///
    /// Durability
    /// - The background writer batches frames and flushes buffered writes periodically; rotation/checkpointing handled there.
    /// - On-disk frame layout: `[u64 offset][u32 len][u32 crc][bytes]` with CRC32 over `bytes`.
    pub async fn append(&self, msg: &StreamMessage) -> Result<u64, PersistentStorageError> {
        let permit =
            self.inner.cmd_tx.reserve().await.map_err(|_| {
                PersistentStorageError::Other("wal writer channel closed".to_string())
            })?;

        let offset = self.inner.next_offset.fetch_add(1, Ordering::AcqRel);
        // Clone and stamp the message with its assigned offset so all downstream paths
        // (cache, disk, broadcast) see the correct topic_offset without rewriting later.
        let mut stamped = msg.clone();
        stamped.msg_id.topic_offset = offset;
        // Serialize the stamped message for durability and enqueue to background writer
        let bytes = bincode::serde::encode_to_vec(&stamped, bincode::config::standard())
            .map_err(|e| PersistentStorageError::Io(format!("bincode serialize failed: {}", e)))?;

        let needs_ack =
            self.inner.checkpoint_path.is_some() && self.inner.sync_mode != WalSyncMode::Async;

        if needs_ack {
            let (ack_tx, ack_rx) = oneshot::channel();
            permit.send(LogCommand::Write {
                offset,
                bytes,
                ack_tx: Some(ack_tx),
            });
            let result = ack_rx
                .await
                .map_err(|_| PersistentStorageError::Wal("wal writer dropped write ack".into()))?;
            Self::writer_control_result("write", result)?;
        } else {
            permit.send(LogCommand::Write {
                offset,
                bytes,
                ack_tx: None,
            });
        }

        // Notify tailing readers only if active subscribers exist
        if self.inner.tx.receiver_count() > 0 {
            let _ = self.inner.tx.send((offset, stamped.clone()));
        }

        // Update in-memory cache with single lock, moving stamped directly without cloning
        {
            let mut cache = self.inner.cache.lock().await;
            cache.insert(offset, stamped);
            cache.evict_to(self.inner.cache_capacity);
        }

        Ok(offset)
    }

    /// Append a batch of messages atomically and return (first_offset, last_offset).
    ///
    /// Optimized for replication ingestion: collapses per-message overhead into a single
    /// batch operation.
    ///
    /// What happens
    /// - **One** atomic offset bump for the entire batch (`fetch_add(count)`).
    /// - Pre-serializes and frames all messages into a single contiguous buffer.
    /// - **One** `LogCommand::WriteBatch` sent to the background writer (pre-encoded frames).
    /// - **One** cache lock acquisition for bulk insert.
    /// - **No** per-message broadcast — replicated topics rely on heartbeat lag detection
    ///   for consumer dispatch, not live broadcast.
    ///
    /// Returns `(first_offset, last_offset)` of the written batch.
    pub async fn append_batch(
        &self,
        messages: &[StreamMessage],
    ) -> Result<(u64, u64), PersistentStorageError> {
        if messages.is_empty() {
            return Err(PersistentStorageError::Other("empty batch".into()));
        }

        let count = messages.len() as u64;

        // 1. ONE atomic offset bump for entire batch
        let first_offset = self.inner.next_offset.fetch_add(count, Ordering::AcqRel);
        let last_offset = first_offset + count - 1;

        // 2. Pre-serialize + frame ALL messages into one buffer
        let mut frames_buf = Vec::new();
        let mut stamped_msgs = Vec::with_capacity(messages.len());
        for (i, msg) in messages.iter().enumerate() {
            let offset = first_offset + i as u64;
            let mut stamped = msg.clone();
            stamped.msg_id.topic_offset = offset;
            let bytes = bincode::serde::encode_to_vec(&stamped, bincode::config::standard())
                .map_err(|e| {
                    PersistentStorageError::Io(format!("bincode serialize failed: {}", e))
                })?;
            crate::frames::append_encoded_frame(&mut frames_buf, offset, &bytes);
            stamped_msgs.push((offset, stamped));
        }

        // 3. ONE channel send — pre-encoded frames go directly to background writer
        let needs_ack =
            self.inner.checkpoint_path.is_some() && self.inner.sync_mode != WalSyncMode::Async;
        if needs_ack {
            let (ack_tx, ack_rx) = oneshot::channel();
            self.inner
                .cmd_tx
                .send(LogCommand::WriteBatch {
                    first_offset,
                    last_offset,
                    frames: frames_buf,
                    ack_tx: Some(ack_tx),
                })
                .await
                .map_err(|_| {
                    PersistentStorageError::Other("wal writer channel closed".to_string())
                })?;
            let result = ack_rx.await.map_err(|_| {
                PersistentStorageError::Wal("wal writer dropped write_batch ack".into())
            })?;
            Self::writer_control_result("write_batch", result)?;
        } else {
            self.inner
                .cmd_tx
                .send(LogCommand::WriteBatch {
                    first_offset,
                    last_offset,
                    frames: frames_buf,
                    ack_tx: None,
                })
                .await
                .map_err(|_| {
                    PersistentStorageError::Other("wal writer channel closed".to_string())
                })?;
        }

        // 4. ONE cache lock — bulk insert all messages + broadcast
        {
            let mut cache = self.inner.cache.lock().await;
            for (offset, msg) in stamped_msgs {
                cache.insert(offset, msg);
            }
            cache.evict_to(self.inner.cache_capacity);

            // 5. Broadcast to live tailing readers only if active subscribers exist
            if self.inner.tx.receiver_count() > 0 {
                for offset in first_offset..=last_offset {
                    if let Some((off, msg)) = cache.get(offset) {
                        let _ = self.inner.tx.send((off, msg));
                    }
                }
            }
        }

        Ok((first_offset, last_offset))
    }

    /// Create a reader stream starting from a given offset.
    ///
    /// Replay semantics
    /// - Replays any persisted (file) and cached messages with offsets `>= from_offset` (already ordered, no dedupe needed).
    /// - Then switches to live tail using the internal broadcast channel.
    ///
    /// Implementation note
    /// - This is a thin wrapper that snapshots inputs and delegates to `wal/reader.rs::build_tail_stream`.
    pub async fn tail_reader(
        &self,
        from_offset: u64,
        live: bool,
    ) -> Result<TopicStream, PersistentStorageError> {
        // Fast path: explicit live-tail request ("from now").
        if live {
            let rx = self.inner.tx.subscribe();
            let live_stream = BroadcastStream::new(rx).map(|item| match item {
                Ok((_off, msg)) => Ok(msg),
                Err(e) => Err(PersistentStorageError::Other(format!(
                    "broadcast error: {}",
                    e
                ))),
            });
            return Ok(Box::pin(live_stream));
        }

        // Use the WAL-only StatefulReader to coordinate Files → Cache → Live dynamically.
        let checkpoint_opt = self.read_wal_checkpoint().await?;
        let reader =
            stateful_reader::StatefulReader::new(self.inner.clone(), checkpoint_opt, from_offset)
                .await?;
        Ok(Box::pin(reader))
    }

    /// Set topic name for writer metrics labeling. Best-effort.
    pub async fn set_topic_for_metrics(&self, topic: String) {
        let _ = self.inner.cmd_tx.send(LogCommand::SetTopic(topic)).await;
    }

    /// Snapshot cached messages with offsets `>= after_offset`.
    ///
    /// Returns
    /// - `(items, watermark)` where `items` are `(offset, message)` pairs and `watermark` is the highest offset seen.
    pub async fn read_cached_since(
        &self,
        after_offset: u64,
    ) -> Result<(Vec<(u64, StreamMessage)>, u64), PersistentStorageError> {
        let cache = self.inner.cache.lock().await;
        let mut items = Vec::new();
        let mut watermark = after_offset;
        for (off, msg) in cache.range_from(after_offset) {
            items.push((off, msg));
            if off > watermark {
                watermark = off;
            }
        }
        Ok((items, watermark))
    }

    pub async fn earliest_cached_offset(&self) -> Option<u64> {
        let cache = self.inner.cache.lock().await;
        cache.first_offset()
    }

    /// Read the current WAL checkpoint from disk if available.
    pub async fn read_wal_checkpoint(
        &self,
    ) -> Result<Option<WalCheckpoint>, PersistentStorageError> {
        if let Some(store) = &self.inner.ckpt_store {
            return Ok(store.get_wal().await);
        }
        let ckpt_path = match &self.inner.checkpoint_path {
            Some(p) => p.clone(),
            None => return Ok(None),
        };
        CheckPoint::read_wal_from_path(&ckpt_path).await
    }

    /// Return the latest in-memory WAL checkpoint if available (writer-updated), avoiding disk I/O.
    pub async fn current_wal_checkpoint(&self) -> Option<WalCheckpoint> {
        match &self.inner.ckpt_store {
            Some(store) => store.get_wal().await,
            None => None,
        }
    }

    fn writer_control_send_error(command: &str) -> PersistentStorageError {
        PersistentStorageError::Wal(format!("wal writer channel closed before {}", command))
    }

    fn writer_control_ack_error(command: &str) -> PersistentStorageError {
        PersistentStorageError::Wal(format!("wal writer dropped {} acknowledgement", command))
    }

    fn writer_control_result(
        command: &str,
        result: Result<(), String>,
    ) -> Result<(), PersistentStorageError> {
        result.map_err(|e| PersistentStorageError::Wal(format!("wal {} failed: {}", command, e)))
    }

    /// Clone the background writer command sender (used by Deleter to coordinate checkpoint pruning).
    pub(crate) fn writer_cmd_tx(&self) -> mpsc::Sender<LogCommand> {
        self.inner.cmd_tx.clone()
    }

    /// Trigger a writer flush and wait for the writer to acknowledge the result.
    pub async fn flush(&self) -> Result<(), PersistentStorageError> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(LogCommand::Flush(tx))
            .await
            .map_err(|_| Self::writer_control_send_error("flush"))?;
        let result = rx
            .await
            .map_err(|_| Self::writer_control_ack_error("flush"))?;
        Self::writer_control_result("flush", result)
    }

    /// Force the active WAL file to rotate so it can be treated as an immutable segment.
    pub async fn rotate(&self) -> Result<(), PersistentStorageError> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(LogCommand::Rotate(tx))
            .await
            .map_err(|_| Self::writer_control_send_error("rotate"))?;
        let result = rx
            .await
            .map_err(|_| Self::writer_control_ack_error("rotate"))?;
        Self::writer_control_result("rotate", result)
    }

    /// Return the next offset that will be assigned on append (i.e., current tip + 1).
    pub fn current_offset(&self) -> u64 {
        self.inner.next_offset.load(Ordering::Acquire)
    }

    /// Return the highest offset already accepted by the local WAL.
    ///
    /// In export-later modes this reflects local WAL progress, not the highest
    /// durable segment export boundary.
    pub fn last_committed_offset(&self) -> u64 {
        self.current_offset().saturating_sub(1)
    }

    /// Graceful shutdown: flush pending buffered data and stop the background writer task.
    pub async fn shutdown(&self) -> Result<(), PersistentStorageError> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(LogCommand::Shutdown(tx))
            .await
            .map_err(|_| Self::writer_control_send_error("shutdown"))?;
        let result = rx
            .await
            .map_err(|_| Self::writer_control_ack_error("shutdown"))?;
        Self::writer_control_result("shutdown", result)
    }
}

// Unit tests for WAL submodules
#[cfg(test)]
mod cache_test;
#[cfg(test)]
mod deleter_test;
#[cfg(test)]
mod streaming_reader_test;
#[cfg(test)]
mod writer_test;

/// Recover the active WAL file left by a previous run.
///
/// The active file is the one named in the checkpoint, or `default_path` when there
/// is no checkpoint yet. Its frames are scanned to find the last offset actually on
/// disk: the checkpoint is written after each flush, so a crash in between can leave
/// it one batch behind. A torn trailing frame (crash mid-write) is cut off so new
/// frames are appended on a clean boundary; it was never acknowledged.
///
/// Returns `None` when there is nothing to resume (no checkpoint and no frames).
async fn resume_local_wal(
    default_path: &std::path::Path,
    ckpt: Option<&WalCheckpoint>,
) -> Result<Option<WriterResume>, PersistentStorageError> {
    let path = ckpt
        .map(|c| PathBuf::from(&c.file_path))
        .filter(|p| !p.as_os_str().is_empty() && p.exists())
        .unwrap_or_else(|| default_path.to_path_buf());

    let bytes = match tokio::fs::read(&path).await {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => {
            return Err(PersistentStorageError::Io(format!(
                "read wal file {} for recovery failed: {}",
                path.display(),
                e
            )))
        }
    };
    let safe_len = crate::frames::scan_safe_frame_boundary(&bytes);
    if safe_len < bytes.len() {
        warn!(
            target = "wal",
            wal_file = %path.display(),
            dropped_bytes = bytes.len() - safe_len,
            "truncating incomplete frame at the end of the WAL file"
        );
        let f = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .await
            .map_err(|e| {
                PersistentStorageError::Io(format!("open wal for truncate failed: {}", e))
            })?;
        f.set_len(safe_len as u64)
            .await
            .map_err(|e| PersistentStorageError::Io(format!("truncate wal failed: {}", e)))?;
        f.sync_all()
            .await
            .map_err(|e| PersistentStorageError::Io(format!("sync wal failed: {}", e)))?;
    }
    let (file_first, file_last) = crate::frames::extract_offsets(&bytes[..safe_len]);

    let last_offset = match (ckpt.map(|c| c.last_offset), file_last) {
        (Some(c), Some(f)) => c.max(f),
        (Some(c), None) => c,
        (None, Some(f)) => f,
        (None, None) => return Ok(None),
    };

    Ok(Some(WriterResume {
        path,
        file_seq: ckpt.map(|c| c.file_seq).unwrap_or(0),
        bytes_in_file: safe_len as u64,
        active_first_offset: file_first.or_else(|| ckpt.and_then(|c| c.active_file_first_offset)),
        last_offset,
    }))
}

/// Last offset of the local WAL on disk, without changing anything.
///
/// Reads the active file named in the checkpoint (or `default_path`) up to its last
/// complete frame, and takes the larger of that and the checkpoint's `last_offset`.
/// Returns `None` when there is no checkpoint and no frame.
pub(crate) async fn local_wal_last_offset(
    default_path: &std::path::Path,
    ckpt: Option<&WalCheckpoint>,
) -> Option<u64> {
    let path = ckpt
        .map(|c| PathBuf::from(&c.file_path))
        .filter(|p| !p.as_os_str().is_empty() && p.exists())
        .unwrap_or_else(|| default_path.to_path_buf());
    let bytes = tokio::fs::read(&path).await.unwrap_or_default();
    let safe_len = crate::frames::scan_safe_frame_boundary(&bytes);
    let (_, file_last) = crate::frames::extract_offsets(&bytes[..safe_len]);
    match (ckpt.map(|c| c.last_offset), file_last) {
        (Some(c), Some(f)) => Some(c.max(f)),
        (Some(c), None) => Some(c),
        (None, f) => f,
    }
}
