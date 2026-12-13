use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::persistent_metrics::WAL_DELETE_TOTAL;
use metrics::counter;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::interval;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::checkpoint::{CheckpointStore, WalCheckpoint};
use crate::metadata::StorageMetadata;
use crate::retention_floor::RetentionFloorSlot;
use crate::wal::writer::LogCommand;
use danube_core::storage::PersistentStorageError;

#[derive(Debug, Clone)]
pub struct DeleterConfig {
    pub check_interval_minutes: u64,
    pub retention_time_minutes: Option<u64>,
    pub retention_size_mb: Option<u64>,
}

impl Default for DeleterConfig {
    fn default() -> Self {
        Self {
            check_interval_minutes: 5,
            retention_time_minutes: Some(24 * 60),
            retention_size_mb: Some(10 * 1024),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Deleter {
    topic_path: String,
    ckpt_store: Arc<CheckpointStore>,
    metadata: StorageMetadata,
    cfg: DeleterConfig,
    writer_cmd_tx: Option<mpsc::Sender<LogCommand>>,
    /// When it holds a floor (edge nodes), it replaces durable segments as
    /// the limit of what may be removed.
    floor: RetentionFloorSlot,
}

impl Deleter {
    pub fn new(
        topic_path: String,
        ckpt_store: Arc<CheckpointStore>,
        metadata: StorageMetadata,
        cfg: DeleterConfig,
    ) -> Self {
        Self {
            topic_path,
            ckpt_store,
            metadata,
            cfg,
            writer_cmd_tx: None,
            floor: Default::default(),
        }
    }

    /// Use the node's retention floor (see [`crate::RetentionFloor`]).
    pub(crate) fn with_retention_floor(mut self, floor: RetentionFloorSlot) -> Self {
        self.floor = floor;
        self
    }

    /// Attach the live WAL writer command channel so checkpoint pruning is
    /// serialized through `WriterState` and never clobbered by later rotations.
    pub(crate) fn with_writer_cmd_tx(mut self, cmd_tx: mpsc::Sender<LogCommand>) -> Self {
        self.writer_cmd_tx = Some(cmd_tx);
        self
    }

    pub fn start_with_cancel(
        self: Arc<Self>,
        cancel: CancellationToken,
    ) -> JoinHandle<Result<(), PersistentStorageError>> {
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(self.cfg.check_interval_minutes * 60));
            // run immediately
            if let Err(e) = self.run_cycle().await {
                warn!(target = "wal_deleter", topic = %self.topic_path, error = %e, "initial retention cycle failed");
            }
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        info!(target = "wal_deleter", topic = %self.topic_path, "deleter stopping by cancel");
                        break;
                    }
                    _ = ticker.tick() => {
                        if let Err(e) = self.run_cycle().await {
                            warn!(target = "wal_deleter", topic = %self.topic_path, error = %e, "retention cycle failed");
                        }
                    }
                }
            }
            Ok(())
        })
    }

    /// Run one WAL retention pass for this topic.
    ///
    /// Functional flow
    /// - Load the local WAL checkpoint and how far the topic is safe elsewhere
    ///   ([`Self::safe_up_to`]).
    /// - Derive deletion candidates only from rotated files that are fully covered by it.
    /// - Apply the configured time/size retention rules.
    /// - Delete selected files and rewrite the checkpoint's `rotated_files`/`start_offset` view.
    ///
    /// Safety boundary
    /// - The active file is never considered here.
    /// - A rotated file is only eligible if its whole offset range is known to be safe elsewhere.
    pub(crate) async fn run_cycle(&self) -> Result<(), PersistentStorageError> {
        let Some(mut wal_ckpt) = self.ckpt_store.get_wal().await else {
            return Ok(());
        };
        let Some(safe_up_to) = self.safe_up_to().await? else {
            return Ok(());
        };

        let candidates = self.collect_candidates(&wal_ckpt, safe_up_to).await?;
        if candidates.is_empty() {
            debug!(target = "wal_deleter", topic = %self.topic_path, "no candidates eligible for retention");
            return Ok(());
        }

        let to_delete = self.apply_retention_policy(&candidates)?;
        if to_delete.is_empty() {
            debug!(target = "wal_deleter", topic = %self.topic_path, "retention policy selected no files for deletion");
            return Ok(());
        }

        // Delete files
        let mut deleted_bytes: u64 = 0;
        let mut deleted_count: usize = 0;
        for (seq, path, size, _first_off, _mtime) in to_delete.iter() {
            match tokio::fs::remove_file(path).await {
                Ok(()) => {
                    deleted_bytes += *size as u64;
                    deleted_count += 1;
                    info!(target = "wal_deleter", topic = %self.topic_path, seq = *seq, file = %path.display(), size = *size, "deleted wal file");
                }
                Err(e) => {
                    warn!(target = "wal_deleter", topic = %self.topic_path, seq = *seq, file = %path.display(), error = %e, "failed to delete wal file");
                }
            }
        }

        // Update rotated_files by removing deleted and recompute start_offset
        let pruned_seqs: Vec<u64> = to_delete.iter().map(|(seq, ..)| *seq).collect();
        wal_ckpt.rotated_files.retain(|(seq, path, _first)| {
            !to_delete
                .iter()
                .any(|(dseq, dpath, _size, _first, _mtime)| dseq == seq && dpath == path)
        });

        // Compute new start_offset: min first_offset from remaining rotated files, else active file first_offset
        let new_start = wal_ckpt
            .rotated_files
            .iter()
            .map(|(_, _, first)| *first)
            .min()
            .or(wal_ckpt.active_file_first_offset)
            .unwrap_or(wal_ckpt.start_offset);
        wal_ckpt.start_offset = new_start;

        let mut synced_via_writer = false;
        if let Some(cmd_tx) = &self.writer_cmd_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if cmd_tx
                .send(LogCommand::PruneRotatedFiles {
                    pruned_seqs,
                    new_start_offset: new_start,
                    reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(res) = reply_rx.await {
                    res.map_err(|e| {
                        PersistentStorageError::Wal(format!("wal prune sync failed: {}", e))
                    })?;
                    synced_via_writer = true;
                }
            }
        }
        if !synced_via_writer {
            self.ckpt_store.update_wal(&wal_ckpt).await?;
        }
        info!(target = "wal_deleter", topic = %self.topic_path, deleted_count, deleted_bytes, new_start_offset = new_start, "retention cycle completed");
        if deleted_count > 0 {
            counter!(WAL_DELETE_TOTAL.name, "topic"=> self.topic_path.clone(), "reason"=> "retention").increment(deleted_count as u64);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn metadata_for_test(&self) -> StorageMetadata {
        self.metadata.clone()
    }

    /// The last offset held somewhere else: the node's retention floor when
    /// it has one (an edge: replicated to the cloud), else the end of the
    /// durable segments. `None` keeps every file.
    async fn safe_up_to(&self) -> Result<Option<u64>, PersistentStorageError> {
        let floor = self.floor.read().expect("retention floor lock").clone();
        if let Some(floor) = floor {
            return Ok(floor.removable_up_to(&self.topic_path).await);
        }
        Ok(self
            .metadata
            .get_current_segment_descriptor(&self.topic_path)
            .await?
            .map(|segment| segment.end_offset))
    }

    /// Collect rotated WAL files that are structurally eligible for deletion.
    ///
    /// For each rotated file, this reconstructs that file's offset range from the checkpoint's
    /// `first_offset` markers. A file only becomes a candidate if its computed end offset is at or
    /// below `safe_up_to`, meaning the whole file is held elsewhere.
    async fn collect_candidates(
        &self,
        wal_ckpt: &WalCheckpoint,
        safe_up_to: u64,
    ) -> Result<
        Vec<(
            u64,
            PathBuf,
            u64, /*size*/
            u64, /*first_offset*/
            Option<SystemTime>,
        )>,
        PersistentStorageError,
    > {
        let mut out = Vec::new();
        let mut rotated_files = wal_ckpt.rotated_files.clone();
        rotated_files.sort_by(|a, b| a.0.cmp(&b.0));

        for (idx, (seq, path, first)) in rotated_files.iter().enumerate() {
            let next_first_offset = rotated_files
                .get(idx + 1)
                .map(|(_, _, next_first)| *next_first)
                .or(wal_ckpt.active_file_first_offset);
            let end_offset = match next_first_offset {
                Some(next_first) if next_first > *first => next_first.saturating_sub(1),
                _ => continue,
            };
            if end_offset > safe_up_to {
                continue;
            }
            let meta = match tokio::fs::metadata(path).await {
                Ok(m) => m,
                Err(_) => continue,
            };
            let size = meta.len();
            let mtime = meta.modified().ok();
            out.push((*seq, path.clone(), size as u64, *first, mtime));
        }
        // sort by seq (oldest first)
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// Apply retention policies to an already-safe candidate set.
    ///
    /// Policy behavior
    /// - Time retention selects files older than the configured TTL.
    /// - Size retention then adds the oldest remaining files until total retained size falls under
    ///   the configured cap.
    ///
    /// The input is assumed to already satisfy the durable-safety checks from `collect_candidates`.
    fn apply_retention_policy(
        &self,
        candidates: &[(u64, PathBuf, u64, u64, Option<SystemTime>)],
    ) -> Result<Vec<(u64, PathBuf, u64, u64, Option<SystemTime>)>, PersistentStorageError> {
        let mut to_delete: Vec<(u64, PathBuf, u64, u64, Option<SystemTime>)> = Vec::new();

        // Time-based rule
        if let Some(minutes) = self.cfg.retention_time_minutes {
            let now = SystemTime::now();
            let ttl = Duration::from_secs(minutes * 60);
            for cand in candidates.iter() {
                if let Some(mtime) = cand.4 {
                    if now.duration_since(mtime).unwrap_or(Duration::ZERO) > ttl {
                        to_delete.push(cand.clone());
                    }
                }
            }
        }

        // Size-based rule (deterministic: already sorted by seq)
        if let Some(size_mb) = self.cfg.retention_size_mb {
            let limit_bytes = (size_mb as u64) * 1024 * 1024;
            let total: u64 = candidates.iter().map(|c| c.2).sum();
            if total > limit_bytes {
                let mut freed: u64 = 0;
                let excess = total - limit_bytes;
                for cand in candidates.iter() {
                    if freed >= excess {
                        break;
                    }
                    if !to_delete.iter().any(|d| d.0 == cand.0 && d.1 == cand.1) {
                        to_delete.push(cand.clone());
                        freed += cand.2;
                    }
                }
            }
        }

        Ok(to_delete)
    }

    // Cooperative stop handled via CancellationToken in start()
}
