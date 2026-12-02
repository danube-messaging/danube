use super::StorageFactory;
use crate::checkpoint::{CheckpointStore, WalCheckpoint};
use crate::durable_store::DurableStore;
use crate::metadata::SegmentDescriptor;
use crate::wal::Wal;
use danube_core::message::StreamMessage;
use danube_core::storage::PersistentStorageError;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{error, info, warn};

#[derive(Debug, PartialEq)]
enum RecoveryStartSource {
    LocalWalContinuity,
    SealedMobilityState,
    DurableSegmentCatalog,
    ValkeyWriteBuffer,
    EmptyTopic,
    MobilityStateReadFailed,
}

struct RecoveryStartDecision {
    initial_offset: Option<u64>,
    resumed_from_sealed: bool,
    source: RecoveryStartSource,
    /// Messages to replay into the WAL after creation.
    /// Only populated when `source == ValkeyWriteBuffer`.
    valkey_replay_messages: Vec<StreamMessage>,
    /// The local WAL on disk does not belong to the current history of the topic
    /// (older than the sealed offset, or a different history). Move it aside and start
    /// a fresh WAL instead of appending to the old files.
    discard_local_wal: bool,
}

impl StorageFactory {
    /// Get the existing topic WAL or create a new one with the correct recovery starting point.
    ///
    /// Functional flow
    /// - Reuse an already-open WAL if the topic was previously initialized in this process.
    /// - Derive a per-topic local WAL directory and preload checkpoint state when local staging is
    ///   enabled.
    /// - Inspect both local WAL continuity and durable segment metadata to decide where the next
    ///   append offset should start.
    /// - Return the WAL together with local-path/checkpoint details needed by lifecycle code.
    ///
    /// Recovery inputs
    /// - Local WAL continuity is only considered valid if the checkpoint references files that
    ///   still exist on disk.
    /// - Durable segment catalog state is used as a fallback when the mode requires durable
    ///   history and local staged WAL state is unavailable.
    /// - A sealed mobility marker takes precedence over both and resumes from the stored committed
    ///   offset + 1.
    pub(super) async fn get_or_create_wal_with_sync_mode(
        &self,
        topic_path: &str,
        wal_sync_mode: Option<crate::WalSyncMode>,
    ) -> Result<
        (
            Wal,
            Option<PathBuf>,
            Option<Arc<CheckpointStore>>,
            bool,
            Option<tokio::sync::mpsc::UnboundedReceiver<crate::wal::RotationEvent>>,
        ),
        PersistentStorageError,
    > {
        if let Some(existing) = self.topics.get(topic_path) {
            let resumed = self.sealed_resumed_topics.contains(topic_path);
            return Ok((existing.clone(), None, None, resumed, None));
        }

        let mut cfg = self.current_wal_config();
        if let Some(sync_mode) = wal_sync_mode {
            cfg.sync_mode = Some(sync_mode);
        }
        let mut root_path: Option<PathBuf> = None;
        let mut ckpt_store: Option<Arc<CheckpointStore>> = None;
        if let Some(root) = cfg.dir.clone() {
            let topic_dir = resolve_topic_wal_dir(root, topic_path);
            root_path = Some(topic_dir.clone());
            cfg.dir = Some(topic_dir);
        }
        if let Some(dir) = cfg.dir.as_ref() {
            let wal_ckpt = dir.join("wal.ckpt");
            let store = Arc::new(CheckpointStore::new(wal_ckpt));
            if let Err(e) = store.load_from_disk().await {
                warn!(target = "storage_factory", topic = %topic_path, error = %e, "failed to preload checkpoints from disk");
            }
            ckpt_store = Some(store);
        } else if self.current_mode().requires_local_wal_staging() {
            return Err(PersistentStorageError::Other(
                "export-later durable mode requires wal.dir for durable WAL state".to_string(),
            ));
        }

        let wal_checkpoint = match ckpt_store.as_ref() {
            Some(store) => store.get_wal().await,
            None => None,
        };
        let local_wal_state_available = wal_checkpoint
            .as_ref()
            .map(Self::wal_checkpoint_has_local_data)
            .unwrap_or(false);
        if wal_checkpoint.is_some() && !local_wal_state_available {
            warn!(
                target = "storage_factory",
                topic = %topic_path,
                "startup recovery found wal checkpoint but no referenced local wal files; falling back to durable segment continuity"
            );
        }
        let catalog_current_segment = match self
            .segment_catalog
            .metadata()
            .get_current_segment_descriptor(topic_path)
            .await
        {
            Ok(segment) => segment,
            Err(e) => {
                warn!(
                    target = "storage_factory",
                    topic = %topic_path,
                    error = %e,
                    "failed to read current segment descriptor during startup recovery"
                );
                None
            }
        };
        let default_wal_path = cfg.wal_file_path();
        let recovery = self
            .resolve_recovery_start(
                topic_path,
                local_wal_state_available,
                catalog_current_segment,
                wal_checkpoint.as_ref(),
                default_wal_path.as_deref(),
            )
            .await;

        // A WAL started at a chosen offset must not append to files left on disk by an
        // earlier history (a topic that moved away and back, or failed over). In shared
        // modes a broker that lost a topic keeps its files (it may hold the only copy of
        // unexported messages); they must never be appended to or exported again.
        let mut recovery = recovery;
        if recovery.initial_offset.is_some()
            && !recovery.discard_local_wal
            && cfg.dir.as_deref().map_or(false, wal_files_present)
        {
            recovery.discard_local_wal = true;
        }

        // The local WAL is not part of this topic's current history: keep the files for
        // manual recovery, but never append to them.
        if recovery.discard_local_wal {
            if let Some(dir) = cfg.dir.clone() {
                let stamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis();
                let mut aside = dir.clone().into_os_string();
                aside.push(format!(".stale-{}", stamp));
                let aside = PathBuf::from(aside);
                match tokio::fs::rename(&dir, &aside).await {
                    Ok(()) => warn!(
                        target = "storage_factory",
                        topic = %topic_path,
                        moved_to = %aside.display(),
                        "local WAL does not match the sealed topic state, moved aside"
                    ),
                    Err(e) => {
                        return Err(PersistentStorageError::Io(format!(
                            "move stale wal dir {} aside failed: {}",
                            dir.display(),
                            e
                        )))
                    }
                }
                tokio::fs::create_dir_all(&dir).await.map_err(|e| {
                    PersistentStorageError::Io(format!("recreate wal dir failed: {}", e))
                })?;
                // A fresh checkpoint store: the old one still holds the stale topology.
                ckpt_store = Some(Arc::new(CheckpointStore::new(dir.join("wal.ckpt"))));
            }
        }
        let replay_count = recovery.valkey_replay_messages.len();
        info!(
            target = "storage_factory",
            topic = %topic_path,
            source = ?recovery.source,
            initial_offset = ?recovery.initial_offset,
            resumed_from_sealed = recovery.resumed_from_sealed,
            valkey_replay_count = replay_count,
            "startup recovery resolved initial WAL offset"
        );

        let (wal, rotation_rx) =
            Wal::with_config_with_store(cfg, ckpt_store.clone(), recovery.initial_offset).await?;

        // Only pass the rotation receiver to lifecycle when write_buffer is
        // configured — otherwise there's nobody listening so we just drop it.
        let rotation_rx = if self.current_write_buffer_config().is_some() {
            Some(rotation_rx)
        } else {
            None
        };

        // Replay Valkey-buffered messages into the fresh WAL so that:
        // - consumers can read them
        // - segment exporter will export them to durable storage
        // - subscription cursors have no gaps
        if matches!(recovery.source, RecoveryStartSource::ValkeyWriteBuffer) {
            match wal.append_batch(&recovery.valkey_replay_messages).await {
                Ok((first, last)) => {
                    info!(
                        target = "storage_factory",
                        topic = %topic_path,
                        first_offset = first,
                        last_offset = last,
                        count = replay_count,
                        "valkey recovery: replayed buffered messages into WAL"
                    );
                }
                Err(e) => {
                    error!(
                        target = "storage_factory",
                        topic = %topic_path,
                        error = %e,
                        "valkey recovery: failed to replay messages into WAL — messages may be lost"
                    );
                    return Err(e);
                }
            }
        }

        if recovery.resumed_from_sealed {
            self.sealed_resumed_topics.insert(topic_path.to_string());
        } else {
            self.sealed_resumed_topics.remove(topic_path);
        }
        self.topics.insert(topic_path.to_string(), wal.clone());
        Ok((
            wal,
            root_path,
            ckpt_store,
            recovery.resumed_from_sealed,
            rotation_rx,
        ))
    }

    pub(super) fn topic_wal_dir(&self, topic_path: &str) -> Option<PathBuf> {
        self.current_wal_config()
            .dir
            .map(|root| resolve_topic_wal_dir(root, topic_path))
    }

    /// Return whether a checkpoint still points at usable local WAL files.
    ///
    /// A checkpoint alone is not enough to claim local continuity: the active file or at least one
    /// rotated file it references must still exist on disk.
    fn wal_checkpoint_has_local_data(wal_checkpoint: &WalCheckpoint) -> bool {
        wal_checkpoint
            .rotated_files
            .iter()
            .any(|(_, path, _)| path.exists())
            || (!wal_checkpoint.file_path.is_empty()
                && PathBuf::from(&wal_checkpoint.file_path).exists())
    }

    pub(super) fn durable_store_for_topic(
        &self,
    ) -> Result<Option<Arc<dyn DurableStore>>, PersistentStorageError> {
        match self.current_durable_store() {
            Some(store) => Ok(Some(store)),
            None if self.current_mode().requires_separate_durable_backend() => {
                Err(PersistentStorageError::Other(
                    "storage mode requires separate durable backend".to_string(),
                ))
            }
            None => Ok(None),
        }
    }

    /// Resolve the initial WAL offset for topic startup or ownership handoff.
    ///
    /// Decision order (first match wins):
    ///
    /// | # | Source                   | Condition                                     | Replay? |
    /// |---|--------------------------|-----------------------------------------------|---------|
    /// | 1 | Sealed mobility state    | Topic was explicitly transferred               | No      |
    /// | 2 | Local WAL continuity     | WAL files still on disk (normal restart)       | No      |
    /// | 3 | Valkey write buffer      | WAL lost, Valkey has buffered messages          | **Yes** |
    /// | 4 | Durable segment catalog  | WAL + Valkey lost, exported segments exist      | No      |
    /// | 5 | Empty topic              | Nothing anywhere                               | No      |
    ///
    /// Steps 3–5 only run when `!local_wal_state_available`.
    /// Step 4 only applies when the storage mode uses a separate durable backend.
    ///
    /// The returned `resumed_from_sealed` flag tells higher layers whether readers
    /// should treat durable history as authoritative for the already-committed prefix.
    async fn resolve_recovery_start(
        &self,
        topic_path: &str,
        local_wal_state_available: bool,
        catalog_current_segment: Option<SegmentDescriptor>,
        wal_checkpoint: Option<&WalCheckpoint>,
        default_wal_path: Option<&std::path::Path>,
    ) -> RecoveryStartDecision {
        // ── Step 1: Sealed mobility state (explicit topic handoff) ──────────
        match self.mobility_state.load(topic_path).await {
            Ok(Some(sealed_state)) if sealed_state.sealed => {
                // Local mode keeps the WAL on disk when a topic is sealed. If that WAL
                // is this topic's current history, resume it: starting a fresh WAL at
                // the sealed offset would append to the old files out of order.
                if !self.current_mode().requires_separate_durable_backend()
                    && local_wal_state_available
                {
                    if let Some(path) = default_wal_path {
                        if let Some(wal_last) =
                            crate::wal::local_wal_last_offset(path, wal_checkpoint).await
                        {
                            let me = self.local_broker_id();
                            let sealed_by_me = me != 0 && sealed_state.broker_id == me;
                            let sealed_last = sealed_state.last_committed_offset;
                            // Sealed here: anything written after the seal is ours too
                            // (a failed clear of the sealed marker). Sealed elsewhere:
                            // only an exact match means nobody wrote in between.
                            let resume = if sealed_by_me {
                                wal_last >= sealed_last
                            } else {
                                wal_last == sealed_last
                            };
                            info!(
                                target = "storage_factory",
                                topic = %topic_path,
                                wal_last,
                                sealed_last,
                                sealed_by_me,
                                resume,
                                "sealed topic has a local WAL"
                            );
                            if resume {
                                return RecoveryStartDecision {
                                    initial_offset: None,
                                    resumed_from_sealed: false,
                                    source: RecoveryStartSource::LocalWalContinuity,
                                    valkey_replay_messages: Vec::new(),
                                    discard_local_wal: false,
                                };
                            }
                            return RecoveryStartDecision {
                                initial_offset: Some(sealed_last.saturating_add(1)),
                                resumed_from_sealed: true,
                                source: RecoveryStartSource::SealedMobilityState,
                                valkey_replay_messages: Vec::new(),
                                discard_local_wal: true,
                            };
                        }
                    }
                }
                return RecoveryStartDecision {
                    initial_offset: Some(sealed_state.last_committed_offset.saturating_add(1)),
                    resumed_from_sealed: true,
                    source: RecoveryStartSource::SealedMobilityState,
                    valkey_replay_messages: Vec::new(),
                    discard_local_wal: false,
                };
            }
            Err(e) => {
                warn!(
                    target = "storage_factory",
                    topic = %topic_path,
                    error = %e,
                    "failed to read mobility state"
                );
                return RecoveryStartDecision {
                    initial_offset: None,
                    resumed_from_sealed: false,
                    source: RecoveryStartSource::MobilityStateReadFailed,
                    valkey_replay_messages: Vec::new(),
                    discard_local_wal: false,
                };
            }
            Ok(_) => { /* not sealed — continue to next steps */ }
        }

        // ── Step 2: Local WAL continuity (normal broker restart) ────────────
        // If local WAL files are still on disk, let the WAL self-recover from
        // its own checkpoint. No offset override needed, no Valkey download.
        //
        // In shared modes the exported segments are the topic's history. A local WAL that
        // ends before the last exported segment is older: the topic ran on another broker
        // meanwhile (failover away and back). Do not resume it, continue after the catalog.
        if local_wal_state_available && self.current_mode().requires_separate_durable_backend() {
            if let (Some(segment), Some(path)) = (&catalog_current_segment, default_wal_path) {
                let wal_last = crate::wal::local_wal_last_offset(path, wal_checkpoint).await;
                if wal_last.map_or(true, |w| w < segment.end_offset) {
                    warn!(
                        target = "storage_factory",
                        topic = %topic_path,
                        wal_last = ?wal_last,
                        catalog_end = segment.end_offset,
                        "local WAL is older than the exported history, not resuming it"
                    );
                    return RecoveryStartDecision {
                        initial_offset: Some(segment.end_offset.saturating_add(1)),
                        resumed_from_sealed: true,
                        source: RecoveryStartSource::DurableSegmentCatalog,
                        valkey_replay_messages: Vec::new(),
                        discard_local_wal: true,
                    };
                }
            }
        }
        if local_wal_state_available {
            return RecoveryStartDecision {
                initial_offset: None,
                resumed_from_sealed: false,
                source: RecoveryStartSource::LocalWalContinuity,
                valkey_replay_messages: Vec::new(),
                discard_local_wal: false,
            };
        }

        // ── From here: local WAL is LOST ────────────────────────────────────

        // ── Step 3: Valkey write buffer (crash recovery with full replay) ───
        // Download un-exported messages from Valkey's stream and replay
        // them into the fresh WAL so consumers, segment exporter, and
        // subscription cursors all work normally.
        let mode = self.current_mode();
        let valkey_start_offset = if mode.requires_separate_durable_backend() {
            catalog_current_segment
                .as_ref()
                .map(|s| s.end_offset.saturating_add(1))
                .unwrap_or(0)
        } else {
            0
        };

        if let Some((min_offset, messages)) = self
            .download_valkey_unexported_stream(topic_path, valkey_start_offset)
            .await
        {
            let has_durable_backend = mode.requires_separate_durable_backend();
            return RecoveryStartDecision {
                initial_offset: Some(min_offset),
                resumed_from_sealed: has_durable_backend,
                source: RecoveryStartSource::ValkeyWriteBuffer,
                valkey_replay_messages: messages,
                discard_local_wal: false,
            };
        }

        // ── Step 4: Durable segment catalog (WAL + Valkey both lost) ────────
        // Only applicable when the storage mode has a separate durable backend
        // (shared_fs, object_store). Resume from the end of the last exported
        // segment.
        if mode.requires_separate_durable_backend() {
            if let Some(segment) = catalog_current_segment {
                return RecoveryStartDecision {
                    initial_offset: Some(segment.end_offset.saturating_add(1)),
                    resumed_from_sealed: true,
                    source: RecoveryStartSource::DurableSegmentCatalog,
                    valkey_replay_messages: Vec::new(),
                    discard_local_wal: false,
                };
            }
        }

        // ── Step 5: Empty topic (fresh start) ───────────────────────────────
        RecoveryStartDecision {
            initial_offset: None,
            resumed_from_sealed: false,
            source: RecoveryStartSource::EmptyTopic,
            valkey_replay_messages: Vec::new(),
            discard_local_wal: false,
        }
    }

    /// Download un-exported messages from Valkey's stream for a topic.
    ///
    /// Delegates to [`crate::valkey::recovery::download_unexported_stream`] after
    /// resolving the Valkey client connection. Returns `None` when write_buffer
    /// is not configured, the client cannot connect, or the stream is empty.
    async fn download_valkey_unexported_stream(
        &self,
        topic_path: &str,
        start_offset: u64,
    ) -> Option<(u64, Vec<StreamMessage>)> {
        let wb_config = self.current_write_buffer_config()?;
        let client = match self.get_or_connect_valkey(&wb_config).await {
            Ok(client) => client,
            Err(e) => {
                warn!(
                    target = "storage_factory",
                    topic = %topic_path,
                    error = %e,
                    "valkey recovery: failed to connect"
                );
                return None;
            }
        };

        crate::valkey::recovery::download_unexported_stream(&client, topic_path, start_offset).await
    }
}

fn resolve_topic_wal_dir(mut root: PathBuf, topic_path: &str) -> PathBuf {
    let parts: Vec<&str> = topic_path
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    if parts.len() >= 2 {
        root.push(parts[0]);
        root.push(parts[1..].join("%2F"));
    } else if parts.len() == 1 {
        root.push(parts[0]);
    }
    root
}

#[cfg(test)]
mod tests {
    use super::resolve_topic_wal_dir;
    use std::path::PathBuf;

    #[test]
    fn test_resolve_topic_wal_dir_avoids_hierarchical_collision() {
        let base = PathBuf::from("/tmp/wal-root");
        let two_part = resolve_topic_wal_dir(base.clone(), "/default/orders");
        let nested_a = resolve_topic_wal_dir(base.clone(), "/default/team/a");
        let nested_b = resolve_topic_wal_dir(base.clone(), "/default/team/b");

        assert_eq!(two_part, PathBuf::from("/tmp/wal-root/default/orders"));
        assert_eq!(nested_a, PathBuf::from("/tmp/wal-root/default/team%2Fa"));
        assert_eq!(nested_b, PathBuf::from("/tmp/wal-root/default/team%2Fb"));
        assert_ne!(nested_a, base);
        assert_ne!(nested_a, nested_b);
    }
}

/// True if `dir` holds WAL segment files (`wal*.log`).
fn wal_files_present(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok()).any(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with("wal") && name.ends_with(".log")
            })
        })
        .unwrap_or(false)
}
