use super::{normalize_topic_path, CommitInfo, SealInfo, StorageFactory, StorageFactoryConfig};
use crate::durable_history_reader::DurableHistoryReader;
use crate::durable_store::DurableStore;
use crate::metadata::{StorageMetadata, StorageStateSealed};
use crate::object_store_backend::ObjStoreDurable;
use crate::tiered_storage::TieredStorage;
use crate::valkey::stream_reader::ValkeyStreamReader;
use crate::valkey::ValkeyClient;
use crate::wal::deleter::{Deleter, DeleterConfig};
use crate::wal_storage::WalStorage;
use danube_core::message::StreamMessage;
use danube_core::metadata::MetadataStore;
use danube_core::storage::{PersistentStorage, PersistentStorageError, StartPosition, TopicStream};
use std::sync::Arc;
use tracing::{info, warn};

impl StorageFactory {
    pub fn new(config: StorageFactoryConfig, metadata_store: Arc<dyn MetadataStore>) -> Self {
        let segment_export_interval_seconds = Self::segment_export_interval_seconds(&config);
        let durable_store = Self::build_durable_store(&config);
        let deleter_cfg = Self::build_deleter_config(&config);
        let metadata = StorageMetadata::new(metadata_store, config.metadata_root.clone());
        let segment_catalog = crate::metadata::SegmentCatalog::new(metadata.clone());
        let mobility_state = crate::metadata::MobilityState::new(metadata.clone());
        Self {
            mode: Arc::new(std::sync::RwLock::new(config.mode)),
            base_cfg: Arc::new(std::sync::RwLock::new(config.wal)),
            segment_catalog,
            mobility_state,
            durable_store: Arc::new(std::sync::RwLock::new(durable_store)),
            cloud_tiered_topics: Arc::new(dashmap::DashSet::new()),
            sealed_resumed_topics: Arc::new(dashmap::DashSet::new()),
            topics: Arc::new(dashmap::DashMap::new()),
            segment_exporters: Arc::new(dashmap::DashMap::new()),
            segment_exporter_tokens: Arc::new(dashmap::DashMap::new()),
            segment_export_interval_seconds,
            deleter_cfg: Arc::new(std::sync::RwLock::new(deleter_cfg)),
            deleters: Arc::new(dashmap::DashMap::new()),
            deleter_tokens: Arc::new(dashmap::DashMap::new()),
            retention_floor: Arc::new(std::sync::RwLock::new(None)),
            metadata_root: config.metadata_root,
            write_buffer: Arc::new(std::sync::RwLock::new(config.write_buffer)),
            valkey_client: Arc::new(tokio::sync::RwLock::new(None)),
            local_broker_id: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Record the id of the broker running this factory. Call once at startup.
    pub fn set_local_broker_id(&self, broker_id: u64) {
        self.local_broker_id
            .store(broker_id, std::sync::atomic::Ordering::Relaxed);
    }

    /// Let WAL retention remove files up to `floor` (an edge's replication
    /// checkpoint) instead of waiting for durable segments that an edge never
    /// writes. Applies to topics already open too.
    pub fn set_retention_floor(&self, floor: Arc<dyn crate::RetentionFloor>) {
        *self.retention_floor.write().expect("retention floor lock") = Some(floor);
    }

    pub(super) fn local_broker_id(&self) -> u64 {
        self.local_broker_id
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// True when sealed segments go to shared storage (shared filesystem or object store),
    /// so a sealed reliable topic keeps its data when it moves to another broker.
    pub fn has_shared_storage(&self) -> bool {
        !self.current_mode().is_local()
    }

    pub fn current_mode(&self) -> super::StorageMode {
        self.mode.read().expect("storage mode lock").clone()
    }

    pub fn current_wal_config(&self) -> crate::wal::WalConfig {
        self.base_cfg.read().expect("wal config lock").clone()
    }

    pub fn current_deleter_config(&self) -> Option<DeleterConfig> {
        self.deleter_cfg
            .read()
            .expect("deleter config lock")
            .clone()
    }

    pub fn current_write_buffer_config(&self) -> Option<crate::valkey::config::WriteBufferConfig> {
        self.write_buffer.read().expect("write buffer lock").clone()
    }

    pub(super) fn current_durable_store(&self) -> Option<Arc<dyn DurableStore>> {
        self.durable_store
            .read()
            .expect("durable store lock")
            .clone()
    }

    /// Number of topics explicitly opted into cloud tiering.
    pub fn cloud_tiered_topic_count(&self) -> usize {
        self.cloud_tiered_topics.len()
    }

    /// Current cluster object store config if configured.
    pub fn current_object_store_config(&self) -> Option<super::ObjectStoreConfig> {
        match self.current_mode() {
            super::StorageMode::ObjectStore(cfg) => Some(cfg),
            _ => None,
        }
    }

    /// Switch cluster storage mode back to local filesystem (no durable backend).
    pub fn configure_local_storage(&self, force: bool) -> Result<(), PersistentStorageError> {
        if self.current_durable_store().is_some() && !self.cloud_tiered_topics.is_empty() && !force
        {
            return Err(PersistentStorageError::Other(
                "cannot switch to local storage while cloud-tiered topics exist without force=true"
                    .to_string(),
            ));
        }

        {
            let mut store_guard = self.durable_store.write().expect("durable store lock");
            *store_guard = None;
        }
        {
            let mut mode_guard = self.mode.write().expect("storage mode lock");
            *mode_guard = super::StorageMode::Local;
        }
        Ok(())
    }

    /// Live-configure or swap shared filesystem durable storage.
    pub fn configure_shared_fs(
        &self,
        cfg: super::SharedFsConfig,
        force: bool,
    ) -> Result<(), PersistentStorageError> {
        if cfg.root.trim().is_empty() {
            return Err(PersistentStorageError::Other(
                "shared_fs root path must not be empty".to_string(),
            ));
        }

        if self.current_durable_store().is_some() && !self.cloud_tiered_topics.is_empty() && !force
        {
            return Err(PersistentStorageError::Other(
                "cannot change shared_fs storage while cloud-tiered topics exist without force=true"
                    .to_string(),
            ));
        }

        let new_store = ObjStoreDurable::from_backend(
            crate::object_store_backend::BackendConfig::Filesystem {
                root: cfg.root.clone(),
            },
        )?;
        {
            let mut store_guard = self.durable_store.write().expect("durable store lock");
            *store_guard = Some(Arc::new(new_store));
        }
        {
            let mut mode_guard = self.mode.write().expect("storage mode lock");
            *mode_guard = super::StorageMode::SharedFs(cfg);
        }
        Ok(())
    }

    /// Live-configure or disable the Valkey write buffer.
    pub async fn configure_write_buffer(
        &self,
        cfg: Option<crate::valkey::config::WriteBufferConfig>,
    ) -> Result<(), PersistentStorageError> {
        if let Some(ref wb_cfg) = cfg {
            if wb_cfg.endpoints.is_empty() {
                return Err(PersistentStorageError::Other(
                    "write_buffer endpoints must not be empty".to_string(),
                ));
            }
        }
        {
            let mut guard = self.write_buffer.write().expect("write buffer lock");
            *guard = cfg;
        }
        {
            let mut client_guard = self.valkey_client.write().await;
            *client_guard = None;
        }
        Ok(())
    }

    /// Live-update cluster-wide WAL and retention settings while preserving each node's local WAL root.
    pub fn configure_wal_and_retention(
        &self,
        wal_cfg: Option<crate::wal::WalConfig>,
        retention: Option<Option<super::RetentionConfig>>,
    ) {
        if let Some(mut updated_wal) = wal_cfg {
            let mut guard = self.base_cfg.write().expect("wal config lock");
            let local_dir = guard.dir.clone();
            let local_sync = guard.sync_mode;
            if updated_wal.sync_mode.is_none() {
                updated_wal.sync_mode = local_sync;
            }
            updated_wal.dir = local_dir;
            *guard = updated_wal;
        }

        if let Some(maybe_retention) = retention {
            let updated_deleter = maybe_retention.map(|r| DeleterConfig {
                check_interval_minutes: r.check_interval_minutes,
                retention_time_minutes: r.time_minutes,
                retention_size_mb: r.size_mb,
            });
            let mut guard = self.deleter_cfg.write().expect("deleter config lock");
            *guard = updated_deleter;
        }
    }

    /// Live-register or swap the cluster object store after running a write/read/delete probe.
    pub async fn configure_object_store(
        &self,
        cfg: super::ObjectStoreConfig,
        force: bool,
    ) -> Result<(), PersistentStorageError> {
        crate::probe_object_store(&cfg).await?;

        if self.current_durable_store().is_some() && !self.cloud_tiered_topics.is_empty() && !force
        {
            return Err(PersistentStorageError::Other(
                "cannot change or detach object store while cloud-tiered topics exist without force=true"
                    .to_string(),
            ));
        }

        let new_store = ObjStoreDurable::from_backend(cfg.durable_backend())?;
        {
            let mut store_guard = self.durable_store.write().expect("durable store lock");
            *store_guard = Some(Arc::new(new_store));
        }
        {
            let mut mode_guard = self.mode.write().expect("storage mode lock");
            *mode_guard = super::StorageMode::ObjectStore(cfg);
        }
        Ok(())
    }

    /// Proactively rebuild the underlying `ObjStoreDurable` handle from the active
    /// configuration so refreshed IAM/STS/federated credentials take effect without
    /// interrupting open WAL writers.
    pub fn refresh_object_store_credentials(&self) -> Result<(), PersistentStorageError> {
        let backend_cfg = match self.current_mode() {
            super::StorageMode::Local => return Ok(()),
            super::StorageMode::SharedFs(shared_fs) => {
                crate::object_store_backend::BackendConfig::Filesystem {
                    root: shared_fs.root,
                }
            }
            super::StorageMode::ObjectStore(cfg) => cfg.durable_backend(),
        };
        let refreshed = ObjStoreDurable::from_backend(backend_cfg)?;
        let mut store_guard = self.durable_store.write().expect("durable store lock");
        *store_guard = Some(Arc::new(refreshed));
        Ok(())
    }

    /// Live-upgrade an active topic from `Local` to `CloudTiered` without restarting.
    pub async fn enable_cloud_tiering_for_topic(
        &self,
        topic_name: &str,
    ) -> Result<(), PersistentStorageError> {
        if self.current_durable_store().is_none() {
            return Err(PersistentStorageError::Other(
                "cannot enable cloud tiering: cluster object store is not configured".to_string(),
            ));
        }
        let topic_path = normalize_topic_path(topic_name);
        self.cloud_tiered_topics.insert(topic_path.clone());

        if let Some(wal) = self.topics.get(&topic_path).map(|w| w.clone()) {
            self.spawn_segment_exporter_if_needed(&topic_path, &wal, true);
        }
        Ok(())
    }

    /// Disable dynamic cloud tiering for a topic when downgraded to `local`.
    pub fn disable_cloud_tiering_for_topic(&self, topic_name: &str) {
        let topic_path = normalize_topic_path(topic_name);
        self.cloud_tiered_topics.remove(&topic_path);
    }

    pub(super) fn spawn_segment_exporter_if_needed(
        &self,
        topic_path: &str,
        wal: &crate::wal::Wal,
        has_durable_store: bool,
    ) {
        let should_spawn = has_durable_store
            && (self.should_start_background_export()
                || self.cloud_tiered_topics.contains(topic_path))
            && !self.segment_exporters.contains_key(topic_path);
        if !should_spawn {
            return;
        }
        let factory = self.clone();
        let wal = wal.clone();
        let topic_path_for_task = topic_path.to_string();
        let interval_seconds = self.segment_export_interval_seconds;
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_for_task = cancel.clone();
        let handle = tokio::spawn(async move {
            info!(
                target = "storage_factory",
                topic = %topic_path_for_task,
                interval = interval_seconds,
                "durable segment exporter started"
            );
            if let Err(e) = factory
                .cut_and_export_topic_segments(&topic_path_for_task, &wal)
                .await
            {
                warn!(
                    target = "storage_factory",
                    topic = %topic_path_for_task,
                    error = %e,
                    "durable segment exporter cycle failed on startup"
                );
            }
            let mut ticker =
                tokio::time::interval(std::time::Duration::from_secs(interval_seconds));
            loop {
                tokio::select! {
                    _ = cancel_for_task.cancelled() => {
                        info!(
                            target = "storage_factory",
                            topic = %topic_path_for_task,
                            "durable segment exporter stopped"
                        );
                        break;
                    }
                    _ = ticker.tick() => {
                        if let Err(e) = factory
                            .cut_and_export_topic_segments(&topic_path_for_task, &wal)
                            .await
                        {
                            warn!(
                                target = "storage_factory",
                                topic = %topic_path_for_task,
                                error = %e,
                                "durable segment exporter cycle failed"
                            );
                        }
                    }
                }
            }
            Ok(())
        });
        self.segment_exporters
            .insert(topic_path.to_string(), handle);
        self.segment_exporter_tokens
            .insert(topic_path.to_string(), cancel);
    }

    /// Returns completed segment descriptors for a topic, ordered by start_offset.
    ///
    /// Used by the `ListSegmentDescriptors` gRPC RPC to let external tools (e.g.,
    /// `danube-iceberg`) discover sealed segments for Parquet conversion.
    ///
    /// Only segments with `completed = true` are returned. `after_offset` is the last
    /// offset the caller has already processed: `Some(n)` returns only segments that
    /// still hold offsets after `n` (`end_offset > n`), `None` returns every completed
    /// segment, including the one that starts at offset 0.
    pub async fn list_segment_descriptors(
        &self,
        topic_name: &str,
        after_offset: Option<u64>,
    ) -> Result<Vec<crate::SegmentDescriptor>, PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        let descriptors = self.segment_catalog.list_segments(&topic_path).await?;
        Ok(completed_segments_after(descriptors, after_offset))
    }

    /// Reads the whole durable object of a sealed segment listed by
    /// [`list_segment_descriptors`](Self::list_segment_descriptors).
    ///
    /// Follows `object_topic` for segments shared with a branched topic. Fails when
    /// the cluster has no durable store (local-only storage).
    pub async fn read_segment_bytes(
        &self,
        topic_name: &str,
        segment_id: &str,
        object_topic: Option<&str>,
    ) -> Result<Vec<u8>, PersistentStorageError> {
        let Some(durable_store) = self.current_durable_store() else {
            return Err(PersistentStorageError::Other(
                "no durable store: cluster storage is local-only".to_string(),
            ));
        };
        let topic_path = normalize_topic_path(topic_name);
        let effective_topic = object_topic.unwrap_or(&topic_path);
        let key = crate::durable_store::segment_object_path(effective_topic, segment_id);
        let mut reader = durable_store.open_segment_reader(&key, 0).await?;
        let mut bytes = Vec::with_capacity(reader.remaining_bytes() as usize);
        loop {
            let chunk = reader.read_chunk(4 * 1024 * 1024).await?;
            if chunk.is_empty() {
                break;
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    /// Zero-copy branch sealed segment descriptors from `source_topic` into `target_topic`
    /// up to optional `max_offset`, incrementing reference counts on shared segments.
    pub async fn branch_topic_segments(
        &self,
        source_topic: &str,
        target_topic: &str,
        max_offset: Option<u64>,
    ) -> Result<usize, PersistentStorageError> {
        let src = normalize_topic_path(source_topic);
        let dst = normalize_topic_path(target_topic);
        self.segment_catalog
            .metadata()
            .branch_topic_segments(&src, &dst, max_offset)
            .await
    }

    /// Return the highest durable offset (respecting `max_valid_offset` clamps) present in
    /// the topic's segment catalog, including segment 0.
    pub async fn max_durable_offset(
        &self,
        topic_name: &str,
    ) -> Result<Option<u64>, PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        let descriptors = self.segment_catalog.list_segments(&topic_path).await?;
        Ok(descriptors
            .into_iter()
            .filter(|d| d.completed)
            .map(|d| {
                d.max_valid_offset
                    .map_or(d.end_offset, |m| d.end_offset.min(m))
            })
            .max())
    }

    /// Flush locally hosted WAL frames for `topic_name` and export sealed segments when
    /// durable segment export is enabled for that topic.
    pub async fn flush_topic(&self, topic_name: &str) -> Result<(), PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        if let Some(wal) = self
            .topics
            .get(&topic_path)
            .map(|entry| entry.value().clone())
        {
            wal.flush().await?;
            if self.should_start_background_export()
                || self.cloud_tiered_topics.contains(&topic_path)
            {
                self.cut_and_export_topic_segments(&topic_path, &wal)
                    .await?;
            }
        }
        Ok(())
    }

    /// Open a read-only storage handle backed solely by durable history segments without creating
    /// local WAL files, clearing mobility state, or spawning exporter/deleter background tasks.
    pub async fn open_read_only_durable(
        &self,
        topic_name: &str,
    ) -> Result<Option<Arc<dyn PersistentStorage>>, PersistentStorageError> {
        let Some(durable_store) = self.current_durable_store() else {
            return Ok(None);
        };
        let topic_path = normalize_topic_path(topic_name);
        let descriptors = self.segment_catalog.list_segments(&topic_path).await?;
        if descriptors.is_empty() {
            return Ok(None);
        }
        let head_offset = descriptors
            .into_iter()
            .filter(|d| d.completed)
            .map(|d| {
                d.max_valid_offset
                    .map_or(d.end_offset, |m| d.end_offset.min(m))
                    .saturating_add(1)
            })
            .max()
            .unwrap_or(0);
        Ok(Some(Arc::new(ReadOnlyDurableStorage {
            durable_store,
            metadata: self.segment_catalog.metadata().clone(),
            topic_path,
            head_offset,
        })))
    }

    fn segment_export_interval_seconds(config: &StorageFactoryConfig) -> u64 {
        config.segment_export_interval_seconds.unwrap_or(300)
    }

    fn build_durable_store(config: &StorageFactoryConfig) -> Option<Arc<dyn DurableStore>> {
        config
            .durable_backend()
            .map(ObjStoreDurable::from_backend)
            .transpose()
            .expect("init durable store")
            .map(|store| Arc::new(store) as Arc<dyn DurableStore>)
    }

    fn build_deleter_config(config: &StorageFactoryConfig) -> Option<DeleterConfig> {
        config.retention.as_ref().map(|retention| DeleterConfig {
            check_interval_minutes: retention.check_interval_minutes,
            retention_time_minutes: retention.time_minutes,
            retention_size_mb: retention.size_mb,
        })
    }

    pub(crate) fn should_start_background_export(&self) -> bool {
        self.current_mode().uses_background_export()
    }

    fn should_run_retention_deleter(&self) -> bool {
        self.current_deleter_config().is_some()
    }

    /// Build or retrieve per-topic storage and start any required background services.
    ///
    /// Functional flow
    /// - Normalize the logical topic name into the metadata/storage path shape used internally.
    /// - Recover or create the topic WAL, including recovery start-offset resolution.
    /// - Clear any stale sealed mobility marker once the topic is actively owned again.
    /// - Start background segment export and retention tasks when the selected storage mode uses
    ///   them.
    /// - Wrap the WAL in `WalStorage`, optionally wiring durable-history reads and hot-cutover
    ///   behavior for sealed recovery.
    ///
    /// Important behavior
    /// - `resumed_from_sealed` enables `with_hot_cutover()`, which tells readers to prefer durable
    ///   history for the already-sealed prefix and use the hot WAL only for new local progress.
    /// - Export/deleter tasks are started once per topic and reused across repeated `for_topic()`
    ///   calls in the same process.
    pub async fn for_topic(
        &self,
        topic_name: &str,
    ) -> Result<Arc<dyn PersistentStorage>, PersistentStorageError> {
        self.for_topic_with_sync_mode(topic_name, None).await
    }

    /// Build or retrieve per-topic storage with an optional per-topic `WalSyncMode` override.
    pub async fn for_topic_with_sync_mode(
        &self,
        topic_name: &str,
        wal_sync_mode: Option<crate::WalSyncMode>,
    ) -> Result<Arc<dyn PersistentStorage>, PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        let (topic_wal, resolved_dir, ckpt_store, resumed_from_sealed, rotation_rx) = self
            .get_or_create_wal_with_sync_mode(&topic_path, wal_sync_mode)
            .await?;
        let durable_store = self.durable_store_for_topic()?;

        if let Some(ref dir) = resolved_dir {
            info!(
                target = "storage_factory",
                topic = %topic_path,
                wal_dir = %dir.display(),
                mode = ?self.current_mode(),
                metadata_root = %self.metadata_root,
                "created per-topic storage"
            );
            if let Err(e) = self.mobility_state.clear(&topic_path).await {
                warn!(
                    target = "storage_factory",
                    topic = %topic_path,
                    error = %e,
                    "failed to clear mobility state marker"
                );
            }
        }

        self.spawn_segment_exporter_if_needed(&topic_path, &topic_wal, durable_store.is_some());

        if self.should_run_retention_deleter() && !self.deleters.contains_key(&topic_path) {
            if let (Some(_dir), Some(cfg)) = (resolved_dir.clone(), self.current_deleter_config()) {
                let store = ckpt_store.clone().ok_or_else(|| {
                    PersistentStorageError::Other(
                        "retention deleter requires wal.dir for checkpoint state".to_string(),
                    )
                })?;
                let deleter = Deleter::new(
                    topic_path.clone(),
                    store,
                    self.segment_catalog.metadata().clone(),
                    cfg,
                )
                .with_writer_cmd_tx(topic_wal.writer_cmd_tx())
                .with_retention_floor(self.retention_floor.clone());
                let arc_del = Arc::new(deleter);
                let cancel = tokio_util::sync::CancellationToken::new();
                let handle = arc_del.clone().start_with_cancel(cancel.clone());
                self.deleters.insert(topic_path.clone(), handle);
                self.deleter_tokens.insert(topic_path.clone(), cancel);
            }
        }

        // --- Construct the 3 independent tiers ---

        // Hot Tier: local WAL (always present)
        let hot = WalStorage::from_wal(topic_wal);

        // Cold Tier: S3/Cloud durable history (optional)
        let cold = durable_store.map(|store| {
            DurableHistoryReader::new(
                store,
                self.segment_catalog.metadata().clone(),
                topic_path.clone(),
            )
        });

        // Warm Tier: Valkey stream reader + client (optional)
        let write_buffer_cfg = self.current_write_buffer_config();
        let warm = if let Some(ref wb_config) = write_buffer_cfg {
            let valkey_client = self.get_or_connect_valkey(wb_config).await?;

            // Spawn the rotation listener: WAL rotation → XTRIM old segments
            if let Some(rx) = rotation_rx {
                crate::valkey::rotation_listener::spawn_rotation_listener(
                    valkey_client.clone(),
                    topic_path.clone(),
                    wb_config.clone(),
                    rx,
                    self.segment_catalog.metadata().clone(),
                );
            }

            info!(
                topic = %topic_path,
                endpoints = ?wb_config.endpoints,
                "Valkey write buffer enabled for topic"
            );

            let reader = ValkeyStreamReader::new(valkey_client.clone(), &topic_path);
            Some((reader, valkey_client, wb_config.clone()))
        } else {
            None
        };

        // --- Construct the single orchestrator ---
        let mut tiered = TieredStorage::new(hot, warm, cold, topic_path.clone());
        if resumed_from_sealed {
            tiered = tiered.with_hot_cutover();
        }

        Ok(Arc::new(tiered))
    }

    /// Get or lazily connect the shared Valkey client.
    pub(super) async fn get_or_connect_valkey(
        &self,
        config: &crate::valkey::config::WriteBufferConfig,
    ) -> Result<Arc<ValkeyClient>, PersistentStorageError> {
        {
            let guard = self.valkey_client.read().await;
            if let Some(ref client) = *guard {
                return Ok(client.clone());
            }
        }
        let mut guard = self.valkey_client.write().await;
        if let Some(ref client) = *guard {
            return Ok(client.clone());
        }
        let client = ValkeyClient::connect(config)
            .await
            .map(Arc::new)
            .map_err(|e| {
                PersistentStorageError::Other(format!(
                    "failed to connect to Valkey write buffer: {}",
                    e
                ))
            })?;
        *guard = Some(client.clone());
        Ok(client)
    }

    pub async fn shutdown(&self) {
        for item in self.segment_exporter_tokens.iter() {
            item.value().cancel();
        }
        for item in self.deleter_tokens.iter() {
            item.value().cancel();
        }
        self.segment_exporters.clear();
        self.deleters.clear();
        self.segment_exporter_tokens.clear();
        self.deleter_tokens.clear();
    }

    pub async fn commit_info(
        &self,
        topic_name: &str,
    ) -> Result<CommitInfo, PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        let wal = match self.topics.get(&topic_path) {
            Some(w) => w.clone(),
            None => {
                return Err(PersistentStorageError::Other(
                    "no storage for topic".to_string(),
                ))
            }
        };

        Ok(CommitInfo {
            last_committed_offset: wal.last_committed_offset(),
            next_offset: wal.current_offset(),
        })
    }

    /// Seal a topic for ownership transfer or shutdown.
    ///
    /// Functional flow
    /// - Remove the WAL from the factory's active-topic map so no new callers reuse it.
    /// - Capture the last locally committed offset before shutdown.
    /// - Flush and stop the WAL plus any background exporter/deleter tasks.
    /// - Export any remaining local WAL data into durable segments when the mode supports sealed
    ///   segment export.
    /// - Clear local WAL state and persist a sealed mobility marker so the next owner can resume at
    ///   `last_committed_offset + 1`.
    ///
    /// The returned `SealInfo` reports the final local WAL boundary captured into sealed state.
    pub async fn seal(
        &self,
        topic_name: &str,
        broker_id: u64,
    ) -> Result<SealInfo, PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        self.sealed_resumed_topics.remove(&topic_path);
        let wal = match self.topics.remove(&topic_path) {
            Some((_, w)) => w,
            None => {
                return Err(PersistentStorageError::Other(
                    "no storage for topic".to_string(),
                ))
            }
        };

        let last_local_wal_offset = wal.last_committed_offset();
        wal.shutdown().await?;
        self.stop_topic_background_tasks(&topic_path).await;
        if self.current_mode().requires_separate_durable_backend() {
            self.export_topic_segments(&topic_path, &wal, true).await?;
            self.clear_topic_wal_state(&topic_path).await?;
        }

        let state = StorageStateSealed {
            sealed: true,
            last_committed_offset: last_local_wal_offset,
            broker_id,
            timestamp: chrono::Utc::now().timestamp() as u64,
        };
        self.mobility_state.store(&topic_path, &state).await?;

        Ok(SealInfo {
            last_committed_offset: last_local_wal_offset,
        })
    }

    /// Seal a topic whether or not its storage is open here. Safe to repeat, also after a
    /// seal that failed halfway.
    ///
    /// A sealed marker exists only until the topic is opened again, so finding one means
    /// there is nothing left to do. Otherwise the storage is opened first, so messages that
    /// exist only on this broker are exported too.
    pub async fn ensure_sealed(
        &self,
        topic_name: &str,
        broker_id: u64,
    ) -> Result<(), PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        if !self.topics.contains_key(&topic_path) {
            let state = self.mobility_state.load(&topic_path).await?;
            if state.is_some_and(|s| s.sealed) {
                return Ok(());
            }
            self.for_topic(topic_name).await?;
        }
        self.seal(topic_name, broker_id).await.map(|_| ())
    }

    /// Close a topic's local storage without sealing, exporting or deleting anything.
    ///
    /// Background tasks (segment exporter, retention deleter) are stopped first so none
    /// of them runs against a closed WAL, then the WAL is shut down (buffered frames are
    /// written). No metadata is written: used when the topic is released because another
    /// broker owns it now, and at shutdown when the broker keeps its topics.
    pub async fn close_topic(&self, topic_name: &str) -> Result<(), PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        self.stop_topic_background_tasks(&topic_path).await;
        self.sealed_resumed_topics.remove(&topic_path);
        if let Some((_, wal)) = self.topics.remove(&topic_path) {
            wal.shutdown().await?;
        }
        Ok(())
    }

    /// Remove all persistent state associated with a topic.
    ///
    /// Cleanup order
    /// - Stop and remove any live WAL instance for the topic.
    /// - Stop background export/deletion tasks so they do not race the cleanup.
    /// - Delete durable segment objects and their catalog metadata.
    /// - Delete any remaining local WAL directory state.
    ///
    /// This is the destructive full-cleanup path used when a topic's storage footprint should be
    /// removed completely, not just sealed for later recovery.
    pub async fn delete_storage_metadata(
        &self,
        topic_name: &str,
    ) -> Result<(), PersistentStorageError> {
        let topic_path = normalize_topic_path(topic_name);
        if let Some((_, wal)) = self.topics.remove(&topic_path) {
            wal.shutdown().await?;
        }
        self.stop_topic_background_tasks(&topic_path).await;
        self.delete_topic_durable_segments(&topic_path).await?;
        self.segment_catalog.delete_topic(&topic_path).await?;
        self.clear_topic_wal_state(&topic_path).await?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct ReadOnlyDurableStorage {
    durable_store: Arc<dyn DurableStore>,
    metadata: StorageMetadata,
    topic_path: String,
    head_offset: u64,
}

#[async_trait::async_trait]
impl PersistentStorage for ReadOnlyDurableStorage {
    async fn append_message(
        &self,
        _topic_name: &str,
        _msg: StreamMessage,
    ) -> Result<u64, PersistentStorageError> {
        Err(PersistentStorageError::Unsupported(
            "read-only durable storage does not support appends".to_string(),
        ))
    }

    async fn create_reader(
        &self,
        _topic_name: &str,
        start: StartPosition,
    ) -> Result<TopicStream, PersistentStorageError> {
        let start_offset = match start {
            StartPosition::Latest => self.head_offset,
            StartPosition::Offset(offset) => offset,
        };
        if start_offset >= self.head_offset {
            return Ok(Box::pin(tokio_stream::empty()));
        }
        let reader = DurableHistoryReader::new(
            self.durable_store.clone(),
            self.metadata.clone(),
            self.topic_path.clone(),
        );
        reader.read_range(start_offset, None).await
    }

    async fn ack_checkpoint(
        &self,
        _topic_name: &str,
        _up_to_offset: u64,
    ) -> Result<(), PersistentStorageError> {
        Ok(())
    }

    async fn flush(&self, _topic_name: &str) -> Result<(), PersistentStorageError> {
        Ok(())
    }

    fn current_offset(&self) -> u64 {
        self.head_offset
    }

    async fn earliest_offset(&self, _topic_name: &str) -> Result<u64, PersistentStorageError> {
        let reader = DurableHistoryReader::new(
            self.durable_store.clone(),
            self.metadata.clone(),
            self.topic_path.clone(),
        );
        Ok(reader
            .first_offset()
            .await?
            .unwrap_or(self.head_offset)
            .min(self.head_offset))
    }
}

/// Keeps completed segments that still hold offsets after `after_offset` (all of them
/// when `None`), sorted by `start_offset`.
fn completed_segments_after(
    mut descriptors: Vec<crate::SegmentDescriptor>,
    after_offset: Option<u64>,
) -> Vec<crate::SegmentDescriptor> {
    descriptors.retain(|d| d.completed && after_offset.map_or(true, |a| d.end_offset > a));
    descriptors.sort_by_key(|d| d.start_offset);
    descriptors
}

#[cfg(test)]
mod segment_listing_tests {
    use super::completed_segments_after;
    use crate::SegmentDescriptor;

    fn seg(start: u64, end: u64, completed: bool) -> SegmentDescriptor {
        SegmentDescriptor {
            segment_id: format!("data-{start}-{end}.dnb1"),
            start_offset: start,
            end_offset: end,
            size: 1,
            etag: None,
            created_at: 1,
            completed,
            offset_index: None,
            ref_count: 1,
            object_topic: None,
            max_valid_offset: None,
        }
    }

    fn starts(segs: &[SegmentDescriptor]) -> Vec<u64> {
        segs.iter().map(|d| d.start_offset).collect()
    }

    #[test]
    fn none_includes_segment_zero() {
        let segs = vec![seg(10, 19, true), seg(0, 9, true), seg(20, 29, false)];
        assert_eq!(starts(&completed_segments_after(segs, None)), vec![0, 10]);
    }

    #[test]
    fn some_offset_returns_only_later_segments() {
        let segs = vec![seg(0, 9, true), seg(10, 19, true), seg(20, 29, true)];
        assert_eq!(
            starts(&completed_segments_after(segs.clone(), Some(9))),
            vec![10, 20]
        );
        // Offset 0 was processed: segment 0 still holds offsets 1..=9.
        assert_eq!(
            starts(&completed_segments_after(segs.clone(), Some(0))),
            vec![0, 10, 20]
        );
        // A checkpoint inside a segment keeps that segment.
        assert_eq!(
            starts(&completed_segments_after(segs.clone(), Some(15))),
            vec![10, 20]
        );
        assert!(completed_segments_after(segs, Some(29)).is_empty());
    }
}
