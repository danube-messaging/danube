#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use danube_core::metadata::{MemoryStore, MetadataStore};
    use tempfile::TempDir;

    use crate::checkpoint::{CheckpointStore, WalCheckpoint};
    use crate::metadata::{SegmentDescriptor, StorageMetadata};
    use crate::wal::deleter::{Deleter, DeleterConfig};

    // Helper to create a small file and return its PathBuf and size
    async fn touch_file(dir: &PathBuf, name: &str, bytes: &[u8]) -> PathBuf {
        let p = dir.join(name);
        tokio::fs::write(&p, bytes).await.expect("write file");
        p
    }

    async fn build_metadata() -> StorageMetadata {
        let mem = MemoryStore::new().await.expect("memory store");
        let mem_arc: Arc<dyn MetadataStore> = Arc::new(mem);
        StorageMetadata::new(mem_arc, "/danube".to_string())
    }

    async fn seed_durable_segment(
        metadata: &StorageMetadata,
        topic_path: &str,
        start_offset: u64,
        end_offset: u64,
    ) {
        let start_padded = format!("{:020}", start_offset);
        let segment = SegmentDescriptor {
            segment_id: format!("data-{}-seed.dnb1", start_offset),
            start_offset,
            end_offset,
            size: 0,
            etag: None,
            created_at: 0,
            completed: true,
            offset_index: None,
            ref_count: 1,
            object_topic: None,
            max_valid_offset: None,
        };
        metadata
            .put_segment_descriptor(topic_path, &start_padded, &segment)
            .await
            .expect("seed segment descriptor");
        metadata
            .put_current_segment(topic_path, &start_padded)
            .await
            .expect("seed current segment");
    }

    /// Test: Deleter respects uploader safety watermark
    ///
    /// Purpose
    /// - Ensure the deleter never deletes files at or after the uploader's current file
    ///   (`seq >= last_read_file_seq`).
    ///
    /// Flow
    /// - Create rotated files with seq=1 and seq=2, and an active file seq=3.
    /// - Set uploader watermark `last_read_file_seq=2` (so only seq 1 is strictly older).
    /// - Enable time-based retention to trigger deletion and run one deleter cycle.
    ///
    /// Expected
    /// - Only seq 1 is deleted; seq 2 remains.
    /// - `start_offset` advances to the `first_offset` of the oldest remaining file (seq 2).
    #[tokio::test]
    async fn test_deleter_respects_safety_seq_watermark() {
        // Setup temp directory and checkpoint store
        let tmp = TempDir::new().expect("temp dir");
        let root = tmp.path().to_path_buf();
        let wal_ckpt_path = root.join("wal.ckpt");
        let store = std::sync::Arc::new(CheckpointStore::new(wal_ckpt_path));

        // Create two rotated files: seq 1 and seq 2, active file seq 3
        let f1 = touch_file(&root, "wal.1.log", b"a").await;
        let f2 = touch_file(&root, "wal.2.log", b"b").await;
        let active = touch_file(&root, "wal.3.log", b"c").await;

        let wal_ckpt = WalCheckpoint {
            start_offset: 0,
            last_offset: 0,
            file_seq: 3,
            file_path: active.to_string_lossy().into_owned(),
            rotated_files: vec![(1, f1.clone(), 0), (2, f2.clone(), 10)],
            active_file_name: Some("wal.3.log".into()),
            last_rotation_at: None,
            active_file_first_offset: Some(20),
        };
        store.update_wal(&wal_ckpt).await.expect("update wal");

        // Set uploader watermark so only the first rotated file's inferred range is fully durable.
        let metadata = build_metadata().await;
        seed_durable_segment(&metadata, "ns/topic", 0, 9).await;

        // Configure deleter with time-based retention (0 minutes) to trigger deletion of eligible files
        let cfg = DeleterConfig {
            check_interval_minutes: 5,
            retention_time_minutes: Some(0),
            retention_size_mb: None,
        };
        let deleter = std::sync::Arc::new(Deleter::new(
            "ns/topic".into(),
            store.clone(),
            metadata,
            cfg,
        ));

        // Run cycle: only seq 1 is eligible.
        deleter.run_cycle().await.expect("run cycle");

        // Reload wal checkpoint and assert that seq 1 was removed, seq 2 remains
        let wal_after = store.get_wal().await.expect("wal after");
        assert_eq!(wal_after.rotated_files.len(), 1);
        assert_eq!(wal_after.rotated_files[0].0, 2);
        assert_eq!(
            wal_after.start_offset, 10,
            "start_offset should advance to first_offset of seq 2"
        );
    }

    /// Test: Deleter size-based pruning removes rotated files deterministically
    ///
    /// Purpose
    /// - Validate size-based retention deletes oldest rotated files until the total
    ///   rotated size is within the configured limit.
    ///
    /// Flow
    /// - Create rotated files seq 1 (2 bytes) and seq 2 (3 bytes); active seq 3.
    /// - Set uploader watermark beyond both files to make them eligible.
    /// - Configure `retention_size_mb = 0` so any candidate is considered old.
    /// - Run one deleter cycle.
    ///
    /// Expected
    /// - All rotated files are deleted.
    /// - `start_offset` falls back to `active_file_first_offset` when no rotated files remain.
    #[tokio::test]
    async fn test_deleter_size_based_prunes_oldest_until_under_limit() {
        let tmp = TempDir::new().expect("temp dir");
        let root = tmp.path().to_path_buf();
        let store = std::sync::Arc::new(CheckpointStore::new(root.join("wal.ckpt")));

        // Rotated: seq 1 (2 bytes), seq 2 (3 bytes), active seq 3
        let f1 = touch_file(&root, "wal.1.log", b"aa").await; // 2 bytes
        let f2 = touch_file(&root, "wal.2.log", b"bbb").await; // 3 bytes
        let active = touch_file(&root, "wal.3.log", b"cccc").await;

        store
            .update_wal(&WalCheckpoint {
                start_offset: 0,
                last_offset: 0,
                file_seq: 3,
                file_path: active.to_string_lossy().into_owned(),
                rotated_files: vec![(1, f1.clone(), 0), (2, f2.clone(), 5)],
                active_file_name: Some("wal.3.log".into()),
                last_rotation_at: None,
                active_file_first_offset: Some(8),
            })
            .await
            .expect("update wal");
        let metadata = build_metadata().await;
        seed_durable_segment(&metadata, "ns/topic", 0, 999).await;

        // Force pruning of all rotated files by setting retention_size_mb to 0 MB (0 bytes).
        let cfg = DeleterConfig {
            check_interval_minutes: 5,
            retention_time_minutes: None,
            retention_size_mb: Some(0),
        };
        let deleter = std::sync::Arc::new(Deleter::new(
            "ns/topic".into(),
            store.clone(),
            metadata,
            cfg,
        ));
        deleter.run_cycle().await.expect("run");

        let after = store.get_wal().await.expect("wal after");
        assert_eq!(
            after.rotated_files.len(),
            0,
            "all rotated files pruned due to size limit 0 MB"
        );
        assert_eq!(
            after.start_offset, 8,
            "falls back to active_file_first_offset when no rotated files remain"
        );
    }

    /// Test: Deleter time-based pruning removes rotated files older than threshold
    ///
    /// Purpose
    /// - Validate that time-based retention prunes files whose age exceeds the threshold.
    ///
    /// Flow
    /// - Create a rotated file (seq 1) and an active file (seq 2).
    /// - Set uploader watermark to make the rotated file eligible.
    /// - Configure `retention_time_minutes = 0` so any candidate is considered old.
    /// - Run one deleter cycle.
    ///
    /// Expected
    /// - Rotated files are deleted.
    /// - `start_offset` falls back to the active file's first offset when no rotated remain.
    #[tokio::test]
    async fn test_deleter_time_based_prunes_when_age_exceeds() {
        let tmp = TempDir::new().expect("temp dir");
        let root = tmp.path().to_path_buf();
        let store = std::sync::Arc::new(CheckpointStore::new(root.join("wal.ckpt")));

        let f1 = touch_file(&root, "wal.1.log", b"x").await;
        let active = touch_file(&root, "wal.2.log", b"y").await;

        store
            .update_wal(&WalCheckpoint {
                start_offset: 0,
                last_offset: 0,
                file_seq: 2,
                file_path: active.to_string_lossy().into_owned(),
                rotated_files: vec![(1, f1.clone(), 0)],
                active_file_name: Some("wal.2.log".into()),
                last_rotation_at: None,
                active_file_first_offset: Some(10),
            })
            .await
            .expect("wal");
        let metadata = build_metadata().await;
        seed_durable_segment(&metadata, "ns/topic", 0, 999).await;

        // Set retention_time_minutes = 0 to treat any file as older than threshold
        let cfg = DeleterConfig {
            check_interval_minutes: 5,
            retention_time_minutes: Some(0),
            retention_size_mb: None,
        };
        let deleter = std::sync::Arc::new(Deleter::new(
            "ns/topic".into(),
            store.clone(),
            metadata,
            cfg,
        ));
        deleter.run_cycle().await.expect("run");

        let after = store.get_wal().await.expect("after");
        assert!(
            after.rotated_files.is_empty(),
            "rotated should be pruned by time"
        );
        assert_eq!(
            after.start_offset, 10,
            "start_offset uses active file when no rotated"
        );
    }

    /// Test: Deleter handles file system errors gracefully (missing file)
    ///
    /// Purpose
    /// - Validate that if a rotated file is missing on disk, the deleter does not crash and does not corrupt checkpoints.
    ///
    /// Flow
    /// - Create a WAL checkpoint that references a rotated file path that does not exist.
    /// - Set uploader watermark and an aggressive time-based retention to attempt deletion.
    /// - Run one deleter cycle.
    ///
    /// Expected
    /// - Checkpoint remains unchanged (rotated file still referenced) since deletion failed.
    /// - No panic occurs; the operation completes with Ok(()) and logs an error internally.
    #[tokio::test]
    async fn test_deleter_handles_missing_file_gracefully() {
        let tmp = TempDir::new().expect("temp dir");
        let root = tmp.path().to_path_buf();
        let store = std::sync::Arc::new(CheckpointStore::new(root.join("wal.ckpt")));

        // Reference a non-existent rotated file (seq 1)
        let missing_path = root.join("wal.1.log");
        let active = touch_file(&root, "wal.2.log", b"active").await;

        store
            .update_wal(&WalCheckpoint {
                start_offset: 0,
                last_offset: 0,
                file_seq: 2,
                file_path: active.to_string_lossy().into_owned(),
                rotated_files: vec![(1, missing_path.clone(), 0)],
                active_file_name: Some("wal.2.log".into()),
                last_rotation_at: None,
                active_file_first_offset: Some(10),
            })
            .await
            .expect("wal");
        let metadata = build_metadata().await;
        seed_durable_segment(&metadata, "ns/topic", 0, 999).await;

        let cfg = DeleterConfig {
            check_interval_minutes: 5,
            retention_time_minutes: Some(0),
            retention_size_mb: None,
        };
        let deleter = std::sync::Arc::new(Deleter::new(
            "ns/topic".into(),
            store.clone(),
            metadata,
            cfg,
        ));
        // Should not panic; deletion of missing file should be handled gracefully
        deleter.run_cycle().await.expect("run");

        // Rotated file remains referenced since deletion failed; start_offset unchanged
        let after = store.get_wal().await.expect("after");
        assert_eq!(
            after.rotated_files.len(),
            1,
            "missing file should not be removed from checkpoint"
        );
        assert_eq!(after.rotated_files[0].0, 1);
        assert_eq!(
            after.start_offset, 0,
            "start_offset should not advance on failed deletion"
        );
    }

    #[tokio::test]
    async fn test_deleter_syncs_with_live_writer_without_clobbering() {
        use crate::wal::{Wal, WalConfig, WalSyncMode};
        use danube_core::message::{MessageID, StreamMessage};
        use std::collections::HashMap;

        let tmp = TempDir::new().expect("temp dir");
        let root = tmp.path().to_path_buf();
        let store = std::sync::Arc::new(CheckpointStore::new(root.join("wal.ckpt")));

        let cfg = WalConfig {
            dir: Some(root.clone()),
            file_name: Some("wal.0.log".to_string()),
            cache_capacity: Some(4),
            flush_interval_ms: Some(50),
            flush_max_batch_bytes: Some(1024),
            rotate_max_bytes: Some(256),
            rotate_max_seconds: None,
            sync_mode: Some(WalSyncMode::OsCacheFlush),
        };
        let (wal, _rot_rx) = Wal::with_config_with_store(cfg, Some(store.clone()), None)
            .await
            .expect("wal init");

        for i in 0..20u64 {
            let msg = StreamMessage {
                request_id: i,
                msg_id: MessageID {
                    producer_id: 1,
                    topic_name: "/default/prune".to_string(),
                    broker_addr: "localhost:6650".to_string(),
                    topic_offset: 0,
                },
                payload: vec![b'x'; 128].into(),
                publish_time: 1000 + i,
                producer_name: "p1".to_string(),
                subscription_name: None,
                attributes: HashMap::new(),
                schema_id: None,
                schema_version: None,
                routing_key: None,
                delivery_count: 0,
            };
            wal.append(&msg).await.expect("append");
        }
        wal.rotate().await.expect("rotate");

        let before = store.get_wal().await.expect("ckpt before");
        assert!(
            before.rotated_files.len() >= 2,
            "expected multiple rotated files"
        );
        let first_seq = before.rotated_files[0].0;
        let expected_durable_end = before.rotated_files[1].2;

        let metadata = build_metadata().await;
        seed_durable_segment(&metadata, "/default/prune", 0, expected_durable_end).await;

        let deleter = std::sync::Arc::new(
            Deleter::new(
                "/default/prune".into(),
                store.clone(),
                metadata,
                DeleterConfig {
                    check_interval_minutes: 5,
                    retention_time_minutes: Some(0),
                    retention_size_mb: None,
                },
            )
            .with_writer_cmd_tx(wal.writer_cmd_tx()),
        );

        deleter.run_cycle().await.expect("deleter run_cycle");

        // Append and flush more data through the live writer to verify writer doesn't resurrect deleted files or reset start_offset
        let extra = StreamMessage {
            request_id: 99,
            msg_id: MessageID {
                producer_id: 1,
                topic_name: "/default/prune".to_string(),
                broker_addr: "localhost:6650".to_string(),
                topic_offset: 0,
            },
            payload: vec![b'y'; 64].into(),
            publish_time: 2000,
            producer_name: "p1".to_string(),
            subscription_name: None,
            attributes: HashMap::new(),
            schema_id: None,
            schema_version: None,
            routing_key: None,
            delivery_count: 0,
        };
        wal.append(&extra).await.expect("extra append");
        wal.flush().await.expect("flush");

        let after = store.get_wal().await.expect("ckpt after");
        assert!(
            after
                .rotated_files
                .iter()
                .all(|(seq, _, _)| *seq != first_seq),
            "pruned file seq {} must not be resurrected by writer flush",
            first_seq
        );
        assert!(
            after.start_offset > 0,
            "start_offset should remain > 0 after subsequent writer flush, got {}",
            after.start_offset
        );
        wal.shutdown().await.expect("shutdown");
    }

    // ---- Retention floor (edge nodes: the replication checkpoint) ----

    #[derive(Debug)]
    struct FixedFloor(Option<u64>);

    #[async_trait::async_trait]
    impl crate::RetentionFloor for FixedFloor {
        async fn removable_up_to(&self, topic_path: &str) -> Option<u64> {
            assert_eq!(topic_path, "edge1/ingest");
            self.0
        }
    }

    /// Two rotated files (offsets 0-9 and 10-19), the active one from 20,
    /// and a deleter that removes every candidate (time retention 0).
    async fn edge_wal(root: &PathBuf) -> (Arc<CheckpointStore>, Deleter) {
        let store = Arc::new(CheckpointStore::new(root.join("wal.ckpt")));
        let f1 = touch_file(root, "wal.1.log", b"a").await;
        let f2 = touch_file(root, "wal.2.log", b"b").await;
        let active = touch_file(root, "wal.3.log", b"c").await;
        store
            .update_wal(&WalCheckpoint {
                start_offset: 0,
                last_offset: 25,
                file_seq: 3,
                file_path: active.to_string_lossy().into_owned(),
                rotated_files: vec![(1, f1, 0), (2, f2, 10)],
                active_file_name: Some("wal.3.log".into()),
                last_rotation_at: None,
                active_file_first_offset: Some(20),
            })
            .await
            .unwrap();
        let cfg = DeleterConfig {
            check_interval_minutes: 5,
            retention_time_minutes: Some(0),
            retention_size_mb: None,
        };
        let deleter = Deleter::new(
            "edge1/ingest".into(),
            store.clone(),
            build_metadata().await,
            cfg,
        );
        (store, deleter)
    }

    fn slot(floor: Option<u64>) -> crate::retention_floor::RetentionFloorSlot {
        let floor: Arc<dyn crate::RetentionFloor> = Arc::new(FixedFloor(floor));
        Arc::new(std::sync::RwLock::new(Some(floor)))
    }

    async fn rotated_seqs(store: &CheckpointStore) -> Vec<u64> {
        let wal = store.get_wal().await.unwrap();
        wal.rotated_files.iter().map(|(seq, ..)| *seq).collect()
    }

    #[tokio::test]
    async fn without_a_floor_or_durable_segment_nothing_is_removed() {
        // Before Stage 3 every edge WAL grew like this until the disk filled.
        let tmp = TempDir::new().unwrap();
        let (store, deleter) = edge_wal(&tmp.path().to_path_buf()).await;
        deleter.run_cycle().await.unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![1, 2]);
    }

    #[tokio::test]
    async fn a_floor_removes_only_files_wholly_at_or_below_it() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().to_path_buf();
        let (store, deleter) = edge_wal(&root).await;
        // Replicated up to 15: file 2 (10-19) is only half sent.
        deleter
            .with_retention_floor(slot(Some(15)))
            .run_cycle()
            .await
            .unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![2]);
        assert_eq!(store.get_wal().await.unwrap().start_offset, 10);
        assert!(!root.join("wal.1.log").exists());
        assert!(root.join("wal.2.log").exists());
    }

    #[tokio::test]
    async fn a_floor_at_the_last_offset_of_a_file_frees_it() {
        let tmp = TempDir::new().unwrap();
        let (store, deleter) = edge_wal(&tmp.path().to_path_buf()).await;
        deleter
            .with_retention_floor(slot(Some(19)))
            .run_cycle()
            .await
            .unwrap();
        assert!(rotated_seqs(&store).await.is_empty());
        assert_eq!(store.get_wal().await.unwrap().start_offset, 20);
    }

    #[tokio::test]
    async fn nothing_replicated_yet_keeps_everything() {
        let tmp = TempDir::new().unwrap();
        let (store, deleter) = edge_wal(&tmp.path().to_path_buf()).await;
        deleter
            .with_retention_floor(slot(None))
            .run_cycle()
            .await
            .unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![1, 2]);
    }

    #[tokio::test]
    async fn the_floor_wins_over_durable_segments() {
        let tmp = TempDir::new().unwrap();
        let (store, deleter) = edge_wal(&tmp.path().to_path_buf()).await;
        seed_durable_segment(&deleter.metadata_for_test(), "edge1/ingest", 0, 19).await;
        deleter
            .with_retention_floor(slot(Some(9)))
            .run_cycle()
            .await
            .unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![2]);
    }

    #[tokio::test]
    async fn a_floor_installed_after_the_deleter_started_applies() {
        let tmp = TempDir::new().unwrap();
        let (store, deleter) = edge_wal(&tmp.path().to_path_buf()).await;
        let shared: crate::retention_floor::RetentionFloorSlot = Default::default();
        let deleter = deleter.with_retention_floor(shared.clone());
        deleter.run_cycle().await.unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![1, 2]);

        let floor: Arc<dyn crate::RetentionFloor> = Arc::new(FixedFloor(Some(9)));
        *shared.write().unwrap() = Some(floor);
        deleter.run_cycle().await.unwrap();
        assert_eq!(rotated_seqs(&store).await, vec![2]);
    }
}
