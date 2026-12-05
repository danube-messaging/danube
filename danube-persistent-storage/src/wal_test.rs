#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use crate::wal::{Wal, WalConfig};
    use danube_core::message::{MessageID, StreamMessage};
    use danube_core::storage::PersistentStorageError;
    use tempfile::TempDir;
    use tokio::time::{timeout, Duration};
    use tokio_stream::StreamExt;

    fn make_message(i: u64) -> StreamMessage {
        StreamMessage {
            request_id: i,
            msg_id: MessageID {
                producer_id: 1,
                topic_name: "t".to_string(),
                broker_addr: "b".to_string(),
                topic_offset: 0,
            },
            payload: format!("msg-{i}").into_bytes().into(),
            publish_time: i,
            producer_name: "p".to_string(),
            subscription_name: None,
            attributes: HashMap::new(),
            schema_id: None,
            schema_version: None,
            routing_key: None,
            delivery_count: 0,
        }
    }

    /// `delivery_count` is set only on delivery: it is not part of the stored
    /// format, so WAL files and segments written before it existed still decode,
    /// and a stored message never carries a count.
    #[test]
    fn delivery_count_is_not_stored() {
        let config = bincode::config::standard();
        let stored = bincode::serde::encode_to_vec(make_message(1), config).unwrap();
        let mut counted = make_message(1);
        counted.delivery_count = 9;
        let with_count = bincode::serde::encode_to_vec(&counted, config).unwrap();
        assert_eq!(stored, with_count, "the stored bytes must not change");

        let (decoded, _): (StreamMessage, usize) =
            bincode::serde::decode_from_slice(&with_count, config).unwrap();
        assert_eq!(decoded.delivery_count, 0);
        assert_eq!(decoded.payload, counted.payload);
    }

    /// Test: reading from the current head delivers only messages appended after subscription
    ///
    /// Purpose
    /// - Validate the semantics of `StartPosition::Latest`, mapped to `tail_reader(current_offset)`.
    /// - Ensure that only messages appended after subscription are delivered.
    ///
    /// Flow
    /// - Create WAL, subscribe with `current_offset`.
    /// - Append three messages after subscribing.
    ///
    /// Expected
    /// - The reader yields exactly the three appended payloads (msg-0, msg-1, msg-2) and nothing from before.
    #[tokio::test]
    async fn test_latest_live_only() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;

        // Subscribe with Latest semantics (from now)
        let current = wal.current_offset();
        let mut stream = wal.tail_reader(current).await?;

        // Append three messages after subscription
        for i in 0..3u64 {
            wal.append(&make_message(i)).await?;
        }

        // Expect to receive only the three messages appended after subscribing
        let mut got = Vec::new();
        while got.len() < 3 {
            let next_item = timeout(Duration::from_secs(5), stream.next())
                .await
                .map_err(|_| "timeout waiting for next message")?;
            if let Some(Ok(msg)) = next_item {
                got.push(msg.payload);
            }
        }

        assert_eq!(
            got,
            vec![b"msg-0".to_vec(), b"msg-1".to_vec(), b"msg-2".to_vec()]
        );
        Ok(())
    }

    /// Test: Cache streaming in batches (bounded lock time) from within cache range
    ///
    /// Purpose
    /// - Validate the batched cache streaming logic implemented in `wal/cache.rs::build_cache_stream`.
    /// - Ensure short lock hold time and correct ordering without materializing full snapshots.
    ///
    /// Flow
    /// - Append 1500 messages to populate cache.
    /// - Start reading from `n-100` to ensure we stream entirely from cache.
    ///
    /// Expected
    /// - We receive exactly 100 messages, offsets `[n-100 .. n)`, in order, with correct `topic_offset`.
    #[tokio::test]
    async fn test_cache_streaming_batches() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;

        // Append enough messages to span multiple cache batches (batch=512 in impl)
        let n = 1500u64;
        for i in 0..n {
            wal.append(&make_message(i)).await?;
        }

        // Start from within cache to force cache path
        let start = n - 100;
        let mut stream = wal.tail_reader(start).await?;
        let mut got_offs = Vec::new();
        while let Some(item) = timeout(Duration::from_secs(10), stream.next())
            .await
            .map_err(|_| "timeout cache batches")?
        {
            let msg = item?;
            got_offs.push(msg.msg_id.topic_offset);
            if got_offs.len() == 100 {
                break;
            }
        }

        assert_eq!(got_offs.len(), 100);
        for (i, off) in got_offs.into_iter().enumerate() {
            assert_eq!(off, start + i as u64);
        }
        Ok(())
    }

    /// Test: Stateful transitions Files → Cache → Live in a single WAL instance
    ///
    /// Purpose
    /// - Validate dynamic phase transitions coordinated by `StatefulReader`.
    /// - Ensure replay from Files, then Cache, then transition to Live and receive newly appended items.
    ///
    /// Flow
    /// - Configure small rotation threshold and append 100 messages (triggering file replay + cache fill).
    /// - Read from 0 and consume 100 messages (Files→Cache).
    /// - Append three new messages and ensure they are delivered via the Live phase.
    ///
    /// Expected
    /// - First 100 offsets `[0..100)` delivered in order.
    /// - Then offsets `100, 101, 102` delivered via live broadcast.
    #[tokio::test]
    async fn test_stateful_transitions_files_cache_live() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        // Force rotation to ensure file replay exists
        let wal = make_wal_with_dir(&dir, Some(1024)).await?;

        // Append enough to cause rotation and fill cache
        let n = 100u64;
        for i in 0..n {
            wal.append(&make_message(i)).await?;
        }

        // Start from 0 to trigger Files phase, then Cache, then Live
        let mut stream = wal.tail_reader(0).await?;

        // Consume first n messages (Files + Cache)
        let mut offs = Vec::new();
        while let Some(item) = timeout(Duration::from_secs(20), stream.next())
            .await
            .map_err(|_| "timeout initial replay")?
        {
            let msg = item?;
            offs.push(msg.msg_id.topic_offset);
            if offs.len() == n as usize {
                break;
            }
        }
        assert_eq!(offs.len(), n as usize);
        for (i, off) in offs.into_iter().enumerate() {
            assert_eq!(off, i as u64);
        }

        // Now append a few more to validate transition to Live
        for i in n..n + 3 {
            wal.append(&make_message(i)).await?;
        }

        let mut live_offs = Vec::new();
        while let Some(item) = timeout(Duration::from_secs(10), stream.next())
            .await
            .map_err(|_| "timeout live replay")?
        {
            let msg = item?;
            live_offs.push(msg.msg_id.topic_offset);
            if live_offs.len() == 3 {
                break;
            }
        }
        assert_eq!(live_offs, vec![n, n + 1, n + 2]);
        Ok(())
    }

    /// Test: Cache refill before live
    ///
    /// Purpose
    /// - Validate that when the cache appears exhausted, the reader first attempts a quick
    ///   cache refill from `last_yielded + 1` before transitioning to live, avoiding gaps.
    ///
    /// Flow
    /// - Create a WAL with a small cache capacity to narrow the cache window.
    /// - Append 5 messages [0..5) and start a reader from 0 (cache path).
    /// - Shortly after streaming starts, append another 5 messages [5..10).
    ///
    /// Expected
    /// - The stream yields offsets [0..10) in order with no gaps or duplicates, regardless of whether
    ///   the last items come from a cache refill or live.
    #[tokio::test]
    async fn test_cache_refill_before_live() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        // Use a small cache to increase likelihood of hitting the boundary
        let cfg = WalConfig {
            dir: Some(dir.clone()),
            file_name: Some("wal.log".to_string()),
            cache_capacity: Some(16),
            flush_interval_ms: Some(1),
            flush_max_batch_bytes: Some(1024),
            rotate_max_bytes: None,
            rotate_max_seconds: None,
            sync_mode: None,
        };
        let wal = Wal::with_config(cfg).await?;

        // Prime cache with 5 messages
        for i in 0..5u64 {
            wal.append(&make_message(i)).await?;
        }

        // Start reader from 0 (cache path)
        let mut stream = wal.tail_reader(0).await?;

        // Append more soon after starting to read
        let wal_clone = wal.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            for i in 5..10u64 {
                let _ = wal_clone.append(&make_message(i)).await;
            }
        });

        // Collect first 10 offsets and assert continuity
        let mut offs = Vec::new();
        while let Some(item) = timeout(Duration::from_secs(10), stream.next())
            .await
            .map_err(|_| "timeout collecting refill boundary")?
        {
            let msg = item?;
            offs.push(msg.msg_id.topic_offset);
            if offs.len() == 10 {
                break;
            }
        }

        assert_eq!(offs.len(), 10, "expected 10 messages");
        for (i, off) in offs.into_iter().enumerate() {
            assert_eq!(off, i as u64);
        }
        Ok(())
    }

    async fn make_wal_with_dir(
        dir: &PathBuf,
        rotate_max_bytes: Option<u64>,
    ) -> Result<Wal, PersistentStorageError> {
        let cfg = WalConfig {
            dir: Some(dir.clone()),
            file_name: Some("wal.log".to_string()),
            cache_capacity: Some(1024),
            flush_interval_ms: Some(1),
            flush_max_batch_bytes: Some(1024),
            rotate_max_bytes,
            rotate_max_seconds: None,
            sync_mode: None,
        };
        Wal::with_config(cfg).await
    }

    #[tokio::test]
    async fn test_file_backed_startup_fails_for_invalid_wal_path(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let cfg = WalConfig {
            dir: Some(tmp.path().to_path_buf()),
            file_name: Some(".".to_string()),
            cache_capacity: Some(16),
            flush_interval_ms: Some(1),
            flush_max_batch_bytes: Some(1024),
            rotate_max_bytes: None,
            rotate_max_seconds: None,
            sync_mode: None,
        };

        let err = Wal::with_config(cfg).await;
        assert!(
            err.is_err(),
            "invalid file-backed wal path should fail during startup"
        );

        Ok(())
    }

    /// Test: WAL file replay (fresh reader over existing WAL directory)
    ///
    /// Purpose
    /// - Validate that frames appended and flushed by a writer can be replayed by a fresh
    ///   WAL instance pointing to the same directory.
    /// - Ensures correctness of persisted on-disk format and the reader replay path.
    ///
    /// Flow
    /// - Create a writer WAL, append 3 messages, shutdown (flush to disk).
    /// - Create a new reader WAL over the same directory and call `tail_reader(0)`.
    ///
    /// Expected
    /// - The reader yields exactly the 3 payloads in order: msg-0, msg-1, msg-2, then tails live.
    #[tokio::test]
    async fn test_wal_file_replay_all() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let writer = make_wal_with_dir(&dir, None).await?;
        for i in 0..3u64 {
            writer.append(&make_message(i)).await?;
        }
        writer.shutdown().await?;

        // New reader instance
        let reader = make_wal_with_dir(&dir, None).await?;
        let mut stream = reader.tail_reader(0).await?;
        let mut got = Vec::new();
        while got.len() < 3 {
            let next_item = timeout(Duration::from_secs(5), stream.next())
                .await
                .map_err(|_| "timeout waiting for next message")?;
            match next_item {
                Some(item) => {
                    let msg = item?;
                    got.push(msg.payload);
                }
                None => break,
            }
        }
        assert_eq!(
            got,
            vec![b"msg-0".to_vec(), b"msg-1".to_vec(), b"msg-2".to_vec()]
        );
        Ok(())
    }

    /// Test: WAL file replay from an offset
    ///
    /// Purpose
    /// - Validate that `tail_reader(from_offset)` replays only persisted/cached messages with
    ///   offsets >= `from_offset` before switching to live tailing.
    ///
    /// Flow
    /// - Create writer WAL, append 5 messages, shutdown (flush).
    /// - Create reader WAL over same directory, call `tail_reader(3)`.
    ///
    /// Expected
    /// - The first two items from the stream are payloads for offsets 3 and 4: msg-3, msg-4.
    ///   Afterwards the stream would switch to live (not asserted here).
    #[tokio::test]
    async fn test_wal_file_replay_from_offset() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let writer = make_wal_with_dir(&dir, None).await?;
        for i in 0..5u64 {
            writer.append(&make_message(i)).await?;
        }
        writer.shutdown().await?;

        let reader = make_wal_with_dir(&dir, None).await?;
        let mut stream = reader.tail_reader(3).await?;
        let first = timeout(Duration::from_secs(5), stream.next())
            .await
            .map_err(|_| "timeout waiting for first message")?
            .unwrap()?;
        let second = timeout(Duration::from_secs(5), stream.next())
            .await
            .map_err(|_| "timeout waiting for second message")?
            .unwrap()?;
        assert_eq!(first.payload.as_ref(), b"msg-3");
        assert_eq!(second.payload.as_ref(), b"msg-4");
        Ok(())
    }

    /// Test: Append N messages and tail from offset 0
    ///
    /// Purpose
    /// - Validate end-to-end in-memory cache + file path by appending N messages
    ///   and reading them in order from offset 0.
    ///
    /// Flow
    /// - Create a WAL with a temp dir, append 20 messages, shutdown (flush),
    ///   then `tail_reader(0)` and collect exactly 20 messages.
    ///
    /// Expected
    /// - We receive 20 messages; each message payload is msg-i, and the injected
    ///   `msg_id.topic_offset` equals i (the WAL offset assigned during append).
    #[tokio::test]
    async fn test_append_and_tail_from_zero() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;

        let n = 20u64;
        for i in 0..n {
            let m = make_message(i);
            wal.append(&m).await?;
        }

        // Ensure data is flushed
        wal.shutdown().await?;

        // Read from offset 0 and collect all
        let mut stream = wal.tail_reader(0).await?;
        let mut got: Vec<StreamMessage> = Vec::new();
        while let Some(item) = stream.next().await {
            let msg = item?;
            got.push(msg);
            if got.len() == n as usize {
                break;
            }
        }

        assert_eq!(got.len(), n as usize);
        for (i, msg) in got.into_iter().enumerate() {
            assert_eq!(msg.payload, format!("msg-{}", i).into_bytes());
            // topic_offset is stamped by WAL append and should equal the WAL offset
            assert_eq!(msg.msg_id.topic_offset, i as u64);
        }
        Ok(())
    }

    /// Test: Rotation + ordered reads from a specific offset
    ///
    /// Purpose
    /// - Validate that when rotation occurs (size threshold), `tail_reader(from)` correctly
    ///   stitches replay from file + cache and yields ordered messages starting at `from`.
    ///
    /// Flow
    /// - Configure a small rotate threshold, append 50 messages (trigger rotation), shutdown.
    /// - Call `tail_reader(10)` and collect messages until offset < 25.
    ///
    /// Expected
    /// - We receive exactly 15 messages for offsets [10..25). Payloads match msg-<offset>,
    ///   and `msg_id.topic_offset` equals each expected offset.
    #[tokio::test]
    async fn test_rotation_and_tail_from_offset() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        // Force rotation after small number of bytes
        let wal = make_wal_with_dir(&dir, Some(512)).await?;

        let n = 50u64;
        for i in 0..n {
            let m = make_message(i);
            wal.append(&m).await?;
        }

        wal.shutdown().await?;

        // Read from offset 10 and collect next 15
        let mut stream = wal.tail_reader(10).await?;
        let mut got: Vec<StreamMessage> = Vec::new();
        while let Some(item) = stream.next().await {
            let msg = item?;
            if msg.msg_id.topic_offset >= 10 && msg.msg_id.topic_offset < 25 {
                got.push(msg);
            }
            if got.len() == 15 {
                break;
            }
        }

        assert_eq!(got.len(), 15);
        for (idx, msg) in got.into_iter().enumerate() {
            let expected_off = 10 + idx as u64;
            assert_eq!(msg.payload, format!("msg-{}", expected_off).into_bytes());
            assert_eq!(msg.msg_id.topic_offset, expected_off);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_append_after_shutdown_does_not_leak_visibility(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;

        wal.shutdown().await?;

        let err = wal.append(&make_message(0)).await;
        assert!(err.is_err(), "append should fail after shutdown");
        assert_eq!(
            wal.current_offset(),
            0,
            "failed append must not consume an offset"
        );

        let (items, watermark) = wal.read_cached_since(0).await?;
        assert!(
            items.is_empty(),
            "failed append must not leak into cache visibility"
        );
        assert_eq!(watermark, 0);

        Ok(())
    }

    /// Read `n` messages from `from` and return their (offset, payload) pairs.
    async fn read_n(
        wal: &Wal,
        from: u64,
        n: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>, Box<dyn std::error::Error>> {
        let mut stream = wal.tail_reader(from).await?;
        let mut got = Vec::new();
        while got.len() < n {
            let item = timeout(Duration::from_secs(10), stream.next())
                .await
                .map_err(|_| "timeout waiting for message")?;
            match item {
                Some(m) => {
                    let m = m?;
                    got.push((m.msg_id.topic_offset, m.payload.to_vec()));
                }
                None => break,
            }
        }
        Ok(got)
    }

    /// Test: a restarted WAL continues the offset sequence (danube-messaging/danube#252)
    ///
    /// Before the fix, a WAL reopened on its own directory restarted at offset 0 and
    /// appended duplicate offsets to the same file, so readers resuming at their
    /// cursor saw nothing until the head caught up again.
    #[tokio::test]
    async fn test_restart_continues_offsets() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;
        for i in 0..3u64 {
            assert_eq!(wal.append(&make_message(i)).await?, i);
        }
        wal.shutdown().await?;

        let wal = make_wal_with_dir(&dir, None).await?;
        assert_eq!(
            wal.current_offset(),
            3,
            "next offset must follow the last one on disk"
        );
        assert_eq!(wal.append(&make_message(3)).await?, 3);

        let got = read_n(&wal, 0, 4).await?;
        let offs: Vec<u64> = got.iter().map(|(o, _)| *o).collect();
        assert_eq!(offs, vec![0, 1, 2, 3]);
        assert_eq!(got[3].1, b"msg-3".to_vec());
        Ok(())
    }

    /// Test: restart after a crash mid-write drops the torn trailing frame
    ///
    /// A partial frame at the end of the active file (never acknowledged) is cut off
    /// so new frames start on a clean boundary and every message stays readable.
    #[tokio::test]
    async fn test_restart_truncates_torn_tail() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;
        for i in 0..3u64 {
            wal.append(&make_message(i)).await?;
        }
        wal.shutdown().await?;

        // Simulate a crash in the middle of writing the next frame.
        let full = crate::frames::encode_frame(3, b"never-acked");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.join("wal.log"))?;
        std::io::Write::write_all(&mut f, &full[..full.len() / 2])?;
        drop(f);

        let wal = make_wal_with_dir(&dir, None).await?;
        assert_eq!(wal.current_offset(), 3);
        assert_eq!(wal.append(&make_message(3)).await?, 3);

        let got = read_n(&wal, 0, 4).await?;
        let offs: Vec<u64> = got.iter().map(|(o, _)| *o).collect();
        assert_eq!(offs, vec![0, 1, 2, 3]);
        assert_eq!(got[3].1, b"msg-3".to_vec());
        Ok(())
    }

    /// Test: a reader resumes inside frames the checkpoint has not recorded yet
    ///
    /// After a crash the checkpoint can trail the active file: frames 3..=5 are on disk
    /// but `wal.ckpt` still ends at 2. The head is set from the file (6), and a reader
    /// resuming at 4 must replay 4 and 5 from the file without waiting for a new write.
    #[tokio::test]
    async fn test_reader_resumes_in_frames_after_stale_checkpoint(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, None).await?;
        for i in 0..3u64 {
            wal.append(&make_message(i)).await?;
        }
        wal.shutdown().await?;

        // Frames written after the last checkpoint update, then a crash.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.join("wal.log"))?;
        for i in 3..6u64 {
            let mut m = make_message(i);
            m.msg_id.topic_offset = i;
            let bytes = bincode::serde::encode_to_vec(&m, bincode::config::standard())?;
            std::io::Write::write_all(&mut f, &crate::frames::encode_frame(i, &bytes))?;
        }
        drop(f);

        let wal = make_wal_with_dir(&dir, None).await?;
        assert_eq!(wal.current_offset(), 6);
        let got = read_n(&wal, 4, 2).await?;
        let offs: Vec<u64> = got.iter().map(|(o, _)| *o).collect();
        assert_eq!(offs, vec![4, 5]);
        assert_eq!(got[1].1, b"msg-5".to_vec());
        Ok(())
    }

    /// Test: restart after rotation keeps writing the active rotated file
    ///
    /// The writer must resume the active `wal.<seq>.log` and its sequence number, not
    /// reopen `wal.log` and later rotate into an existing file name.
    #[tokio::test]
    async fn test_restart_after_rotation_resumes_active_file(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let dir = tmp.path().to_path_buf();
        let wal = make_wal_with_dir(&dir, Some(1024)).await?;
        let n = 60u64;
        for i in 0..n {
            wal.append(&make_message(i)).await?;
        }
        wal.shutdown().await?;
        let files_before = std::fs::read_dir(&dir)?.count();

        let wal = make_wal_with_dir(&dir, Some(1024)).await?;
        assert_eq!(wal.current_offset(), n);
        for i in n..2 * n {
            assert_eq!(wal.append(&make_message(i)).await?, i);
        }
        wal.shutdown().await?;
        assert!(
            std::fs::read_dir(&dir)?.count() > files_before,
            "rotation continued"
        );

        let wal = make_wal_with_dir(&dir, Some(1024)).await?;
        let got = read_n(&wal, 0, (2 * n) as usize).await?;
        let offs: Vec<u64> = got.iter().map(|(o, _)| *o).collect();
        assert_eq!(
            offs,
            (0..2 * n).collect::<Vec<_>>(),
            "all offsets once, in order"
        );
        Ok(())
    }
    /// danube#263: `earliest_local_offset` never points at data the WAL no longer has.
    ///
    /// - A fresh WAL: the head (0).
    /// - Before the first checkpoint: the cache still holds offset 0.
    /// - Every rotated file pruned with nothing written since: the checkpoint keeps its old
    ///   `start_offset` (0), but the oldest readable message is the first one in the cache.
    ///   A reader started there gets every later message, with no gap error.
    #[tokio::test]
    async fn earliest_local_offset_follows_what_is_retained(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use crate::wal::LogCommand;
        use crate::wal_storage::WalStorage;

        // Before the first checkpoint
        let tmp = TempDir::new()?;
        let cfg = WalConfig {
            dir: Some(tmp.path().to_path_buf()),
            file_name: Some("wal.log".to_string()),
            cache_capacity: Some(1024),
            flush_interval_ms: Some(60_000),
            flush_max_batch_bytes: Some(10 * 1024 * 1024),
            ..Default::default()
        };
        let storage = WalStorage::from_wal(Wal::with_config(cfg).await?);
        assert_eq!(storage.earliest_local_offset().await, 0, "fresh WAL");
        for i in 0..3u64 {
            storage.append_message("t", make_message(i)).await?;
        }
        assert_eq!(
            storage.earliest_local_offset().await,
            0,
            "before checkpoint"
        );

        // Every rotated file pruned, cache keeps the last two messages
        let tmp = TempDir::new()?;
        let cfg = WalConfig {
            dir: Some(tmp.path().to_path_buf()),
            file_name: Some("wal.log".to_string()),
            cache_capacity: Some(2),
            flush_interval_ms: Some(1),
            flush_max_batch_bytes: Some(1),
            ..Default::default()
        };
        let wal = Wal::with_config(cfg).await?;
        let storage = WalStorage::from_wal(wal.clone());
        for i in 0..5u64 {
            wal.append(&make_message(i)).await?;
        }
        wal.flush().await?;
        wal.rotate().await?;
        assert_eq!(
            storage.earliest_local_offset().await,
            0,
            "rotated file kept"
        );

        let ckpt = wal.current_wal_checkpoint().await.expect("checkpoint");
        assert_eq!(
            ckpt.active_file_first_offset, None,
            "nothing written since rotation"
        );
        for (_, path, _) in &ckpt.rotated_files {
            let _ = tokio::fs::remove_file(path).await;
        }
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        wal.writer_cmd_tx()
            .send(LogCommand::PruneRotatedFiles {
                pruned_seqs: ckpt.rotated_files.iter().map(|(seq, ..)| *seq).collect(),
                // what the deleter computes with no file left: the old start_offset
                new_start_offset: ckpt.start_offset,
                reply_tx,
            })
            .await?;
        let pruned: Result<(), String> = reply_rx.await?;
        pruned?;
        let ckpt = wal.current_wal_checkpoint().await.expect("checkpoint");
        assert!(ckpt.rotated_files.is_empty());
        assert_eq!(ckpt.start_offset, 0, "start_offset is stale after pruning");

        let earliest = storage.earliest_local_offset().await;
        assert_eq!(earliest, 3, "oldest message still in the cache");

        let mut reader = wal.tail_reader(earliest).await?;
        wal.append(&make_message(5)).await?;
        let mut got = Vec::new();
        while got.len() < 3 {
            let msg = timeout(Duration::from_secs(5), reader.next())
                .await?
                .expect("stream open")?;
            got.push(msg.msg_id.topic_offset);
        }
        assert_eq!(got, vec![3, 4, 5]);
        Ok(())
    }
}
