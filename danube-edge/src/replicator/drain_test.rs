use super::*;
use bytes::Bytes;
use danube_core::metadata::MemoryStore;
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::StorageFactoryConfig;
use std::collections::HashMap;

fn touch(path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, b"").unwrap();
}

#[test]
fn topics_on_disk_are_the_dirs_holding_wal_files() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path();
    touch(&wal.join("plant-7/ingest/wal.ckpt"));
    touch(&wal.join("plant-7/telemetry/wal.3.log"));
    touch(&wal.join("plant-7/a/b/wal.log"));
    touch(&wal.join("plant-7/empty/notes.txt"));
    touch(&wal.join("other-edge/x/wal.log"));
    assert_eq!(
        topics_on_disk(wal, "plant-7"),
        vec!["/plant-7/a/b", "/plant-7/ingest", "/plant-7/telemetry"]
    );
    assert!(topics_on_disk(wal, "missing").is_empty());
}

/// A factory on `dir`, a checkpoint store, and `counts` messages written to
/// each topic.
async fn edge_disk(dir: &Path, counts: &[(&str, u64)]) -> (StorageFactory, CheckpointStore) {
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(
            WalConfig {
                dir: Some(dir.to_path_buf()),
                ..Default::default()
            },
            "/danube",
            None,
        ),
        Arc::new(MemoryStore::new().await.unwrap()),
    );
    for (topic, n) in counts {
        let storage = factory.for_topic(topic).await.unwrap();
        for _ in 0..*n {
            let m = crate::mqtt::bridge::build_stream_message(
                topic,
                Bytes::from_static(b"x"),
                HashMap::new(),
            );
            storage.append_message(topic, m).await.unwrap();
        }
        factory.flush_topic(topic).await.ok();
    }
    let checkpoint = CheckpointStore::new(Arc::new(MemoryStore::new().await.unwrap()));
    (factory, checkpoint)
}

#[tokio::test]
async fn only_unmapped_topics_with_unreplicated_messages_drain() {
    let dir = tempfile::tempdir().unwrap();
    let (factory, checkpoint) = edge_disk(
        dir.path(),
        &[
            ("/plant-7/mapped", 3),
            ("/plant-7/old-behind", 5),
            ("/plant-7/old-done", 4),
            ("/plant-7/old-never-sent", 2),
            ("/plant-7/old-empty", 0),
        ],
    )
    .await;
    checkpoint.save("/plant-7/old-behind", 2).await.unwrap(); // 3 and 4 not sent
    checkpoint.save("/plant-7/old-done", 3).await.unwrap(); // all 4 sent
    let mapped: HashSet<String> = ["/plant-7/mapped".to_string()].into();

    let backlogs = unmapped_backlogs(dir.path(), "plant-7", &mapped, &factory, &checkpoint).await;
    assert_eq!(
        backlogs,
        vec![
            Backlog {
                topic: "/plant-7/old-behind".into(),
                end: 5
            },
            Backlog {
                topic: "/plant-7/old-never-sent".into(),
                end: 2
            },
        ]
    );
}
