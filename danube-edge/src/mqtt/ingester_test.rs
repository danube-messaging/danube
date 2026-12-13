//! Ingester unit tests: a QoS 1 message's ticket resolves only once its batch
//! is written to the (mock) WAL, a failed write resolves it with `Err`, and
//! messages arriving during a write form the next batch.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use danube_core::message::StreamMessage;
use danube_core::metadata::MemoryStore;
use danube_core::storage::{PersistentStorage, PersistentStorageError, StartPosition, TopicStream};
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{StorageFactory, StorageFactoryConfig};
use tokio::sync::{oneshot, Semaphore};

use super::{IngestError, MqttIngester, MqttIngesterConfig, TopicBuffer};
use crate::mqtt::bridge;
use crate::readiness::TopicReadiness;

pub(crate) const TOPIC: &str = "/edge1/ingest";

/// WAL stand-in: records batches, can fail, and can hold writes until the
/// test releases them (`gate`).
#[derive(Debug, Default)]
pub(crate) struct MockStorage {
    pub(crate) fail: AtomicBool,
    pub(crate) gate: Option<Arc<Semaphore>>,
    pub(crate) appended: std::sync::Mutex<Vec<StreamMessage>>,
    /// Size of each `append_batch` call that reached the gate.
    pub(crate) batches: std::sync::Mutex<Vec<usize>>,
    pub(crate) next: AtomicU64,
}

impl MockStorage {
    pub(crate) fn appended_count(&self) -> usize {
        self.appended.lock().unwrap().len()
    }
}

#[async_trait]
impl PersistentStorage for MockStorage {
    async fn append_message(
        &self,
        topic_name: &str,
        msg: StreamMessage,
    ) -> Result<u64, PersistentStorageError> {
        self.append_batch(topic_name, &[msg]).await.map(|(f, _)| f)
    }

    async fn append_batch(
        &self,
        _topic_name: &str,
        messages: &[StreamMessage],
    ) -> Result<(u64, u64), PersistentStorageError> {
        self.batches.lock().unwrap().push(messages.len());
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(PersistentStorageError::Io("disk on fire".into()));
        }
        self.appended
            .lock()
            .unwrap()
            .extend(messages.iter().cloned());
        let n = messages.len() as u64;
        let first = self.next.fetch_add(n, Ordering::SeqCst);
        Ok((first, first + n - 1))
    }

    async fn create_reader(
        &self,
        _topic_name: &str,
        _start: StartPosition,
    ) -> Result<TopicStream, PersistentStorageError> {
        Ok(Box::pin(futures::stream::empty()))
    }

    async fn ack_checkpoint(&self, _: &str, _: u64) -> Result<(), PersistentStorageError> {
        Ok(())
    }

    async fn flush(&self, _: &str) -> Result<(), PersistentStorageError> {
        Ok(())
    }

    fn current_offset(&self) -> u64 {
        self.next.load(Ordering::SeqCst)
    }

    async fn earliest_offset(&self, _: &str) -> Result<u64, PersistentStorageError> {
        Ok(0)
    }
}

/// An ingester with `TOPIC` ready and backed by `storage`.
pub(crate) async fn ingester_with(
    config: MqttIngesterConfig,
    storage: Arc<MockStorage>,
) -> Arc<MqttIngester> {
    ingester_with_disk(config, storage, None).await
}

/// Like [`ingester_with`], with an optional WAL disk guard.
pub(crate) async fn ingester_with_disk(
    config: MqttIngesterConfig,
    storage: Arc<MockStorage>,
    disk: Option<Arc<crate::disk::DiskGuard>>,
) -> Arc<MqttIngester> {
    let factory = StorageFactory::new(
        StorageFactoryConfig::local(WalConfig::default(), "/danube", None),
        Arc::new(MemoryStore::new().await.unwrap()),
    );
    let readiness = TopicReadiness::new();
    readiness.track_topic(TOPIC).await;
    readiness.mark_local_provisioned(TOPIC).await;
    readiness.mark_cluster_registered(TOPIC).await;
    readiness.mark_schema_resolved(TOPIC, None, false).await;

    let mut ingester = MqttIngester::new(factory, config.clone(), readiness);
    if let Some(disk) = disk {
        ingester = ingester.with_disk_guard(disk);
    }
    ingester.buffers.lock().await.insert(
        TOPIC.to_string(),
        TopicBuffer {
            messages: Vec::new(),
            waiters: Vec::new(),
            storage,
        },
    );
    Arc::new(ingester)
}

fn msg(n: u8) -> StreamMessage {
    bridge::build_stream_message(TOPIC, Bytes::from(vec![n]), HashMap::new())
}

fn no_timer(batch_size: usize) -> MqttIngesterConfig {
    MqttIngesterConfig {
        batch_size,
        batch_timeout: Duration::from_secs(3600),
    }
}

#[tokio::test]
async fn ticket_resolves_only_after_the_wal_write() {
    let storage = Arc::new(MockStorage::default());
    let ingester = ingester_with(no_timer(100), storage.clone()).await;

    let mut ticket = ingester.ingest(TOPIC, msg(1)).await.unwrap();
    assert!(
        matches!(ticket.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
        "acknowledged before the batch was written"
    );
    assert_eq!(storage.appended_count(), 0);

    ingester.flush_all().await;
    assert_eq!(ticket.await.unwrap(), Ok(()));
    assert_eq!(storage.appended_count(), 1);
}

#[tokio::test]
async fn batch_size_caps_each_wal_append() {
    let storage = Arc::new(MockStorage::default());
    let ingester = ingester_with(no_timer(2), storage.clone()).await;

    let mut tickets = Vec::new();
    for n in 0..5 {
        tickets.push(ingester.ingest(TOPIC, msg(n)).await.unwrap());
    }
    ingester.flush_all().await;
    for t in tickets {
        assert_eq!(t.await.unwrap(), Ok(()));
    }
    assert_eq!(*storage.batches.lock().unwrap(), vec![2, 2, 1]);
    let order: Vec<u8> = storage
        .appended
        .lock()
        .unwrap()
        .iter()
        .map(|m| m.payload[0])
        .collect();
    assert_eq!(order, vec![0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn failed_write_resolves_every_ticket_of_the_batch_with_err() {
    let storage = Arc::new(MockStorage::default());
    storage.fail.store(true, Ordering::SeqCst);
    let ingester = ingester_with(no_timer(100), storage.clone()).await;

    let first = ingester.ingest(TOPIC, msg(1)).await.unwrap();
    let second = ingester.ingest(TOPIC, msg(2)).await.unwrap();
    ingester.flush_all().await;
    assert!(first.await.unwrap().unwrap_err().contains("disk on fire"));
    assert!(second.await.unwrap().is_err());
    assert_eq!(storage.appended_count(), 0);
}

#[tokio::test]
async fn flusher_writes_as_soon_as_a_message_arrives() {
    let storage = Arc::new(MockStorage::default());
    // Fallback tick of an hour: only the wake-up can trigger the write.
    let ingester = ingester_with(no_timer(100), storage.clone()).await;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let flush = tokio::spawn(ingester.clone().run_flush_loop(stop_rx));

    for n in 0..3 {
        let ticket = ingester.ingest(TOPIC, msg(n)).await.unwrap();
        let res = tokio::time::timeout(Duration::from_secs(2), ticket).await;
        assert_eq!(res.expect("not written without a timer").unwrap(), Ok(()));
    }

    stop_tx.send(true).unwrap();
    flush.await.unwrap();
}

#[tokio::test]
async fn messages_arriving_during_a_write_form_the_next_batch() {
    let gate = Arc::new(Semaphore::new(0));
    let storage = Arc::new(MockStorage {
        gate: Some(gate.clone()),
        ..Default::default()
    });
    let ingester = ingester_with(no_timer(100), storage.clone()).await;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let flush = tokio::spawn(ingester.clone().run_flush_loop(stop_rx));

    let first = ingester.ingest(TOPIC, msg(1)).await.unwrap();
    // Wait until the flusher is inside the (held) write of message 1.
    while storage.batches.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    // The buffer lock is free during the write: these do not block.
    let more = tokio::time::timeout(Duration::from_secs(1), async {
        vec![
            ingester.ingest(TOPIC, msg(2)).await.unwrap(),
            ingester.ingest(TOPIC, msg(3)).await.unwrap(),
        ]
    })
    .await
    .expect("ingest blocked behind the WAL write");

    gate.add_permits(10);
    assert_eq!(first.await.unwrap(), Ok(()));
    for t in more {
        assert_eq!(t.await.unwrap(), Ok(()));
    }
    assert_eq!(*storage.batches.lock().unwrap(), vec![1, 2]);

    stop_tx.send(true).unwrap();
    flush.await.unwrap();
}

#[tokio::test]
async fn shutdown_flushes_and_refuses_new_messages() {
    let storage = Arc::new(MockStorage::default());
    let ingester = ingester_with(no_timer(100), storage.clone()).await;

    let pending = ingester.ingest(TOPIC, msg(1)).await.unwrap();
    ingester.flush_all().await;
    assert_eq!(pending.await.unwrap(), Ok(()));

    let late = ingester.ingest(TOPIC, msg(2)).await;
    assert!(matches!(late, Err(IngestError::InternalError(_))));
    assert!(
        !late.unwrap_err().is_permanent(),
        "must not be acknowledged"
    );
    assert_eq!(storage.appended_count(), 1);
}

#[tokio::test]
async fn full_disk_refuses_new_messages_and_keeps_buffered_ones() {
    use crate::disk::{DiskGuard, DiskReserve};
    let storage = Arc::new(MockStorage::default());
    let guard = DiskGuard::new("/unused", DiskReserve::Bytes(1 << 30));
    let ingester = ingester_with_disk(no_timer(100), storage.clone(), Some(guard.clone())).await;

    let before = ingester.ingest(TOPIC, msg(1)).await.expect("disk fine");
    guard.update(1 << 20, 100 << 30); // 1 MiB free, reserve 1 GiB
    let refused = ingester.ingest(TOPIC, msg(2)).await;
    assert!(
        matches!(refused, Err(IngestError::DiskFull)),
        "refused below the reserve"
    );
    assert_eq!(refused.unwrap_err().metric_reason(), "disk_full");

    // What was accepted before still gets written and acknowledged.
    ingester.flush_all().await;
    assert_eq!(before.await.unwrap(), Ok(()));
    assert_eq!(storage.appended_count(), 1);
}
