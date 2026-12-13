//! Per-topic replication task.
//!
//! Tails the local WAL from the last checkpoint offset, collects messages into
//! batches (deadline, count or bytes: see `replicator::batch`), and sends them
//! to the cloud cluster.
//! On successful ack, checkpoints the last replicated offset.
//!
//! Resilience:
//! - Retry with exponential backoff + jitter on transient failures
//! - Re-lookup topic broker on `Unavailable` (handles topic migration)
//! - Reset WAL reader to checkpoint on persistent failure
//! - Never gives up — outer loop retries indefinitely

use std::sync::Arc;
use std::time::Duration;

use danube_client::RetryManager;
use danube_core::message::StreamMessage;
use danube_core::storage::{PersistentStorage, StartPosition};
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};

use crate::replicator::batch::{BatchBuilder, BatchLimits};
use crate::replicator::checkpoint::CheckpointStore;
use crate::replicator::cluster_client::EdgeCloudClient;

/// How long to wait before retrying after all batch retries are exhausted.
const RECOVERY_BACKOFF: Duration = Duration::from_secs(30);

/// Per-topic replication loop.
///
/// Runs as a spawned task. Tails the local WAL, batches messages,
/// and sends them to the cloud cluster via `EdgeCloudClient`.
pub struct TopicReplicator;

impl TopicReplicator {
    /// Run the per-topic replication loop.
    ///
    /// This function runs indefinitely until cancelled. It:
    /// 1. Loads the last checkpoint offset
    /// 2. Creates a WAL reader from that offset
    /// 3. Collects messages into batches (deadline, count or bytes)
    /// 4. Sends each batch to the cloud with retry
    /// 5. Checkpoints the last acked offset
    /// 6. On persistent failure, resets reader to checkpoint and retries
    pub async fn run(
        topic_name: String,
        storage: Arc<dyn PersistentStorage>,
        cloud_client: Arc<EdgeCloudClient>,
        checkpoint: Arc<CheckpointStore>,
        limits: BatchLimits,
    ) {
        let retry = RetryManager::new(0, 0, 0); // defaults: 5 retries, 200ms→5s

        info!(
            topic = %topic_name,
            max_messages = limits.max_messages,
            max_bytes = limits.max_bytes,
            max_wait_ms = limits.max_wait.as_millis() as u64,
            "starting topic replicator"
        );

        loop {
            // Load last checkpoint (resume from where we left off)
            // No checkpoint: start at the beginning of the WAL, so messages
            // written before the replicator attached are not missed.
            let last_replicated = checkpoint.load(&topic_name).await;
            let start_offset = CheckpointStore::resume_offset(last_replicated);
            let start_pos = StartPosition::Offset(start_offset);

            info!(
                topic = %topic_name,
                ?last_replicated,
                start_offset,
                "resuming replication from checkpoint"
            );

            // Create WAL reader — always from checkpoint, ensuring no gaps
            let mut reader = match storage.create_reader(&topic_name, start_pos).await {
                Ok(r) => r,
                Err(e) => {
                    error!(
                        topic = %topic_name,
                        error = %e,
                        "failed to create WAL reader, retrying in {:?}",
                        RECOVERY_BACKOFF
                    );
                    tokio::time::sleep(RECOVERY_BACKOFF).await;
                    continue; // retry from top of loop (re-creates reader)
                }
            };

            let mut batch = BatchBuilder::new(limits);
            #[allow(unused_assignments)]
            let mut reader_failed = false;

            // Inner loop: read and replicate until failure
            loop {
                // Empty batch: wait for the next message as long as it takes.
                // Otherwise wait until the batch deadline at most.
                let next = match batch.deadline() {
                    None => Ok(reader.next().await),
                    Some(deadline) => tokio::time::timeout_at(deadline, reader.next()).await,
                };

                match next {
                    Ok(Some(Ok(stream_msg))) => {
                        if batch.must_send_before(&stream_msg)
                            && !Self::flush_batch_with_retry(
                                &topic_name,
                                &cloud_client,
                                &checkpoint,
                                batch.take(),
                                &retry,
                            )
                            .await
                        {
                            reader_failed = true;
                            break; // exit inner loop → reset reader
                        }
                        batch.push(stream_msg);
                        if batch.is_full()
                            && !Self::flush_batch_with_retry(
                                &topic_name,
                                &cloud_client,
                                &checkpoint,
                                batch.take(),
                                &retry,
                            )
                            .await
                        {
                            reader_failed = true;
                            break;
                        }
                    }
                    // WAL reader error
                    Ok(Some(Err(e))) => {
                        warn!(
                            topic = %topic_name,
                            error = %e,
                            "WAL reader error during replication, continuing"
                        );
                    }
                    // WAL stream ended (shouldn't happen for tail reader)
                    Ok(None) => {
                        info!(
                            topic = %topic_name,
                            "WAL stream ended, flushing remaining batch"
                        );
                        if !batch.is_empty() {
                            Self::flush_batch_with_retry(
                                &topic_name,
                                &cloud_client,
                                &checkpoint,
                                batch.take(),
                                &retry,
                            )
                            .await;
                        }
                        reader_failed = true;
                        break; // re-create reader
                    }
                    // Deadline of the oldest message reached: send the batch.
                    Err(_) => {
                        if !Self::flush_batch_with_retry(
                            &topic_name,
                            &cloud_client,
                            &checkpoint,
                            batch.take(),
                            &retry,
                        )
                        .await
                        {
                            reader_failed = true;
                            break;
                        }
                    }
                }
            }

            // If we exited the inner loop due to failure, wait before retrying.
            // The outer loop will re-create the reader from the last checkpoint.
            if reader_failed {
                warn!(
                    topic = %topic_name,
                    "replication interrupted, resetting reader from checkpoint in {:?}",
                    RECOVERY_BACKOFF
                );
                tokio::time::sleep(RECOVERY_BACKOFF).await;
            }
        }
    }

    /// Send accumulated batch to cloud with retry and checkpoint on success.
    ///
    /// Returns `true` if the batch was successfully sent and checkpointed,
    /// `false` if all retries were exhausted.
    async fn flush_batch_with_retry(
        topic_name: &str,
        cloud_client: &EdgeCloudClient,
        checkpoint: &CheckpointStore,
        messages: Vec<StreamMessage>,
        retry: &RetryManager,
    ) -> bool {
        let Some(last_offset) = messages.last().map(|m| m.msg_id.topic_offset) else {
            return true;
        };
        let batch_len = messages.len();
        debug!(
            topic = %topic_name,
            batch_size = batch_len,
            last_offset,
            "sending batch to cloud"
        );

        for attempt in 0..retry.max_retries() {
            match cloud_client
                .send_batch(topic_name, messages.clone(), last_offset)
                .await
            {
                Ok(acked_offset) => {
                    debug!(
                        topic = %topic_name,
                        acked_offset,
                        "batch acked by cloud"
                    );
                    super::metrics::batch_sent(topic_name, batch_len);
                    // Checkpoint the acked offset
                    if let Err(e) = checkpoint.save(topic_name, acked_offset).await {
                        warn!(
                            topic = %topic_name,
                            error = %e,
                            "failed to save replication checkpoint"
                        );
                    }
                    return true;
                }
                Err(e) => {
                    super::metrics::batch_failed(topic_name);
                    let backoff = retry.calculate_backoff(attempt);
                    warn!(
                        topic = %topic_name,
                        error = %e,
                        attempt = attempt + 1,
                        max_retries = retry.max_retries(),
                        backoff_ms = backoff.as_millis() as u64,
                        "batch send failed, retrying"
                    );
                    // Invalidate cached broker — it may have moved
                    cloud_client.invalidate_topic_client(topic_name).await;
                    tokio::time::sleep(backoff).await;
                }
            }
        }

        error!(
            topic = %topic_name,
            batch_size = batch_len,
            "all retries exhausted for batch, will reset reader from checkpoint"
        );
        false
    }
}
