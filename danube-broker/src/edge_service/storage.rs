//! Broker-side storage for edge replication.
//!
//! Replicated batches are written through the topic this broker owns and has
//! loaded (its `TopicStore`), never through a handle of its own: a broker that
//! does not own the topic answers `Unavailable` and the edge looks up the
//! owner again (one owner per topic, ADR 0002).
//!
//! **Deduplication without Raft (ADR 0001).** An edge resends a batch when
//! its ack is lost, and after a reconnect its batch boundaries can differ. So
//! duplicates are filtered per message by edge WAL offset (the `msg_id` offset
//! the edge sends): messages at or below the topic's watermark are dropped.
//! The watermark lives in memory on the owner. Each written message carries
//! its edge offset in the `edge.offset` attribute, so a new owner (or this one
//! after a restart or reload) rebuilds the watermark from the topic's last
//! message instead of reading Raft.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use danube_core::message::StreamMessage;
use danube_core::storage::StartPosition;
use tokio::sync::Mutex;
use tokio_stream::StreamExt;
use tonic::Status;
use tracing::{debug, warn};

use crate::broker_service::BrokerService;
use crate::topic::TopicStore;

/// Attribute holding a replicated message's offset in its edge's WAL.
pub(crate) const EDGE_OFFSET_ATTR: &str = "edge.offset";

/// How long rebuilding a watermark may take to read the topic's last message.
const REBUILD_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// What happened to a replicated batch.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct IngestOutcome {
    pub(crate) written: usize,
    pub(crate) skipped: usize,
}

pub(crate) struct EdgeReplicationStorage {
    broker: Arc<BrokerService>,
    dedup: DedupTable,
}

impl EdgeReplicationStorage {
    pub(crate) fn new(broker: Arc<BrokerService>) -> Self {
        Self {
            broker,
            dedup: DedupTable::default(),
        }
    }

    /// Write a replicated batch to the topic, skipping messages already
    /// written. `Unavailable` if another broker owns the topic.
    pub(crate) async fn ingest_batch(
        &self,
        topic_name: &str,
        messages: Vec<StreamMessage>,
    ) -> Result<IngestOutcome, Status> {
        let topic = match self.broker.topic_registry.get_topic(topic_name) {
            Some(topic) => topic,
            None => {
                // Loads the topic if it is assigned to this broker; otherwise
                // Unavailable ("redo the Lookup") or NotFound.
                self.broker.get_topic(topic_name, None, None, false).await?;
                self.broker
                    .topic_registry
                    .get_topic(topic_name)
                    .ok_or_else(|| {
                        Status::unavailable(format!(
                            "topic {topic_name} is not served by this broker, redo the Lookup request"
                        ))
                    })?
            }
        };
        let store = topic.topic_store().cloned().ok_or_else(|| {
            Status::failed_precondition(format!(
                "topic {topic_name} is not reliable; edge replication needs a reliable topic"
            ))
        })?;
        let owner: Arc<dyn Any + Send + Sync> = topic;
        self.dedup
            .ingest(topic_name, &owner, &store, messages)
            .await
    }
}

/// The dedup watermark of one loaded topic.
struct TopicDedup {
    /// The loaded topic it belongs to. A reloaded topic is a new object, so
    /// its watermark is rebuilt (another broker may have written meanwhile).
    /// Holding the `Weak` keeps the address from being reused.
    owner: Weak<dyn Any + Send + Sync>,
    /// Highest edge offset written; `None` if nothing replicated is retained.
    watermark: Option<u64>,
}

/// Watermarks per topic. Batches of one topic are serialized; different
/// topics proceed in parallel.
#[derive(Default)]
pub(crate) struct DedupTable {
    slots: std::sync::Mutex<HashMap<String, Arc<Mutex<Option<TopicDedup>>>>>,
}

impl DedupTable {
    fn slot(&self, topic_name: &str) -> Arc<Mutex<Option<TopicDedup>>> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.entry(topic_name.to_string()).or_default().clone()
    }

    pub(crate) async fn ingest(
        &self,
        topic_name: &str,
        owner: &Arc<dyn Any + Send + Sync>,
        store: &TopicStore,
        mut messages: Vec<StreamMessage>,
    ) -> Result<IngestOutcome, Status> {
        let slot = self.slot(topic_name);
        let mut state = slot.lock().await;

        let watermark = match state.as_ref() {
            Some(d) if Weak::ptr_eq(&d.owner, &Arc::downgrade(owner)) => d.watermark,
            _ => {
                let rebuilt = rebuild_watermark(topic_name, store).await?;
                debug!(topic = %topic_name, watermark = ?rebuilt, "edge dedup watermark rebuilt from the topic");
                rebuilt
            }
        };

        let total = messages.len();
        messages.retain(|m| watermark.map_or(true, |w| m.msg_id.topic_offset > w));
        let skipped = total - messages.len();
        if skipped > 0 {
            debug!(topic = %topic_name, skipped, ?watermark, "skipped already replicated messages");
        }

        let Some(last_edge_offset) = messages.last().map(|m| m.msg_id.topic_offset) else {
            *state = Some(TopicDedup {
                owner: Arc::downgrade(owner),
                watermark,
            });
            return Ok(IngestOutcome {
                written: 0,
                skipped,
            });
        };

        for m in &mut messages {
            m.attributes.insert(
                EDGE_OFFSET_ATTR.to_string(),
                m.msg_id.topic_offset.to_string(),
            );
        }

        if let Err(e) = store.append_batch(&messages).await {
            // Unknown whether it was written: rebuild from the topic next time.
            *state = None;
            return Err(Status::internal(format!("batch append failed: {e}")));
        }

        *state = Some(TopicDedup {
            owner: Arc::downgrade(owner),
            watermark: Some(last_edge_offset),
        });
        Ok(IngestOutcome {
            written: messages.len(),
            skipped,
        })
    }
}

/// The edge offset of the topic's last retained message, from its
/// `edge.offset` attribute. `None` if the topic is empty, its history is gone,
/// or the last message did not come from an edge.
async fn rebuild_watermark(topic_name: &str, store: &TopicStore) -> Result<Option<u64>, Status> {
    let next = store.current_offset();
    let earliest = store
        .earliest_offset()
        .await
        .map_err(|e| Status::unavailable(format!("cannot read topic {topic_name}: {e}")))?;
    if next == 0 || earliest >= next {
        return Ok(None);
    }

    let read_last = async {
        let mut reader = store.create_reader(StartPosition::Offset(next - 1)).await?;
        match reader.next().await {
            Some(msg) => Ok::<_, anyhow::Error>(Some(msg?)),
            None => Ok(None),
        }
    };
    let last = tokio::time::timeout(REBUILD_READ_TIMEOUT, read_last)
        .await
        .map_err(|_| {
            Status::unavailable(format!(
                "timed out reading the last message of {topic_name}"
            ))
        })?
        .map_err(|e| {
            Status::unavailable(format!("cannot read the last message of {topic_name}: {e}"))
        })?;

    let watermark = last
        .as_ref()
        .and_then(|m| m.attributes.get(EDGE_OFFSET_ATTR))
        .and_then(|v| v.parse::<u64>().ok());
    if watermark.is_none() && last.is_some() {
        warn!(topic = %topic_name, "last message has no edge.offset: replicated messages are not deduplicated against it");
    }
    Ok(watermark)
}

#[cfg(test)]
#[path = "storage_test.rs"]
mod tests;
