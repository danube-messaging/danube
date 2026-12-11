//! Where a worker finds sealed segments.
//!
//! - [`RemoteSegmentSource`]: standalone YAML mode. Lists segments over the
//!   broker's `ListSegmentDescriptors` RPC and reads them from the configured
//!   object store.
//! - [`LocalSegmentSource`]: embedded mode. Lists and reads segments through the
//!   broker's own `StorageFactory`, so it uses the cluster storage as configured
//!   (shared filesystem or object store, credentials included) and follows
//!   segments shared with branched topics.

use crate::segment_reader::{self, DecodeResult};
use crate::storage::StorageHandle;
use async_trait::async_trait;
use danube_client::DanubeClient;
use danube_core::proto::{
    storage_service_client::StorageServiceClient, ListSegmentDescriptorsRequest,
};
use danube_persistent_storage::StorageFactory;
use std::sync::Arc;

/// A sealed segment to export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRef {
    pub segment_id: String,
    pub start_offset: u64,
    pub end_offset: u64,
    /// Topic whose directory holds the object (branched topics share segments).
    pub object_topic: Option<String>,
}

/// Lists and reads sealed segments of a topic.
#[async_trait]
pub trait SegmentSource: Send + Sync {
    /// Completed segments that still hold offsets after `after` (all when `None`),
    /// ordered by start offset. `topic` is fully qualified (`/ns/topic`).
    async fn list_segments(
        &self,
        topic: &str,
        after: Option<u64>,
    ) -> anyhow::Result<Vec<SegmentRef>>;

    /// Reads and decodes one segment.
    async fn read_segment(&self, topic: &str, segment: &SegmentRef)
        -> anyhow::Result<DecodeResult>;
}

/// Segment source for standalone (YAML) mode: broker RPC + object store.
pub struct RemoteSegmentSource {
    client: DanubeClient,
    storage: Arc<StorageHandle>,
}

impl RemoteSegmentSource {
    pub fn new(client: DanubeClient, storage: Arc<StorageHandle>) -> Self {
        Self { client, storage }
    }
}

#[async_trait]
impl SegmentSource for RemoteSegmentSource {
    async fn list_segments(
        &self,
        topic: &str,
        after: Option<u64>,
    ) -> anyhow::Result<Vec<SegmentRef>> {
        let channel = self
            .client
            .get_service_channel()
            .await
            .map_err(|e| anyhow::anyhow!("failed to get broker channel: {}", e))?;
        let response = StorageServiceClient::new(channel)
            .list_segment_descriptors(ListSegmentDescriptorsRequest {
                topic: topic.to_string(),
                after_offset: after,
            })
            .await?
            .into_inner();
        Ok(response
            .segments
            .into_iter()
            .map(|d| SegmentRef {
                segment_id: d.segment_id,
                start_offset: d.start_offset,
                end_offset: d.end_offset,
                object_topic: None,
            })
            .collect())
    }

    async fn read_segment(
        &self,
        topic: &str,
        segment: &SegmentRef,
    ) -> anyhow::Result<DecodeResult> {
        let topic_path = segment
            .object_topic
            .clone()
            .unwrap_or_else(|| topic.trim_start_matches('/').to_string());
        segment_reader::read_segment(&self.storage, &topic_path, &segment.segment_id).await
    }
}

/// Segment source for embedded mode: the broker's own storage factory.
pub struct LocalSegmentSource {
    factory: StorageFactory,
}

impl LocalSegmentSource {
    pub fn new(factory: StorageFactory) -> Self {
        Self { factory }
    }
}

#[async_trait]
impl SegmentSource for LocalSegmentSource {
    async fn list_segments(
        &self,
        topic: &str,
        after: Option<u64>,
    ) -> anyhow::Result<Vec<SegmentRef>> {
        Ok(self
            .factory
            .list_segment_descriptors(topic, after)
            .await?
            .into_iter()
            .map(|d| SegmentRef {
                segment_id: d.segment_id,
                start_offset: d.start_offset,
                end_offset: d.end_offset,
                object_topic: d.object_topic,
            })
            .collect())
    }

    async fn read_segment(
        &self,
        topic: &str,
        segment: &SegmentRef,
    ) -> anyhow::Result<DecodeResult> {
        let bytes = self
            .factory
            .read_segment_bytes(topic, &segment.segment_id, segment.object_topic.as_deref())
            .await?;
        Ok(segment_reader::decode_frames(&bytes))
    }
}
