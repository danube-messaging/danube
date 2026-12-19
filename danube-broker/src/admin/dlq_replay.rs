//! `topic dlq replay`: copy dead letters of one subscription back to its topic.
//!
//! The DLQ is read on the broker that owns it (see `topic_owner`). A DLQ can be shared
//! by several subscriptions, so only entries whose `x-original-*` attributes name the
//! requested topic and subscription are replayed. With `dry_run` nothing is published:
//! the response lists the offsets a replay would copy.

use super::topics_admin::collect_topic_messages;
use super::DanubeAdminImpl;
use crate::topic::TopicStore;
use danube_core::admin_proto::{ReplayDlqRequest, ReplayDlqResponse};
use danube_core::message::StreamMessage;
use std::collections::HashMap;
use tonic::Status;

/// Messages replayed when the request asks for 0.
const DEFAULT_REPLAY_BATCH: u32 = 100;
/// Most messages one request replays.
const MAX_REPLAY_BATCH: u32 = 1_000;
/// Messages read from the DLQ per scan step.
const SCAN_CHUNK: u32 = 500;

/// Dead-letter attributes that describe the failure, removed before a replay.
const DEAD_LETTER_ATTRIBUTES: &[&str] = &[
    "x-original-topic",
    "x-original-subscription",
    "x-original-topic-offset",
    "x-original-producer-id",
    "x-original-broker-addr",
    "x-poison-policy",
    "x-delivery-attempt",
    "x-failure-reason",
];

impl DanubeAdminImpl {
    /// Replay (or, with `dry_run`, preview) the dead letters of `req.subscription`.
    /// `actor` is recorded in the audit log of a real replay.
    pub(super) async fn replay_dead_letters(
        &self,
        req: ReplayDlqRequest,
        actor: &str,
    ) -> Result<ReplayDlqResponse, Status> {
        if req.subscription.trim().is_empty() {
            return Err(Status::invalid_argument("subscription must be provided"));
        }

        let dlq_topic = self.replay_source_topic(&req).await;
        let dlq_store = self.resolve_topic_store(&dlq_topic).await?;
        let messages = collect_matching_dlq_messages(
            &dlq_store,
            req.start_offset,
            replay_batch_size(req.max_messages),
            &req.topic,
            &req.subscription,
        )
        .await?;

        let matched_offsets: Vec<u64> = messages.iter().map(|m| m.msg_id.topic_offset).collect();
        let last_replayed_offset = matched_offsets.last().copied().unwrap_or(req.start_offset);
        if !req.dry_run {
            for message in messages {
                let message = prepare_replay(message, &req, &dlq_topic);
                self.publish_replayed(&req.topic, message).await?;
            }
            self.audit_replay(actor, &req, &dlq_topic, &matched_offsets)
                .await;
        }

        Ok(ReplayDlqResponse {
            success: true,
            source_dlq_topic: dlq_topic,
            target_topic: req.topic,
            replayed_count: matched_offsets.len() as u32,
            last_replayed_offset,
            dry_run: req.dry_run,
            matched_offsets,
        })
    }

    /// The explicit `dlq_topic`, else the subscription's dead-letter topic, else
    /// `{topic}/{subscription}-dlq`.
    async fn replay_source_topic(&self, req: &ReplayDlqRequest) -> String {
        if let Some(explicit) = req
            .dlq_topic
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return explicit.to_string();
        }
        let configured = self
            .resources
            .topic
            .get_subscription_failure_policy(&req.subscription, &req.topic)
            .await
            .ok()
            .flatten()
            .and_then(|policy| policy.dead_letter_topic);
        configured.unwrap_or_else(|| {
            format!(
                "{}/{}-dlq",
                req.topic.trim_end_matches('/'),
                req.subscription
            )
        })
    }

    /// Publish through the replicator, which follows the topic to its owner. When that
    /// fails and the topic is loaded here, append to its store directly.
    async fn publish_replayed(&self, topic: &str, message: StreamMessage) -> Result<(), Status> {
        let Err(err) = self
            .broker_service
            .replicator
            .publish_message_async(topic, message.clone())
            .await
        else {
            return Ok(());
        };
        let registry = &self.broker_service.topic_registry;
        let store = registry
            .get_topic(topic)
            .or_else(|| registry.get_topic(topic.trim_start_matches('/')))
            .and_then(|loaded| loaded.topic_store().cloned());
        match store {
            Some(store) => store
                .store_message(message)
                .await
                .map(|_| ())
                .map_err(|e| Status::internal(format!("failed replaying DLQ message: {e}"))),
            None => Err(Status::internal(format!(
                "failed replaying DLQ message via replicator: {err}"
            ))),
        }
    }

    async fn audit_replay(
        &self,
        actor: &str,
        req: &ReplayDlqRequest,
        dlq_topic: &str,
        offsets: &[u64],
    ) {
        let _ = crate::audit::record_audit_event(
            &self.resources.store,
            actor,
            "replay_dlq",
            &req.topic,
            serde_json::json!({
                "subscription": req.subscription,
                "source_dlq_topic": dlq_topic,
                "replayed_count": offsets.len(),
                "last_replayed_offset": offsets.last(),
            }),
        )
        .await;
    }
}

fn replay_batch_size(requested: u32) -> u32 {
    match requested {
        0 => DEFAULT_REPLAY_BATCH,
        n => n.min(MAX_REPLAY_BATCH),
    }
}

/// A dead letter turned back into a new message for `req.topic`: the failure
/// attributes are dropped and the replay is recorded in two attributes.
fn prepare_replay(
    mut message: StreamMessage,
    req: &ReplayDlqRequest,
    dlq_topic: &str,
) -> StreamMessage {
    message
        .attributes
        .retain(|key, _| !DEAD_LETTER_ATTRIBUTES.contains(&key.as_str()));
    message.attributes.insert(
        "x-danube-replayed-from-dlq".to_string(),
        dlq_topic.to_string(),
    );
    message.attributes.insert(
        "x-danube-replayed-subscription".to_string(),
        req.subscription.clone(),
    );
    message.msg_id.producer_id = 0;
    message.msg_id.topic_name = req.topic.clone();
    message.msg_id.topic_offset = 0;
    message.subscription_name = None;
    message
}

/// Whether a dead letter belongs to a replay of `(target_topic, subscription)`.
///
/// Shared DLQs hold dead letters from several subscriptions. Messages tagged with
/// `x-original-subscription` or `x-original-topic` must match the request; untagged
/// messages (for example published by hand) are accepted.
fn dlq_message_matches_replay(
    attributes: &HashMap<String, String>,
    target_topic: &str,
    subscription: &str,
) -> bool {
    if let Some(orig_sub) = attributes.get("x-original-subscription") {
        if orig_sub != subscription {
            return false;
        }
    }
    if let Some(orig_topic) = attributes.get("x-original-topic") {
        if orig_topic.trim_start_matches('/') != target_topic.trim_start_matches('/') {
            return false;
        }
    }
    true
}

/// Scan forward from `start_offset` up to the DLQ head, collecting up to `max_messages`
/// entries matching `(target_topic, subscription)`.
async fn collect_matching_dlq_messages(
    store: &TopicStore,
    start_offset: u64,
    max_messages: u32,
    target_topic: &str,
    subscription: &str,
) -> Result<Vec<StreamMessage>, Status> {
    let head = store.current_offset();
    if head == 0 || start_offset >= head || max_messages == 0 {
        return Ok(Vec::new());
    }

    let mut matched = Vec::with_capacity(max_messages.min(SCAN_CHUNK) as usize);
    let mut cursor = start_offset;
    while cursor < head && matched.len() < max_messages as usize {
        let chunk = collect_topic_messages(store, cursor, SCAN_CHUNK).await?;
        let Some(last_offset) = chunk.last().map(|m| m.msg_id.topic_offset) else {
            break;
        };
        let wanted = max_messages as usize - matched.len();
        matched.extend(
            chunk
                .into_iter()
                .filter(|m| dlq_message_matches_replay(&m.attributes, target_topic, subscription))
                .take(wanted),
        );
        cursor = last_offset.saturating_add(1);
    }
    Ok(matched)
}

#[cfg(test)]
#[path = "dlq_replay_test.rs"]
mod tests;
