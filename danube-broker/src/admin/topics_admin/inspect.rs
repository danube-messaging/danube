//! Read-only inspection handlers, served by the topic owner: peek, time range,
//! JSON samples, schema inference and the consumer stall explanation.

use crate::admin::DanubeAdminImpl;
use crate::subscription::SubscriptionPoisonPolicy as BrokerSubscriptionPoisonPolicy;
use danube_core::admin_proto::{
    ExplainConsumerStallRequest, ExplainConsumerStallResponse, GetTopicTimeRangeResponse,
    InferTopicSchemaRequest, InferTopicSchemaResponse, PeekMessagesRequest, PeekMessagesResponse,
    PeekedMessage, SampleTopicJsonRequest, SampleTopicJsonResponse, TopicRequest,
};
use std::collections::{BTreeMap, BTreeSet};

use super::collect_topic_messages;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use tonic::{Request, Response, Status};

pub(super) async fn peek_messages(
    admin: &DanubeAdminImpl,
    request: Request<PeekMessagesRequest>,
) -> std::result::Result<Response<PeekMessagesResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ReadPayload,
        &admin.resources.security,
    )
    .await?;

    let count = req.count.clamp(1, 100);
    let store = admin.resolve_topic_store(&req.topic).await?;
    let raw_msgs = collect_topic_messages(&store, req.start_offset, count).await?;

    let messages = raw_msgs
        .into_iter()
        .map(|msg| PeekedMessage {
            offset: msg.msg_id.topic_offset,
            publish_time: msg.publish_time,
            producer_name: msg.producer_name,
            payload: msg.payload.to_vec(),
            attributes: msg.attributes,
            routing_key: msg.routing_key.unwrap_or_default(),
        })
        .collect();

    Ok(Response::new(PeekMessagesResponse {
        topic: req.topic,
        messages,
    }))
}

pub(super) async fn get_topic_time_range(
    admin: &DanubeAdminImpl,
    request: Request<TopicRequest>,
) -> std::result::Result<Response<GetTopicTimeRangeResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    let store = admin.resolve_topic_store(&req.name).await?;
    let head = store.current_offset();
    if head == 0 {
        return Ok(Response::new(GetTopicTimeRangeResponse {
            topic: req.name,
            has_messages: false,
            min_offset: 0,
            max_offset: 0,
            earliest_publish_time: 0,
            latest_publish_time: 0,
        }));
    }

    let first = collect_topic_messages(&store, 0, 1).await?;
    let latest_start = head.saturating_sub(1);
    let last = collect_topic_messages(&store, latest_start, 1).await?;

    let earliest = first.first();
    let latest = last.last().or(earliest);

    Ok(Response::new(GetTopicTimeRangeResponse {
        topic: req.name,
        has_messages: earliest.is_some() || latest.is_some(),
        min_offset: earliest.map(|m| m.msg_id.topic_offset).unwrap_or(0),
        max_offset: latest
            .map(|m| m.msg_id.topic_offset)
            .unwrap_or(head.saturating_sub(1)),
        earliest_publish_time: earliest.map(|m| m.publish_time).unwrap_or(0),
        latest_publish_time: latest.map(|m| m.publish_time).unwrap_or(0),
    }))
}

pub(super) async fn sample_topic_json(
    admin: &DanubeAdminImpl,
    request: Request<SampleTopicJsonRequest>,
) -> std::result::Result<Response<SampleTopicJsonResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ReadPayload,
        &admin.resources.security,
    )
    .await?;

    let count = req.count.clamp(1, 100);
    let store = admin.resolve_topic_store(&req.topic).await?;
    let head = store.current_offset();
    let start = head.saturating_sub(count as u64);
    let msgs = collect_topic_messages(&store, start, count).await?;

    let json_samples = msgs
        .into_iter()
        .filter_map(|m| {
            let s = String::from_utf8(m.payload.to_vec()).ok()?;
            let parsed: serde_json::Value = serde_json::from_str(&s).ok()?;
            serde_json::to_string(&parsed).ok()
        })
        .collect();

    Ok(Response::new(SampleTopicJsonResponse {
        topic: req.topic,
        json_samples,
    }))
}

pub(super) async fn explain_consumer_stall(
    admin: &DanubeAdminImpl,
    request: Request<ExplainConsumerStallRequest>,
) -> std::result::Result<Response<ExplainConsumerStallResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;
    // Live dispatch state exists only on the owning broker.
    admin.ensure_topic_served_here(&req.topic).await?;

    let subs = admin
        .resources
        .topic
        .get_subscription_for_topic(&req.topic)
        .await;
    if !subs.iter().any(|s| s == &req.subscription) {
        return Ok(Response::new(ExplainConsumerStallResponse {
            topic: req.topic,
            subscription: req.subscription,
            status: "subscription_not_found".to_string(),
            consumer_count: 0,
            backlog: 0,
            in_flight_count: 0,
            ack_timeout_pending: false,
            diagnosis: "Subscription does not exist on this topic yet.".to_string(),
            suggestions: vec![
                "Verify the subscription name or wait for a consumer to subscribe.".to_string(),
            ],
        }));
    }

    let cursor = admin
        .resources
        .topic
        .get_subscription_cursor(&req.subscription, &req.topic)
        .await
        .unwrap_or(None);
    let policy = admin
        .resources
        .topic
        .get_subscription_failure_policy(&req.subscription, &req.topic)
        .await
        .unwrap_or(None)
        .unwrap_or_default();

    let topic_opt = admin
        .broker_service
        .topic_registry
        .get_topic(&req.topic)
        .or_else(|| {
            admin
                .broker_service
                .topic_registry
                .get_topic(req.topic.trim_start_matches('/'))
        });

    let live = match topic_opt.as_ref() {
        Some(topic) => topic.subscription_window_status(&req.subscription).await,
        None => None,
    };

    let (consumer_count, max_unacked, wal_head, runtime_policy) = if let Some(ref topic) = topic_opt
    {
        if let Some((c, max_u, head, p)) = topic.inspect_subscription(&req.subscription).await {
            (c as u64, max_u as u64, head, p)
        } else {
            (
                0,
                1000,
                topic.topic_store().map(|s| s.current_offset()).unwrap_or(0),
                policy.clone(),
            )
        }
    } else {
        let store_head = admin
            .resolve_topic_store(&req.topic)
            .await
            .map(|s| s.current_offset())
            .unwrap_or(0);
        (0, 1000, store_head, policy.clone())
    };

    let backlog = if let Some(w) = live {
        w.lag_messages
    } else if wal_head == 0 {
        0
    } else {
        match cursor {
            Some(c) => wal_head.saturating_sub(1).saturating_sub(c),
            None => wal_head,
        }
    };

    let mut suggestions = Vec::new();
    let (status, diagnosis, in_flight_count, ack_timeout_pending) = if backlog == 0 {
        (
            "caught_up".to_string(),
            "Subscription cursor is caught up with the topic WAL head.".to_string(),
            0,
            false,
        )
    } else if consumer_count == 0 {
        suggestions.push("Reconnect or start at least one consumer on this subscription.".into());
        (
            "no_active_consumers".to_string(),
            format!("{backlog} messages are backlogged, but 0 active consumers are connected."),
            0,
            false,
        )
    } else {
        // Read the dispatcher's real window. It does not answer when it is stuck,
        // which is itself the diagnosis.
        if topic_opt.is_some() && live.is_none() {
            suggestions.push(
                "The subscription's dispatcher did not report its window within 1s: it may be stuck. Reconnecting does not help; seek the subscription or restart the broker, and report it."
                    .into(),
            );
        }
        let (in_flight, ack_timeout_pending) =
            live.map_or((0, false), |w| (w.in_flight as u64, w.ack_timeout_pending));
        let poison_block = matches!(
            runtime_policy.poison_policy,
            BrokerSubscriptionPoisonPolicy::Block
        );
        if poison_block {
            suggestions.push(
                "Subscription uses poison_policy=Block; inspect poison/head message or switch to DeadLetter."
                    .into(),
            );
        }
        suggestions.push(format!(
            "ack_timeout_ms={} max_redelivery_count={}; check slow handlers or call extend_lease.",
            runtime_policy.ack_timeout_ms, runtime_policy.max_redelivery_count
        ));
        suggestions.push(
            "Use `danube topic subscription seek` or `peek_messages` on the cursor offset to inspect stuck payloads."
                .into(),
        );
        (
            "backlogged_or_stalled".to_string(),
            format!(
                "{consumer_count} active consumer(s) connected with {backlog} unacked messages pending ({in_flight} in flight, window limit {max_unacked})."
            ),
            in_flight,
            ack_timeout_pending,
        )
    };

    Ok(Response::new(ExplainConsumerStallResponse {
        topic: req.topic,
        subscription: req.subscription,
        status,
        consumer_count,
        backlog,
        in_flight_count,
        ack_timeout_pending,
        diagnosis,
        suggestions,
    }))
}

pub(super) async fn infer_topic_schema(
    admin: &DanubeAdminImpl,
    request: Request<InferTopicSchemaRequest>,
) -> std::result::Result<Response<InferTopicSchemaResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ReadPayload,
        &admin.resources.security,
    )
    .await?;

    let sample_size = if req.sample_size == 0 {
        100
    } else {
        req.sample_size.clamp(1, 500)
    };

    let store = admin.resolve_topic_store(&req.topic).await?;
    let head = store.current_offset();
    let start = head.saturating_sub(sample_size as u64);
    let msgs = collect_topic_messages(&store, start, sample_size).await?;
    let sampled_count = msgs.len() as u32;

    let mut json_values = Vec::new();
    for msg in &msgs {
        if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&msg.payload) {
            json_values.push(val);
        }
    }
    let valid_json_count = json_values.len() as u32;
    if json_values.is_empty() {
        return Err(Status::failed_precondition(format!(
            "no valid JSON payloads found in {} sampled messages for '{}'",
            sampled_count, req.topic
        )));
    }

    let schema = infer_draft07_schema_from_json_samples(&json_values);
    let json_schema = serde_json::to_string_pretty(&schema)
        .map_err(|e| Status::internal(format!("failed to serialize JSON schema: {e}")))?;

    Ok(Response::new(InferTopicSchemaResponse {
        topic: req.topic,
        json_schema,
        sampled_count,
        valid_json_count,
    }))
}

#[derive(Debug, Clone, Default)]
struct SchemaAccumulator {
    types: BTreeSet<&'static str>,
    object_fields: BTreeMap<String, SchemaAccumulator>,
    field_presence: BTreeMap<String, usize>,
    object_count: usize,
    array_item: Option<Box<SchemaAccumulator>>,
}

impl SchemaAccumulator {
    fn observe(&mut self, val: &serde_json::Value) {
        match val {
            serde_json::Value::Null => {
                self.types.insert("null");
            }
            serde_json::Value::Bool(_) => {
                self.types.insert("boolean");
            }
            serde_json::Value::Number(n) => {
                if n.is_i64() || n.is_u64() {
                    self.types.insert("integer");
                } else {
                    self.types.insert("number");
                }
            }
            serde_json::Value::String(_) => {
                self.types.insert("string");
            }
            serde_json::Value::Array(items) => {
                self.types.insert("array");
                let entry = self
                    .array_item
                    .get_or_insert_with(|| Box::new(SchemaAccumulator::default()));
                for item in items {
                    entry.observe(item);
                }
            }
            serde_json::Value::Object(map) => {
                self.types.insert("object");
                self.object_count += 1;
                for (k, v) in map {
                    *self.field_presence.entry(k.clone()).or_insert(0) += 1;
                    self.object_fields.entry(k.clone()).or_default().observe(v);
                }
            }
        }
    }

    fn to_json_schema(&self, is_root: bool) -> serde_json::Value {
        let mut obj = serde_json::Map::new();
        if is_root {
            obj.insert(
                "$schema".to_string(),
                serde_json::Value::String("http://json-schema.org/draft-07/schema#".to_string()),
            );
        }

        // Normalize {integer, number} -> number
        let mut normalized_types = self.types.clone();
        if normalized_types.contains("integer") && normalized_types.contains("number") {
            normalized_types.remove("integer");
        }

        if normalized_types.len() == 1 {
            let t = normalized_types.iter().next().copied().unwrap();
            obj.insert("type".to_string(), serde_json::Value::String(t.to_string()));
        } else if normalized_types.len() > 1 {
            let arr = normalized_types
                .iter()
                .map(|t| serde_json::Value::String((*t).to_string()))
                .collect();
            obj.insert("type".to_string(), serde_json::Value::Array(arr));
        }

        if self.types.contains("object") && !self.object_fields.is_empty() {
            let mut props = serde_json::Map::new();
            let mut required = Vec::new();
            for (k, sub) in &self.object_fields {
                props.insert(k.clone(), sub.to_json_schema(false));
                if self.field_presence.get(k).copied().unwrap_or(0) == self.object_count {
                    required.push(serde_json::Value::String(k.clone()));
                }
            }
            obj.insert("properties".to_string(), serde_json::Value::Object(props));
            if !required.is_empty() {
                obj.insert("required".to_string(), serde_json::Value::Array(required));
            }
        }

        if self.types.contains("array") {
            if let Some(ref items) = self.array_item {
                if !items.types.is_empty() {
                    obj.insert("items".to_string(), items.to_json_schema(false));
                }
            }
        }

        serde_json::Value::Object(obj)
    }
}

/// Infer a Draft-07 JSON Schema across multiple JSON samples:
/// fields present in every valid object sample are marked `required`;
/// fields missing in some objects stay optional, and mixed/nullable fields emit type unions.
pub(crate) fn infer_draft07_schema_from_json_samples(
    samples: &[serde_json::Value],
) -> serde_json::Value {
    let mut acc = SchemaAccumulator::default();
    for sample in samples {
        acc.observe(sample);
    }
    acc.to_json_schema(true)
}

#[cfg(test)]
#[path = "inspect_test.rs"]
mod tests;
