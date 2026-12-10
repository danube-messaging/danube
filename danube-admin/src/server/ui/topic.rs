use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Path, State},
    response::IntoResponse,
    Json,
};
use serde::Serialize;
use tokio::task::JoinSet;

use crate::metrics::queries::{
    fetch_latency_percentiles, fetch_message_size, fetch_producer_quality, fetch_reliable_metrics,
    fetch_topic_active, fetch_topic_core, fetch_topic_rates,
};
use crate::server::app::{AppState, CacheEntry};
use crate::server::ui::telemetry::fetch_topic_telemetry_fallback;

#[derive(Clone, Serialize)]
pub struct TopicPage {
    pub timestamp: String,
    pub telemetry_source: String,
    pub topic: Topic,
    pub metrics: TopicMetrics,
    pub errors: Vec<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct Topic {
    pub name: String,
    pub broker_id: String,
    pub delivery: String,
    pub schema_subject: Option<String>,
    pub schema_id: Option<u64>,
    pub schema_version: Option<u32>,
    pub schema_type: Option<String>,
    pub compatibility_mode: Option<String>,
    pub intent: Option<String>,
    pub validation_policy: Option<String>,
    pub payload_validation: Option<bool>,
    pub subscriptions: Vec<SubscriptionDetail>,
}

#[derive(Debug, Serialize, Clone)]
pub struct SubscriptionDetail {
    pub name: String,
    pub subscription_type: String,
    pub failure_policy: Option<SubscriptionFailurePolicy>,
}

#[derive(Debug, Serialize, Clone)]
pub struct SubscriptionFailurePolicy {
    pub max_redelivery_count: u32,
    pub ack_timeout_ms: u64,
    pub base_redelivery_delay_ms: u64,
    pub max_redelivery_delay_ms: u64,
    pub backoff_strategy: String, // "fixed" | "exponential"
    pub dead_letter_topic: Option<String>,
    pub poison_policy: String, // "dead_letter" | "block" | "drop"
}

#[derive(Clone, Serialize)]
pub struct TopicMetrics {
    pub core: CoreCounters,
    pub active: ActiveEntities,
    pub rates: Rates,
    pub quality: ProducerQuality,
    pub latency_size: LatencyAndSize,
    pub reliable: Option<ReliableTopicMetrics>,
}

#[derive(Clone, Serialize)]
pub struct CoreCounters {
    pub msg_in_total: u64,
    pub msg_out_total: u64,
    pub bytes_in_total: u64,
    pub bytes_out_total: u64,
}

#[derive(Clone, Serialize)]
pub struct ActiveEntities {
    pub producers: u64,
    pub consumers: u64,
    pub subscriptions: u64,
}

#[derive(Clone, Serialize)]
pub struct Rates {
    pub publish_rate_1m: f64,
    pub dispatch_rate_1m: f64,
}

#[derive(Clone, Serialize)]
pub struct ProducerQuality {
    pub send_ok_total: u64,
    pub send_error_total: u64,
    pub send_error_by_code: Vec<(String, u64)>,
}

#[derive(Clone, Serialize)]
pub struct LatencyAndSize {
    pub send_latency_ms_p50: f64,
    pub send_latency_ms_p95: f64,
    pub send_latency_ms_p99: f64,
    pub msg_size_bytes_avg: f64,
}

#[derive(Clone, Serialize)]
pub struct ReliableTopicMetrics {
    pub wal_append_total: u64,
    pub wal_append_bytes_total: u64,
    pub wal_flush_total: u64,
    pub wal_flush_latency_ms_p50: f64,
    pub wal_flush_latency_ms_p95: f64,
    pub wal_flush_latency_ms_p99: f64,
    pub cloud_upload_bytes_total: u64,
    pub cloud_upload_objects_total: u64,
}

pub async fn topic_page(
    Path(topic): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    {
        let cache = state.topic_page_cache.lock().await;
        if let Some(entry) = cache.get(&topic) {
            if entry.expires_at > Instant::now() {
                return Json(entry.value.clone()).into_response();
            }
        }
        drop(cache);
    }

    let (desc, subs) = match fetch_core_topic_data(&state, &topic).await {
        Ok(v) => v,
        Err(e) => {
            let (code, body) = crate::server::http::map_error(e);
            return (code, body).into_response();
        }
    };

    let (metrics_res, subscriptions) = tokio::join!(
        query_topic_metrics(&state, &topic, &desc.broker_id, &desc.delivery),
        fetch_subscription_details(&state, &topic, subs.subscriptions)
    );
    let (metrics, telemetry_source, errors) = metrics_res;

    let topic_dto = Topic {
        name: desc.name,
        broker_id: desc.broker_id,
        delivery: desc.delivery,
        schema_subject: desc.schema_subject,
        schema_id: desc.schema_id,
        schema_version: desc.schema_version,
        schema_type: desc.schema_type,
        compatibility_mode: desc.compatibility_mode,
        intent: desc.intent,
        validation_policy: desc.validation_policy,
        payload_validation: desc.payload_validation,
        subscriptions,
    };

    let dto = TopicPage {
        timestamp: chrono::Utc::now().to_rfc3339(),
        telemetry_source: telemetry_source.to_string(),
        topic: topic_dto,
        metrics,
        errors,
    };

    let mut cache = state.topic_page_cache.lock().await;
    cache.insert(
        topic,
        CacheEntry {
            expires_at: Instant::now() + state.ttl,
            value: dto.clone(),
        },
    );

    Json(dto).into_response()
}

async fn fetch_core_topic_data(
    state: &AppState,
    topic: &str,
) -> anyhow::Result<(
    danube_core::admin_proto::DescribeTopicResponse,
    danube_core::admin_proto::SubscriptionListResponse,
)> {
    let desc_req = danube_core::admin_proto::DescribeTopicRequest {
        name: topic.to_string(),
    };
    let subs_req = danube_core::admin_proto::TopicRequest {
        name: topic.to_string(),
        ..Default::default()
    };
    let (desc_res, subs_res) = tokio::join!(
        state.client.describe_topic(desc_req),
        state.client.list_subscriptions(subs_req)
    );
    Ok((desc_res?, subs_res?))
}

async fn fetch_subscription_details(
    state: &Arc<AppState>,
    topic: &str,
    sub_names: Vec<String>,
) -> Vec<SubscriptionDetail> {
    let mut seen_subs = std::collections::HashSet::new();
    let mut unique_names = Vec::new();
    for sub_name in sub_names {
        if sub_name == "cursor" || sub_name == "failure_policy" {
            continue;
        }
        if seen_subs.insert(sub_name.clone()) {
            unique_names.push(sub_name);
        }
    }

    let mut join_set = JoinSet::new();
    for (idx, sub_name) in unique_names.into_iter().enumerate() {
        let st = Arc::clone(state);
        let t = topic.to_string();
        join_set.spawn(async move {
            let req = danube_core::admin_proto::GetSubscriptionFailurePolicyRequest {
                topic: t,
                subscription: sub_name.clone(),
            };
            let (failure_policy, sub_type) =
                match st.client.get_subscription_failure_policy(req).await {
                    Ok(res) => {
                        let fp = res.failure_policy.map(|fp| {
                            let backoff_strategy = match fp.backoff_strategy {
                                1 => "exponential".to_string(),
                                _ => "fixed".to_string(),
                            };
                            let poison_policy = match fp.poison_policy {
                                0 => "dead_letter".to_string(),
                                1 => "block".to_string(),
                                2 => "drop".to_string(),
                                _ => "unknown".to_string(),
                            };
                            SubscriptionFailurePolicy {
                                max_redelivery_count: fp.max_redelivery_count,
                                ack_timeout_ms: fp.ack_timeout_ms,
                                base_redelivery_delay_ms: fp.base_redelivery_delay_ms,
                                max_redelivery_delay_ms: fp.max_redelivery_delay_ms,
                                backoff_strategy,
                                dead_letter_topic: fp.dead_letter_topic,
                                poison_policy,
                            }
                        });
                        let sub_t = match res.subscription_type {
                            1 => "Shared".to_string(),
                            2 => "Failover".to_string(),
                            3 => "KeyShared".to_string(),
                            _ => "Exclusive".to_string(),
                        };
                        (fp, sub_t)
                    }
                    Err(_) => (None, "Exclusive".to_string()),
                };
            (
                idx,
                SubscriptionDetail {
                    name: sub_name,
                    subscription_type: sub_type,
                    failure_policy,
                },
            )
        });
    }

    let mut indexed = Vec::new();
    while let Some(res) = join_set.join_next().await {
        if let Ok(item) = res {
            indexed.push(item);
        }
    }
    indexed.sort_by_key(|(idx, _)| *idx);
    indexed.into_iter().map(|(_, detail)| detail).collect()
}

async fn query_topic_metrics(
    state: &AppState,
    topic: &str,
    broker_id: &str,
    delivery: &str,
) -> (TopicMetrics, &'static str, Vec<String>) {
    let (
        (core_data, core_errs),
        (active_data, active_errs),
        (rates_data, rates_errs),
        (quality_data, quality_errs),
        (latency_data, latency_errs),
        (size_data, size_errs),
        (reliable_data, reliable_errs),
    ) = tokio::join!(
        fetch_topic_core(&state.metrics, topic),
        fetch_topic_active(&state.metrics, topic),
        fetch_topic_rates(&state.metrics, topic),
        fetch_producer_quality(&state.metrics, topic),
        fetch_latency_percentiles(&state.metrics, topic),
        fetch_message_size(&state.metrics, topic),
        fetch_reliable_metrics(&state.metrics, topic),
    );

    // If Prometheus appears unreachable on core queries, fall back to broker gRPC snapshot
    let prom_failed = !core_errs.is_empty() && !active_errs.is_empty() && !rates_errs.is_empty();
    if prom_failed {
        if let Some(fb) = fetch_topic_telemetry_fallback(state, broker_id, topic).await {
            let reliable = if fb.has_reliable || delivery == "Reliable" {
                Some(ReliableTopicMetrics {
                    wal_append_total: fb.wal_append_total,
                    wal_append_bytes_total: fb.wal_append_bytes_total,
                    wal_flush_total: fb.wal_flush_total,
                    wal_flush_latency_ms_p50: 0.0,
                    wal_flush_latency_ms_p95: 0.0,
                    wal_flush_latency_ms_p99: 0.0,
                    cloud_upload_bytes_total: fb.cloud_upload_bytes_total,
                    cloud_upload_objects_total: fb.cloud_upload_objects_total,
                })
            } else {
                None
            };

            return (
                TopicMetrics {
                    core: CoreCounters {
                        msg_in_total: fb.messages_in_total,
                        msg_out_total: fb.messages_out_total,
                        bytes_in_total: fb.bytes_in_total,
                        bytes_out_total: fb.bytes_out_total,
                    },
                    active: ActiveEntities {
                        producers: fb.producers,
                        consumers: fb.consumers,
                        subscriptions: fb.subscriptions,
                    },
                    rates: Rates {
                        publish_rate_1m: fb.publish_rate_1m,
                        dispatch_rate_1m: fb.dispatch_rate_1m,
                    },
                    quality: ProducerQuality {
                        send_ok_total: fb.send_ok_total,
                        send_error_total: fb.send_error_total,
                        send_error_by_code: fb.send_error_by_code,
                    },
                    latency_size: LatencyAndSize {
                        send_latency_ms_p50: latency_data.p50_ms.max(fb.latency_p50_ms),
                        send_latency_ms_p95: 0.0,
                        send_latency_ms_p99: 0.0,
                        msg_size_bytes_avg: fb.msg_size_bytes_avg,
                    },
                    reliable,
                },
                "grpc",
                Vec::new(),
            );
        }
    }

    let mut errors = Vec::new();
    errors.extend(core_errs);
    errors.extend(active_errs);
    errors.extend(rates_errs);
    errors.extend(quality_errs);
    errors.extend(latency_errs);
    errors.extend(size_errs);
    errors.extend(reliable_errs);

    let reliable = reliable_data.map(|r| ReliableTopicMetrics {
        wal_append_total: r.wal_append_total,
        wal_append_bytes_total: r.wal_append_bytes_total,
        wal_flush_total: r.wal_flush_total,
        wal_flush_latency_ms_p50: r.wal_flush_latency_p50_ms,
        wal_flush_latency_ms_p95: r.wal_flush_latency_p95_ms,
        wal_flush_latency_ms_p99: r.wal_flush_latency_p99_ms,
        cloud_upload_bytes_total: r.cloud_upload_bytes_total,
        cloud_upload_objects_total: r.cloud_upload_objects_total,
    });

    (
        TopicMetrics {
            core: CoreCounters {
                msg_in_total: core_data.messages_in_total,
                msg_out_total: core_data.messages_out_total,
                bytes_in_total: core_data.bytes_in_total,
                bytes_out_total: core_data.bytes_out_total,
            },
            active: ActiveEntities {
                producers: active_data.producers,
                consumers: active_data.consumers,
                subscriptions: active_data.subscriptions,
            },
            rates: Rates {
                publish_rate_1m: rates_data.publish_rate_1m,
                dispatch_rate_1m: rates_data.dispatch_rate_1m,
            },
            quality: ProducerQuality {
                send_ok_total: quality_data.send_ok_total,
                send_error_total: quality_data.send_error_total,
                send_error_by_code: quality_data.send_error_by_code,
            },
            latency_size: LatencyAndSize {
                send_latency_ms_p50: latency_data.p50_ms,
                send_latency_ms_p95: latency_data.p95_ms,
                send_latency_ms_p99: latency_data.p99_ms,
                msg_size_bytes_avg: size_data.avg_bytes,
            },
            reliable,
        },
        if prom_failed { "none" } else { "prometheus" },
        errors,
    )
}
