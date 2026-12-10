use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Path, Query, State},
    response::IntoResponse,
    Json,
};
use danube_core::admin_proto::{
    BrokerInfo, GetBrokerLogsRequest, GetMetricsSnapshotRequest, MetricSeries, TopicInfo,
};
use serde::{Deserialize, Serialize};

use crate::metrics::queries::fetch_topic_series;
use crate::server::app::{AppState, CacheEntry};
use crate::server::ui::shared::{connect_broker_client, normalize_topic_key};
use crate::server::ui::telemetry::{compute_rate_series_from_history, fetch_broker_telemetry};
use crate::server::ui::topic_series::Series;

#[derive(Clone, Serialize)]
pub struct BrokerPage {
    pub timestamp: String,
    pub telemetry_source: String,
    pub broker: BrokerIdentity,
    pub metrics: BrokerMetrics,
    pub topics: Vec<BrokerTopicMini>,
    pub errors: Vec<String>,
}

#[derive(Clone, Serialize)]
pub struct BrokerTopicMini {
    pub name: String,
    pub delivery: String,
    pub producers_connected: u64,
    pub consumers_connected: u64,
    pub subscriptions: u64,
}

#[derive(Clone, Serialize)]
pub struct BrokerMetrics {
    pub rpc_total: u64,
    pub rpc_rate_1m: f64,
    pub topics_owned: u64,
    pub producers_connected: u64,
    pub consumers_connected: u64,
    pub subscriptions_total: u64,
    pub messages_in_total: u64,
    pub messages_out_total: u64,
    pub messages_in_rate: f64,
    pub messages_out_rate: f64,
    pub inbound_bytes_total: u64,
    pub outbound_bytes_total: u64,
    pub bytes_in_rate: f64,
    pub bytes_out_rate: f64,
}

#[derive(Clone, Serialize)]
pub struct BrokerIdentity {
    pub broker_id: String,
    pub broker_addr: String,
    pub broker_role: String,
    pub broker_status: String,
    pub admin_addr: String,
    pub metrics_addr: String,
}

#[derive(Clone, Serialize)]
pub struct BrokerSeriesResponse {
    pub telemetry_source: String,
    pub series: Vec<Series>,
    pub errors: Vec<String>,
}

#[derive(Deserialize)]
pub struct BrokerSeriesParams {
    pub from: i64,
    pub to: i64,
    #[serde(default)]
    pub step: String,
}

#[derive(Deserialize)]
pub struct BrokerLogsParams {
    #[serde(default)]
    pub level: String,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub contains: String,
    pub limit: Option<u32>,
}

#[derive(Clone, Serialize)]
pub struct BrokerLogEntryDto {
    pub timestamp_ms: u64,
    pub level: String,
    pub target: String,
    pub message: String,
    pub fields: HashMap<String, String>,
}

#[derive(Clone, Serialize)]
pub struct BrokerLogsResponse {
    pub broker_id: String,
    pub total_buffered: u64,
    pub entries: Vec<BrokerLogEntryDto>,
}

pub async fn broker_page(
    Path(broker_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    {
        let cache = state.broker_page_cache.lock().await;
        if let Some(entry) = cache.get(&broker_id) {
            if entry.expires_at > Instant::now() {
                return Json(entry.value.clone()).into_response();
            }
        }
        drop(cache);
    }

    let br = match fetch_target_broker(&state, &broker_id).await {
        Ok(v) => v,
        Err(e) => {
            return (
                axum::http::StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    let mut errors = Vec::new();
    let req = danube_core::admin_proto::BrokerRequest {
        broker_id: broker_id.clone(),
    };
    let mut topic_infos: Vec<TopicInfo> = match state.client.list_broker_topics(req).await {
        Ok(resp) => resp.topics,
        Err(e) => {
            errors.push(format!("list_broker_topics failed: {}", e));
            Vec::new()
        }
    };
    topic_infos.sort_by(|a, b| a.name.cmp(&b.name));

    let topic_names: HashSet<String> = topic_infos.iter().map(|t| t.name.clone()).collect();
    let telemetry = fetch_broker_telemetry(
        &state,
        &broker_id,
        &br.admin_addr,
        &br.broker_addr,
        &topic_names,
    )
    .await;

    let topics: Vec<BrokerTopicMini> = topic_infos
        .iter()
        .map(|info| {
            let key = normalize_topic_key(&info.name);
            let (p, c, s) = telemetry
                .per_topic_active
                .get(&key)
                .copied()
                .unwrap_or((0, 0, 0));
            BrokerTopicMini {
                name: info.name.clone(),
                delivery: info.delivery.clone(),
                producers_connected: p,
                consumers_connected: c,
                subscriptions: s,
            }
        })
        .collect();

    let metrics = BrokerMetrics {
        rpc_total: telemetry.rpc_total,
        rpc_rate_1m: telemetry.rpc_rate_1m,
        topics_owned: topic_infos.len() as u64,
        producers_connected: telemetry.producers,
        consumers_connected: telemetry.consumers,
        subscriptions_total: telemetry.subscriptions,
        messages_in_total: telemetry.messages_in_total,
        messages_out_total: telemetry.messages_out_total,
        messages_in_rate: telemetry.messages_in_rate,
        messages_out_rate: telemetry.messages_out_rate,
        inbound_bytes_total: telemetry.bytes_in_total,
        outbound_bytes_total: telemetry.bytes_out_total,
        bytes_in_rate: telemetry.bytes_in_rate,
        bytes_out_rate: telemetry.bytes_out_rate,
    };

    let page = BrokerPage {
        timestamp: chrono::Utc::now().to_rfc3339(),
        telemetry_source: telemetry.source.to_string(),
        broker: BrokerIdentity {
            broker_id,
            broker_addr: br.broker_addr,
            broker_role: br.broker_role,
            broker_status: br.broker_status,
            admin_addr: br.admin_addr,
            metrics_addr: br.metrics_addr,
        },
        metrics,
        topics,
        errors,
    };

    let mut cache = state.broker_page_cache.lock().await;
    cache.insert(
        page.broker.broker_id.clone(),
        CacheEntry {
            expires_at: Instant::now() + state.ttl,
            value: page.clone(),
        },
    );

    Json(page).into_response()
}

pub async fn broker_series(
    Path(broker_id): Path<String>,
    Query(p): Query<BrokerSeriesParams>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let br = match fetch_target_broker(&state, &broker_id).await {
        Ok(v) => v,
        Err(e) => {
            return (
                axum::http::StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    let now = chrono::Utc::now().timestamp();
    let from = p.from.clamp(now - 24 * 3600, now);
    let to = p.to.clamp(from + 1, now);
    let step = if p.step.trim().is_empty() {
        "15s".to_string()
    } else {
        p.step.clone()
    };

    let q_msg_in = format!(
        "sum(rate(danube_topic_messages_in_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_msg_out = format!(
        "sum(rate(danube_consumer_messages_out_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_bytes_in = format!(
        "sum(rate(danube_topic_bytes_in_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_bytes_out = format!(
        "sum(rate(danube_consumer_bytes_out_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_rpc = format!(
        "sum(rate(danube_broker_rpc_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );

    let (r_in, r_out, r_bin, r_bout, r_rpc) = tokio::join!(
        fetch_topic_series(&state.metrics, &q_msg_in, from, to, &step),
        fetch_topic_series(&state.metrics, &q_msg_out, from, to, &step),
        fetch_topic_series(&state.metrics, &q_bytes_in, from, to, &step),
        fetch_topic_series(&state.metrics, &q_bytes_out, from, to, &step),
        fetch_topic_series(&state.metrics, &q_rpc, from, to, &step),
    );

    if r_in.is_ok() || r_out.is_ok() || r_bin.is_ok() || r_bout.is_ok() || r_rpc.is_ok() {
        let mut errors = Vec::new();
        let mut series = Vec::new();
        for (name, res) in [
            ("messages_in_rate", r_in),
            ("messages_out_rate", r_out),
            ("bytes_in_rate", r_bin),
            ("bytes_out_rate", r_bout),
            ("rpc_rate", r_rpc),
        ] {
            match res {
                Ok(points) => series.push(Series {
                    name: name.to_string(),
                    labels: None,
                    points,
                }),
                Err(e) => errors.push(format!("{} {}", name, e)),
            }
        }
        return Json(BrokerSeriesResponse {
            telemetry_source: "prometheus".to_string(),
            series,
            errors,
        })
        .into_response();
    }

    // Prometheus unreachable -> fall back to broker gRPC GetMetricsSnapshot ring-buffer history
    let client = connect_broker_client(&state, &br.admin_addr, &br.broker_addr).await;
    let window_seconds = ((to - from).clamp(60, 3600)) as u32;
    match client
        .get_metrics_snapshot(GetMetricsSnapshotRequest {
            metric_names: vec![
                "danube_topic_messages_in_total".to_string(),
                "danube_consumer_messages_out_total".to_string(),
                "danube_topic_bytes_in_total".to_string(),
                "danube_consumer_bytes_out_total".to_string(),
                "danube_broker_rpc_total".to_string(),
            ],
            window_seconds,
        })
        .await
    {
        Ok(resp) => {
            let from_ms = from * 1000;
            let to_ms = to * 1000;
            let by_name = |metric: &str| -> Vec<&MetricSeries> {
                resp.series
                    .iter()
                    .filter(|s| s.name == metric)
                    .collect()
            };

            let series = vec![
                Series {
                    name: "messages_in_rate".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &by_name("danube_topic_messages_in_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "messages_out_rate".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &by_name("danube_consumer_messages_out_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "bytes_in_rate".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &by_name("danube_topic_bytes_in_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "bytes_out_rate".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &by_name("danube_consumer_bytes_out_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "rpc_rate".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &by_name("danube_broker_rpc_total"),
                        from_ms,
                        to_ms,
                    ),
                },
            ];

            Json(BrokerSeriesResponse {
                telemetry_source: "grpc".to_string(),
                series,
                errors: Vec::new(),
            })
            .into_response()
        }
        Err(e) => Json(BrokerSeriesResponse {
            telemetry_source: "none".to_string(),
            series: Vec::new(),
            errors: vec![format!("gRPC telemetry snapshot failed: {}", e)],
        })
        .into_response(),
    }
}

pub async fn broker_logs(
    Path(broker_id): Path<String>,
    Query(p): Query<BrokerLogsParams>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let br = match fetch_target_broker(&state, &broker_id).await {
        Ok(v) => v,
        Err(e) => {
            return (
                axum::http::StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    let client = connect_broker_client(&state, &br.admin_addr, &br.broker_addr).await;
    let limit = p.limit.unwrap_or(200).clamp(1, 1000);

    match client
        .get_broker_logs(GetBrokerLogsRequest {
            level: p.level,
            target: p.target,
            contains: p.contains,
            since_ms: 0,
            limit,
        })
        .await
    {
        Ok(resp) => {
            let entries = resp
                .entries
                .into_iter()
                .map(|e| BrokerLogEntryDto {
                    timestamp_ms: e.timestamp_ms,
                    level: e.level,
                    target: e.target,
                    message: e.message,
                    fields: e.fields,
                })
                .collect();
            Json(BrokerLogsResponse {
                broker_id: resp.broker_id.to_string(),
                total_buffered: resp.total_buffered,
                entries,
            })
            .into_response()
        }
        Err(e) => {
            let (code, body) = crate::server::http::map_error(e);
            (code, body).into_response()
        }
    }
}

async fn fetch_target_broker(state: &AppState, broker_id: &str) -> anyhow::Result<BrokerInfo> {
    let brokers = state.client.list_brokers().await?;
    for br in brokers.brokers.into_iter() {
        if br.broker_id == broker_id {
            return Ok(br);
        }
    }
    Err(anyhow::anyhow!("unknown broker: {}", broker_id))
}
