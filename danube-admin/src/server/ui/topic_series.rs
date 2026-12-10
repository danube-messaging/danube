use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    response::IntoResponse,
    Json,
};
use danube_core::admin_proto::{DescribeTopicRequest, GetMetricsSnapshotRequest, MetricSeries};
use serde::{Deserialize, Serialize};

use crate::metrics::queries::{fetch_topic_series, fetch_topic_series_multi};
use crate::server::app::AppState;
use crate::server::ui::shared::normalize_topic_key;
use crate::server::ui::telemetry::{compute_rate_series_from_history, connect_by_broker_id};

#[derive(Clone, Serialize)]
pub struct TopicSeriesResponse {
    pub telemetry_source: String,
    pub series: Vec<Series>,
    pub errors: Vec<String>,
}

#[derive(Clone, Serialize)]
pub struct Series {
    pub name: String,
    pub labels: Option<HashMap<String, String>>,
    pub points: Vec<(i64, f64)>,
}

#[derive(Deserialize)]
pub struct SeriesParams {
    pub from: i64,
    pub to: i64,
    pub step: String,
}

pub async fn topic_series(
    Path(topic): Path<String>,
    Query(p): Query<SeriesParams>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let now = chrono::Utc::now().timestamp();
    let from = p.from.clamp(now - 24 * 3600, now);
    let to = p.to.clamp(from + 1, now);
    let step = if p.step.is_empty() {
        "15s".to_string()
    } else {
        p.step
    };

    let q_publish = format!(
        "sum(rate(danube_topic_messages_in_total{{topic=\"{}\"}}[1m]))",
        topic
    );
    let q_dispatch = format!(
        "sum(rate(danube_consumer_messages_out_total{{topic=\"{}\"}}[1m]))",
        topic
    );
    let q_bytes_in = format!(
        "sum(rate(danube_topic_bytes_in_total{{topic=\"{}\"}}[1m]))",
        topic
    );
    let q_bytes_out = format!(
        "sum(rate(danube_consumer_bytes_out_total{{topic=\"{}\"}}[1m]))",
        topic
    );
    let q_errors_by_code = format!(
        "sum by (error_code) (rate(danube_producer_send_total{{topic=\"{}\",result=\"error\"}}[5m]))",
        topic
    );

    let (r_pub, r_disp, r_bin, r_bout, r_err) = tokio::join!(
        fetch_topic_series(&state.metrics, &q_publish, from, to, &step),
        fetch_topic_series(&state.metrics, &q_dispatch, from, to, &step),
        fetch_topic_series(&state.metrics, &q_bytes_in, from, to, &step),
        fetch_topic_series(&state.metrics, &q_bytes_out, from, to, &step),
        fetch_topic_series_multi(&state.metrics, &q_errors_by_code, from, to, &step),
    );

    if r_pub.is_ok() || r_disp.is_ok() || r_bin.is_ok() || r_bout.is_ok() {
        let mut errors: Vec<String> = Vec::new();
        let mut out: Vec<Series> = Vec::new();

        for (name, res) in [
            ("publish_rate_1m", r_pub),
            ("dispatch_rate_1m", r_disp),
            ("bytes_in_rate_1m", r_bin),
            ("bytes_out_rate_1m", r_bout),
        ] {
            match res {
                Ok(points) => out.push(Series {
                    name: name.to_string(),
                    labels: None,
                    points,
                }),
                Err(e) => errors.push(format!("{} {}", name, e)),
            }
        }

        match r_err {
            Ok(results) => {
                for (metric_labels, points) in results {
                    let mut labels = HashMap::new();
                    if let Some(code) = metric_labels.get("error_code") {
                        labels.insert("error_code".to_string(), code.clone());
                    }
                    out.push(Series {
                        name: "producer_send_errors".to_string(),
                        labels: Some(labels),
                        points,
                    });
                }
            }
            Err(e) => errors.push(format!("producer_send_errors {}", e)),
        }

        return Json(TopicSeriesResponse {
            telemetry_source: "prometheus".to_string(),
            series: out,
            errors,
        })
        .into_response();
    }

    // Fall back to owning broker's gRPC telemetry ring buffer
    let broker_id = state
        .client
        .describe_topic(DescribeTopicRequest {
            name: topic.clone(),
        })
        .await
        .map(|d| d.broker_id)
        .unwrap_or_default();

    let client = connect_by_broker_id(&state, &broker_id).await;
    let window_seconds = ((to - from).clamp(60, 3600)) as u32;
    match client
        .get_metrics_snapshot(GetMetricsSnapshotRequest {
            metric_names: vec![
                "danube_topic_messages_in_total".to_string(),
                "danube_consumer_messages_out_total".to_string(),
                "danube_topic_bytes_in_total".to_string(),
                "danube_consumer_bytes_out_total".to_string(),
            ],
            window_seconds,
        })
        .await
    {
        Ok(resp) => {
            let target = normalize_topic_key(&topic);
            let from_ms = from * 1000;
            let to_ms = to * 1000;
            let matching = |metric: &str| -> Vec<&MetricSeries> {
                resp.series
                    .iter()
                    .filter(|s| {
                        s.name == metric
                            && s.labels
                                .get("topic")
                                .map(|t| normalize_topic_key(t) == target)
                                .unwrap_or(false)
                    })
                    .collect()
            };

            let out = vec![
                Series {
                    name: "publish_rate_1m".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &matching("danube_topic_messages_in_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "dispatch_rate_1m".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &matching("danube_consumer_messages_out_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "bytes_in_rate_1m".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &matching("danube_topic_bytes_in_total"),
                        from_ms,
                        to_ms,
                    ),
                },
                Series {
                    name: "bytes_out_rate_1m".to_string(),
                    labels: None,
                    points: compute_rate_series_from_history(
                        &matching("danube_consumer_bytes_out_total"),
                        from_ms,
                        to_ms,
                    ),
                },
            ];

            Json(TopicSeriesResponse {
                telemetry_source: "grpc".to_string(),
                series: out,
                errors: Vec::new(),
            })
            .into_response()
        }
        Err(e) => Json(TopicSeriesResponse {
            telemetry_source: "none".to_string(),
            series: Vec::new(),
            errors: vec![format!("gRPC telemetry snapshot failed: {}", e)],
        })
        .into_response(),
    }
}
