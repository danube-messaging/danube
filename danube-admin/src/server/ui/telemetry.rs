use std::collections::{BTreeMap, HashMap, HashSet};

use danube_core::admin_proto::{GetMetricsSnapshotRequest, MetricSample, MetricSeries};

use crate::metrics::client::{MetricsClient, PromResponse};
use crate::server::app::AppState;
use crate::server::ui::shared::{connect_broker_client, normalize_topic_key};

#[derive(Clone, Debug, Default)]
pub struct BrokerTelemetry {
    pub rpc_total: u64,
    pub rpc_rate_1m: f64,
    pub producers: u64,
    pub consumers: u64,
    pub subscriptions: u64,
    pub messages_in_total: u64,
    pub messages_out_total: u64,
    pub messages_in_rate: f64,
    pub messages_out_rate: f64,
    pub bytes_in_total: u64,
    pub bytes_out_total: u64,
    pub bytes_in_rate: f64,
    pub bytes_out_rate: f64,
    /// Map of normalized topic name -> (producers, consumers, subscriptions)
    pub per_topic_active: HashMap<String, (u64, u64, u64)>,
    /// Telemetry source actually used: "prometheus" | "grpc" | "none"
    pub source: &'static str,
}

#[derive(Clone, Debug, Default)]
pub struct TopicFallbackMetrics {
    pub messages_in_total: u64,
    pub messages_out_total: u64,
    pub bytes_in_total: u64,
    pub bytes_out_total: u64,
    pub producers: u64,
    pub consumers: u64,
    pub subscriptions: u64,
    pub publish_rate_1m: f64,
    pub dispatch_rate_1m: f64,
    pub send_ok_total: u64,
    pub send_error_total: u64,
    pub send_error_by_code: Vec<(String, u64)>,
    pub latency_p50_ms: f64,
    pub msg_size_bytes_avg: f64,
    pub wal_append_total: u64,
    pub wal_append_bytes_total: u64,
    pub wal_flush_total: u64,
    pub cloud_upload_bytes_total: u64,
    pub cloud_upload_objects_total: u64,
    pub has_reliable: bool,
}

/// Fetch broker-level metrics and per-topic active counts from Prometheus when reachable,
/// falling back seamlessly to gRPC `GetMetricsSnapshot` on the target broker.
pub async fn fetch_broker_telemetry(
    state: &AppState,
    broker_id: &str,
    admin_addr: &str,
    broker_addr: &str,
    topic_names: &HashSet<String>,
) -> BrokerTelemetry {
    if let Some(prom) =
        try_prometheus_broker_telemetry(&state.metrics, broker_id, topic_names).await
    {
        return prom;
    }

    if let Some(grpc) = try_grpc_broker_telemetry(state, admin_addr, broker_addr, topic_names).await
    {
        return grpc;
    }

    BrokerTelemetry {
        source: "none",
        ..Default::default()
    }
}

async fn try_prometheus_broker_telemetry(
    client: &MetricsClient,
    broker_id: &str,
    topic_names: &HashSet<String>,
) -> Option<BrokerTelemetry> {
    let q_rpc = format!("sum(danube_broker_rpc_total{{broker=\"{}\"}})", broker_id);
    let q_rpc_rate = format!(
        "sum(rate(danube_broker_rpc_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_msg_in = format!(
        "sum(danube_topic_messages_in_total{{broker=\"{}\"}})",
        broker_id
    );
    let q_msg_in_rate = format!(
        "sum(rate(danube_topic_messages_in_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_msg_out = format!(
        "sum(danube_consumer_messages_out_total{{broker=\"{}\"}})",
        broker_id
    );
    let q_msg_out_rate = format!(
        "sum(rate(danube_consumer_messages_out_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_bytes_in = format!(
        "sum(danube_topic_bytes_in_total{{broker=\"{}\"}})",
        broker_id
    );
    let q_bytes_in_rate = format!(
        "sum(rate(danube_topic_bytes_in_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_bytes_out = format!(
        "sum(danube_consumer_bytes_out_total{{broker=\"{}\"}})",
        broker_id
    );
    let q_bytes_out_rate = format!(
        "sum(rate(danube_consumer_bytes_out_total{{broker=\"{}\"}}[1m]))",
        broker_id
    );
    let q_prod = format!("danube_topic_active_producers{{broker=\"{}\"}}", broker_id);
    let q_cons = format!("danube_topic_active_consumers{{broker=\"{}\"}}", broker_id);
    let q_subs = format!(
        "danube_topic_active_subscriptions{{broker=\"{}\"}}",
        broker_id
    );

    let (
        r_rpc,
        r_rpc_rate,
        r_msg_in,
        r_msg_in_rate,
        r_msg_out,
        r_msg_out_rate,
        r_bytes_in,
        r_bytes_in_rate,
        r_bytes_out,
        r_bytes_out_rate,
        r_prod,
        r_cons,
        r_subs,
    ) = tokio::join!(
        client.query_instant(&q_rpc),
        client.query_instant(&q_rpc_rate),
        client.query_instant(&q_msg_in),
        client.query_instant(&q_msg_in_rate),
        client.query_instant(&q_msg_out),
        client.query_instant(&q_msg_out_rate),
        client.query_instant(&q_bytes_in),
        client.query_instant(&q_bytes_in_rate),
        client.query_instant(&q_bytes_out),
        client.query_instant(&q_bytes_out_rate),
        client.query_instant(&q_prod),
        client.query_instant(&q_cons),
        client.query_instant(&q_subs),
    );

    // If the core queries failed (e.g. Prometheus unreachable), trigger gRPC fallback
    if r_rpc.is_err() && r_msg_in.is_err() && r_prod.is_err() {
        return None;
    }

    let rpc_total = parse_sum_u64(&r_rpc);
    let rpc_rate_1m = parse_sum_f64(&r_rpc_rate);
    let messages_in_total = parse_sum_u64(&r_msg_in);
    let messages_in_rate = parse_sum_f64(&r_msg_in_rate);
    let messages_out_total = parse_sum_u64(&r_msg_out);
    let messages_out_rate = parse_sum_f64(&r_msg_out_rate);
    let bytes_in_total = parse_sum_u64(&r_bytes_in);
    let bytes_in_rate = parse_sum_f64(&r_bytes_in_rate);
    let bytes_out_total = parse_sum_u64(&r_bytes_out);
    let bytes_out_rate = parse_sum_f64(&r_bytes_out_rate);

    let normalized_filter: HashSet<String> =
        topic_names.iter().map(|t| normalize_topic_key(t)).collect();
    let apply_filter = !normalized_filter.is_empty();

    let mut per_topic_active: HashMap<String, (u64, u64, u64)> = HashMap::new();
    let mut producers = 0u64;
    let mut consumers = 0u64;
    let mut subscriptions = 0u64;

    if let Ok(resp) = r_prod {
        for item in resp.data.result {
            if let Some(topic) = item.metric.get("topic") {
                let key = normalize_topic_key(topic);
                let val = item.value.1.parse::<f64>().unwrap_or(0.0).max(0.0) as u64;
                per_topic_active.entry(key.clone()).or_insert((0, 0, 0)).0 += val;
                if !apply_filter || normalized_filter.contains(&key) {
                    producers += val;
                }
            }
        }
    }

    if let Ok(resp) = r_cons {
        for item in resp.data.result {
            if let Some(topic) = item.metric.get("topic") {
                let key = normalize_topic_key(topic);
                let val = item.value.1.parse::<f64>().unwrap_or(0.0).max(0.0) as u64;
                per_topic_active.entry(key.clone()).or_insert((0, 0, 0)).1 += val;
                if !apply_filter || normalized_filter.contains(&key) {
                    consumers += val;
                }
            }
        }
    }

    if let Ok(resp) = r_subs {
        for item in resp.data.result {
            if let Some(topic) = item.metric.get("topic") {
                let key = normalize_topic_key(topic);
                let val = item.value.1.parse::<f64>().unwrap_or(0.0).max(0.0) as u64;
                per_topic_active.entry(key.clone()).or_insert((0, 0, 0)).2 += val;
                if !apply_filter || normalized_filter.contains(&key) {
                    subscriptions += val;
                }
            }
        }
    }

    Some(BrokerTelemetry {
        rpc_total,
        rpc_rate_1m,
        producers,
        consumers,
        subscriptions,
        messages_in_total,
        messages_out_total,
        messages_in_rate,
        messages_out_rate,
        bytes_in_total,
        bytes_out_total,
        bytes_in_rate,
        bytes_out_rate,
        per_topic_active,
        source: "prometheus",
    })
}

async fn try_grpc_broker_telemetry(
    state: &AppState,
    admin_addr: &str,
    broker_addr: &str,
    topic_names: &HashSet<String>,
) -> Option<BrokerTelemetry> {
    let client = connect_broker_client(state, admin_addr, broker_addr).await;
    let resp = client
        .get_metrics_snapshot(GetMetricsSnapshotRequest {
            metric_names: vec![
                "danube_broker_rpc_total".to_string(),
                "danube_topic_messages_in_total".to_string(),
                "danube_consumer_messages_out_total".to_string(),
                "danube_topic_bytes_in_total".to_string(),
                "danube_consumer_bytes_out_total".to_string(),
                "danube_topic_active_producers".to_string(),
                "danube_topic_active_consumers".to_string(),
                "danube_topic_active_subscriptions".to_string(),
            ],
            window_seconds: 300,
        })
        .await
        .ok()?;

    let normalized_filter: HashSet<String> =
        topic_names.iter().map(|t| normalize_topic_key(t)).collect();
    let apply_filter = !normalized_filter.is_empty();

    let mut out = BrokerTelemetry {
        source: "grpc",
        ..Default::default()
    };

    for s in &resp.series {
        let val = s.current_value.max(0.0);
        let rate = compute_counter_rate_per_sec(&s.history, 60_000);
        match s.name.as_str() {
            "danube_broker_rpc_total" => {
                out.rpc_total += val as u64;
                out.rpc_rate_1m += rate;
            }
            "danube_topic_messages_in_total" => {
                out.messages_in_total += val as u64;
                out.messages_in_rate += rate;
            }
            "danube_consumer_messages_out_total" => {
                out.messages_out_total += val as u64;
                out.messages_out_rate += rate;
            }
            "danube_topic_bytes_in_total" => {
                out.bytes_in_total += val as u64;
                out.bytes_in_rate += rate;
            }
            "danube_consumer_bytes_out_total" => {
                out.bytes_out_total += val as u64;
                out.bytes_out_rate += rate;
            }
            "danube_topic_active_producers" => {
                if let Some(topic) = s.labels.get("topic") {
                    let key = normalize_topic_key(topic);
                    let cnt = val as u64;
                    out.per_topic_active
                        .entry(key.clone())
                        .or_insert((0, 0, 0))
                        .0 += cnt;
                    if !apply_filter || normalized_filter.contains(&key) {
                        out.producers += cnt;
                    }
                }
            }
            "danube_topic_active_consumers" => {
                if let Some(topic) = s.labels.get("topic") {
                    let key = normalize_topic_key(topic);
                    let cnt = val as u64;
                    out.per_topic_active
                        .entry(key.clone())
                        .or_insert((0, 0, 0))
                        .1 += cnt;
                    if !apply_filter || normalized_filter.contains(&key) {
                        out.consumers += cnt;
                    }
                }
            }
            "danube_topic_active_subscriptions" => {
                if let Some(topic) = s.labels.get("topic") {
                    let key = normalize_topic_key(topic);
                    let cnt = val as u64;
                    out.per_topic_active
                        .entry(key.clone())
                        .or_insert((0, 0, 0))
                        .2 += cnt;
                    if !apply_filter || normalized_filter.contains(&key) {
                        out.subscriptions += cnt;
                    }
                }
            }
            _ => {}
        }
    }

    Some(out)
}

/// Fetch per-topic snapshot metrics directly from the owning broker when Prometheus is unreachable.
pub async fn fetch_topic_telemetry_fallback(
    state: &AppState,
    broker_id: &str,
    topic: &str,
) -> Option<TopicFallbackMetrics> {
    let client = connect_by_broker_id(state, broker_id).await;
    let resp = client
        .get_metrics_snapshot(GetMetricsSnapshotRequest {
            metric_names: Vec::new(),
            window_seconds: 300,
        })
        .await
        .ok()?;

    let target = normalize_topic_key(topic);
    let mut out = TopicFallbackMetrics::default();
    let mut err_by_code: HashMap<String, u64> = HashMap::new();

    for s in &resp.series {
        let Some(lbl_topic) = s.labels.get("topic") else {
            continue;
        };
        if normalize_topic_key(lbl_topic) != target {
            continue;
        }
        let val = s.current_value.max(0.0);
        let rate = compute_counter_rate_per_sec(&s.history, 60_000);
        match s.name.as_str() {
            "danube_topic_messages_in_total" => {
                out.messages_in_total += val as u64;
                out.publish_rate_1m += rate;
            }
            "danube_consumer_messages_out_total" => {
                out.messages_out_total += val as u64;
                out.dispatch_rate_1m += rate;
            }
            "danube_topic_bytes_in_total" => out.bytes_in_total += val as u64,
            "danube_consumer_bytes_out_total" => out.bytes_out_total += val as u64,
            "danube_topic_active_producers" => out.producers += val as u64,
            "danube_topic_active_consumers" => out.consumers += val as u64,
            "danube_topic_active_subscriptions" => out.subscriptions += val as u64,
            "danube_producer_send_total" => {
                if s.labels.get("result").map(String::as_str) == Some("error") {
                    let cnt = val as u64;
                    out.send_error_total += cnt;
                    if let Some(code) = s.labels.get("error_code") {
                        *err_by_code.entry(code.clone()).or_insert(0) += cnt;
                    }
                } else if s.labels.get("result").map(String::as_str) == Some("ok") {
                    out.send_ok_total += val as u64;
                }
            }
            "danube_producer_send_latency_ms" => out.latency_p50_ms = val,
            "danube_topic_message_size_bytes" => out.msg_size_bytes_avg = val,
            "danube_wal_append_total" => {
                out.wal_append_total += val as u64;
                out.has_reliable = true;
            }
            "danube_wal_append_bytes_total" => {
                out.wal_append_bytes_total += val as u64;
                out.has_reliable = true;
            }
            "danube_wal_flush_total" => {
                out.wal_flush_total += val as u64;
                out.has_reliable = true;
            }
            "danube_cloud_upload_bytes_total" => out.cloud_upload_bytes_total += val as u64,
            "danube_cloud_upload_objects_total" => {
                if s.labels.get("result").map(String::as_str) == Some("ok") {
                    out.cloud_upload_objects_total += val as u64;
                }
            }
            _ => {}
        }
    }

    let mut code_vec: Vec<(String, u64)> = err_by_code.into_iter().collect();
    code_vec.sort_by(|a, b| a.0.cmp(&b.0));
    out.send_error_by_code = code_vec;

    Some(out)
}

/// Resolve an AdminGrpcClient for `broker_id` (falling back to the primary client).
pub async fn connect_by_broker_id(
    state: &AppState,
    broker_id: &str,
) -> crate::core::AdminGrpcClient {
    if !broker_id.trim().is_empty() {
        if let Ok(list) = state.client.list_brokers().await {
            if let Some(br) = list.brokers.into_iter().find(|b| b.broker_id == broker_id) {
                return connect_broker_client(state, &br.admin_addr, &br.broker_addr).await;
            }
        }
    }
    state.client.clone()
}

/// Compute average rate per second over the most recent `window_ms` of counter history.
fn parse_sum_u64(resp: &anyhow::Result<PromResponse>) -> u64 {
    match resp {
        Ok(r) => r
            .data
            .result
            .iter()
            .filter_map(|e| e.value.1.parse::<f64>().ok())
            .map(|v| v.max(0.0) as u64)
            .sum(),
        Err(_) => 0,
    }
}

fn parse_sum_f64(resp: &anyhow::Result<PromResponse>) -> f64 {
    match resp {
        Ok(r) => r
            .data
            .result
            .iter()
            .filter_map(|e| e.value.1.parse::<f64>().ok())
            .sum(),
        Err(_) => 0.0,
    }
}

pub fn compute_counter_rate_per_sec(history: &[MetricSample], window_ms: u64) -> f64 {
    if history.len() < 2 {
        return 0.0;
    }
    let Some(last) = history.last() else {
        return 0.0;
    };
    let cutoff = last.timestamp_ms.saturating_sub(window_ms);
    let baseline = history
        .iter()
        .find(|s| s.timestamp_ms >= cutoff)
        .unwrap_or(&history[0]);

    if last.timestamp_ms <= baseline.timestamp_ms {
        return 0.0;
    }
    let dt_sec = (last.timestamp_ms - baseline.timestamp_ms) as f64 / 1000.0;
    if dt_sec <= 0.0 {
        return 0.0;
    }
    let dv = (last.value - baseline.value).max(0.0);
    dv / dt_sec
}

/// Convert counter history samples across matching `MetricSeries` into rate-per-second time-series points `(timestamp_ms, rate)`.
pub fn compute_rate_series_from_history(
    series_list: &[&MetricSeries],
    from_ms: i64,
    to_ms: i64,
) -> Vec<(i64, f64)> {
    let mut aggregated_rates: BTreeMap<i64, f64> = BTreeMap::new();

    for series in series_list {
        let mut pts: Vec<&MetricSample> = series
            .history
            .iter()
            .filter(|p| {
                let ts = p.timestamp_ms as i64;
                ts >= from_ms && ts <= to_ms
            })
            .collect();
        pts.sort_by_key(|p| p.timestamp_ms);

        for pair in pts.windows(2) {
            let prev = pair[0];
            let curr = pair[1];
            let dt_sec = (curr.timestamp_ms.saturating_sub(prev.timestamp_ms)) as f64 / 1000.0;
            if dt_sec <= 0.0 {
                continue;
            }
            let dv = (curr.value - prev.value).max(0.0);
            *aggregated_rates
                .entry(curr.timestamp_ms as i64)
                .or_insert(0.0) += dv / dt_sec;
        }
    }

    aggregated_rates.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn counter_rate_computes_window_delta() {
        let history = vec![
            MetricSample {
                timestamp_ms: 10_000,
                value: 100.0,
            },
            MetricSample {
                timestamp_ms: 20_000,
                value: 200.0,
            },
            MetricSample {
                timestamp_ms: 30_000,
                value: 300.0,
            },
        ];
        let rate = compute_counter_rate_per_sec(&history, 60_000);
        assert!((rate - 10.0).abs() < 1e-6);
    }

    #[test]
    fn rate_series_aggregates_multiple_series() {
        let s1 = MetricSeries {
            name: "danube_topic_messages_in_total".to_string(),
            kind: "counter".to_string(),
            labels: HashMap::new(),
            current_value: 200.0,
            history: vec![
                MetricSample {
                    timestamp_ms: 10_000,
                    value: 100.0,
                },
                MetricSample {
                    timestamp_ms: 20_000,
                    value: 200.0,
                },
            ],
        };
        let s2 = MetricSeries {
            name: "danube_topic_messages_in_total".to_string(),
            kind: "counter".to_string(),
            labels: HashMap::new(),
            current_value: 50.0,
            history: vec![
                MetricSample {
                    timestamp_ms: 10_000,
                    value: 0.0,
                },
                MetricSample {
                    timestamp_ms: 20_000,
                    value: 50.0,
                },
            ],
        };
        let pts = compute_rate_series_from_history(&[&s1, &s2], 0, 30_000);
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].0, 20_000);
        assert!((pts[0].1 - 15.0).abs() < 1e-6);
    }
}
