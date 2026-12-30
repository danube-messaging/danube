use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use axum::{extract::State, response::IntoResponse, Json};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::server::app::{AppState, CacheEntry};
use crate::server::ui::shared::{fetch_brokers, invalidate_all_caches};
use crate::server::ui::telemetry::fetch_broker_telemetry;

#[derive(Clone, Serialize)]
pub struct ClusterPage {
    pub timestamp: String,
    pub telemetry_source: String,
    pub brokers: Vec<ClusterBroker>,
    pub totals: ClusterTotals,
    pub errors: Vec<String>,
}

#[derive(Clone, Serialize)]
pub struct ClusterBrokerStats {
    pub topics_owned: u64,
    pub rpc_total: u64,
    pub rpc_rate_1m: f64,
    pub active_connections: u64,
    pub producers: u64,
    pub consumers: u64,
    pub messages_in_rate: f64,
    pub messages_out_rate: f64,
    pub bytes_in_rate: f64,
    pub bytes_out_rate: f64,
    pub bytes_in_total: u64,
    pub bytes_out_total: u64,
}

#[derive(Clone, Serialize)]
pub struct ClusterBroker {
    pub broker_id: String,
    pub broker_addr: String,
    pub broker_role: String,
    pub broker_status: String,
    pub admin_addr: String,
    pub metrics_addr: String,
    pub stats: ClusterBrokerStats,
}

#[derive(Clone, Serialize)]
pub struct ClusterTotals {
    pub broker_count: u64,
    pub topics_total: u64,
    pub rpc_total: u64,
    pub active_connections: u64,
    pub producers_total: u64,
    pub consumers_total: u64,
    pub messages_in_rate: f64,
    pub messages_out_rate: f64,
    pub bytes_in_rate: f64,
    pub bytes_out_rate: f64,
}

pub async fn cluster_page(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    {
        let cache = state.cluster_page_cache.lock().await;
        if let Some(entry) = cache.as_ref() {
            if entry.expires_at > Instant::now() {
                return Json(entry.value.clone()).into_response();
            }
        }
        drop(cache);
    }

    let brokers = match fetch_brokers(&state).await {
        Ok(b) => b,
        Err(e) => {
            let (code, body) = crate::server::http::map_error(e);
            return (code, body).into_response();
        }
    };

    let mut join_set = JoinSet::new();
    for br in brokers.brokers.into_iter() {
        let st = Arc::clone(&state);
        join_set.spawn(async move {
            let mut local_errors = Vec::new();
            let req = danube_core::admin_proto::BrokerRequest {
                broker_id: br.broker_id.clone(),
            };
            let (topics_owned, topic_names_set) = match st.client.list_broker_topics(req).await {
                Ok(list) => {
                    let names: HashSet<String> = list.topics.into_iter().map(|t| t.name).collect();
                    (names.len() as u64, names)
                }
                Err(e) => {
                    local_errors.push(format!(
                        "list_broker_topics failed for {}: {}",
                        br.broker_id, e
                    ));
                    (0u64, HashSet::new())
                }
            };

            let telemetry = fetch_broker_telemetry(
                &st,
                &br.broker_id,
                &br.admin_addr,
                &br.broker_addr,
                &topic_names_set,
            )
            .await;

            let stats = ClusterBrokerStats {
                topics_owned,
                rpc_total: telemetry.rpc_total,
                rpc_rate_1m: telemetry.rpc_rate_1m,
                active_connections: telemetry.producers + telemetry.consumers,
                producers: telemetry.producers,
                consumers: telemetry.consumers,
                messages_in_rate: telemetry.messages_in_rate,
                messages_out_rate: telemetry.messages_out_rate,
                bytes_in_rate: telemetry.bytes_in_rate,
                bytes_out_rate: telemetry.bytes_out_rate,
                bytes_in_total: telemetry.bytes_in_total,
                bytes_out_total: telemetry.bytes_out_total,
            };

            let dto = ClusterBroker {
                broker_id: br.broker_id,
                broker_addr: br.broker_addr,
                broker_role: br.broker_role,
                broker_status: br.broker_status,
                admin_addr: br.admin_addr,
                metrics_addr: br.metrics_addr,
                stats,
            };
            (dto, telemetry.source, local_errors)
        });
    }

    let mut errors: Vec<String> = Vec::new();
    let mut brokers_out: Vec<ClusterBroker> = Vec::new();
    let mut telemetry_source = "none";

    while let Some(res) = join_set.join_next().await {
        match res {
            Ok((broker_dto, src, mut errs)) => {
                if telemetry_source == "none" && src != "none" {
                    telemetry_source = src;
                } else if src == "prometheus" {
                    telemetry_source = "prometheus";
                }
                errors.append(&mut errs);
                brokers_out.push(broker_dto);
            }
            Err(e) => {
                errors.push(format!("broker task failed: {}", e));
            }
        }
    }

    brokers_out.sort_by(|a, b| a.broker_id.cmp(&b.broker_id));

    let mut totals = ClusterTotals {
        broker_count: brokers_out.len() as u64,
        topics_total: 0,
        rpc_total: 0,
        active_connections: 0,
        producers_total: 0,
        consumers_total: 0,
        messages_in_rate: 0.0,
        messages_out_rate: 0.0,
        bytes_in_rate: 0.0,
        bytes_out_rate: 0.0,
    };

    for b in &brokers_out {
        totals.topics_total += b.stats.topics_owned;
        totals.rpc_total += b.stats.rpc_total;
        totals.active_connections += b.stats.active_connections;
        totals.producers_total += b.stats.producers;
        totals.consumers_total += b.stats.consumers;
        totals.messages_in_rate += b.stats.messages_in_rate;
        totals.messages_out_rate += b.stats.messages_out_rate;
        totals.bytes_in_rate += b.stats.bytes_in_rate;
        totals.bytes_out_rate += b.stats.bytes_out_rate;
    }

    let dto = ClusterPage {
        timestamp: chrono::Utc::now().to_rfc3339(),
        telemetry_source: telemetry_source.to_string(),
        brokers: brokers_out,
        totals,
        errors,
    };

    let mut cache = state.cluster_page_cache.lock().await;
    *cache = Some(CacheEntry {
        expires_at: Instant::now() + state.ttl,
        value: dto.clone(),
    });

    Json(dto).into_response()
}

#[derive(Serialize)]
pub struct ClusterBalanceInfo {
    pub coefficient_of_variation: f64,
    pub mean_load: f64,
    pub max_load: f64,
    pub min_load: f64,
    pub std_deviation: f64,
    pub broker_count: u32,
    pub balanced: bool,
    /// What to do. The first line is a summary.
    pub advice: Vec<String>,
    pub mode: String,
    pub pace: String,
    pub brokers: Vec<BrokerLoadInfo>,
}

#[derive(Serialize)]
pub struct BrokerLoadInfo {
    pub broker_id: String,
    pub load: f64,
    pub topic_count: u32,
    pub is_overloaded: bool,
    pub is_underloaded: bool,
    /// The broker reported its load lately.
    pub reporting: bool,
    pub cpu_percent: Option<f64>,
    pub memory_percent: Option<f64>,
    pub top_topics: Vec<TopicLoadInfo>,
}

#[derive(Serialize)]
pub struct TopicLoadInfo {
    pub topic_name: String,
    pub load: f64,
}

pub async fn cluster_balance(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let leader_client = get_leader_client(&state).await;
    let req = danube_core::admin_proto::ClusterBalanceRequest {};
    match leader_client.get_cluster_balance(req).await {
        Ok(res) => {
            let brokers = res
                .brokers
                .into_iter()
                .map(|b| BrokerLoadInfo {
                    broker_id: b.broker_id.to_string(),
                    load: b.load,
                    topic_count: b.topic_count,
                    is_overloaded: b.is_overloaded,
                    is_underloaded: b.is_underloaded,
                    reporting: b.reporting,
                    cpu_percent: b.cpu_percent,
                    memory_percent: b.memory_percent,
                    top_topics: b
                        .top_topics
                        .into_iter()
                        .map(|t| TopicLoadInfo {
                            topic_name: t.topic_name,
                            load: t.load,
                        })
                        .collect(),
                })
                .collect();
            let info = ClusterBalanceInfo {
                coefficient_of_variation: res.coefficient_of_variation,
                mean_load: res.mean_load,
                max_load: res.max_load,
                min_load: res.min_load,
                std_deviation: res.std_deviation,
                broker_count: res.broker_count,
                balanced: res.balanced,
                advice: res.advice,
                mode: res.mode,
                pace: res.pace,
                brokers,
            };
            Json(info).into_response()
        }
        Err(e) => bad_gateway(e),
    }
}

#[derive(Deserialize)]
pub struct RebalanceRequestDto {
    pub dry_run: Option<bool>,
    pub max_moves: Option<u32>,
}

#[derive(Serialize)]
pub struct RebalanceResponseDto {
    pub started: bool,
    pub proposed_moves: Vec<ProposedMoveDto>,
    pub message: String,
    pub warnings: Vec<String>,
    pub variation_before: f64,
    pub variation_after: f64,
}

#[derive(Serialize)]
pub struct ProposedMoveDto {
    pub topic_name: String,
    pub from_broker: String,
    pub to_broker: String,
    pub estimated_load: f64,
}

pub async fn cluster_rebalance(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RebalanceRequestDto>,
) -> impl IntoResponse {
    let leader_client = get_leader_client(&state).await;
    let dry_run = req.dry_run.unwrap_or(false);
    let request = danube_core::admin_proto::RebalanceRequest {
        dry_run,
        max_moves: req.max_moves,
        ..Default::default()
    };
    match leader_client.trigger_rebalance(request).await {
        Ok(res) => {
            if res.started {
                invalidate_all_caches(&state).await;
            }
            let proposed_moves = res
                .proposed_moves
                .into_iter()
                .map(|m| ProposedMoveDto {
                    topic_name: m.topic_name,
                    from_broker: m.from_broker.to_string(),
                    to_broker: m.to_broker.to_string(),
                    estimated_load: m.estimated_load,
                })
                .collect();
            Json(RebalanceResponseDto {
                started: res.started,
                proposed_moves,
                message: res.message,
                warnings: res.warnings,
                variation_before: res.variation_before,
                variation_after: res.variation_after,
            })
            .into_response()
        }
        Err(e) => bad_gateway(e),
    }
}

#[derive(Serialize)]
pub struct RebalanceStatusDto {
    pub running: bool,
    /// "manual" or "auto". Empty when there was no rebalance.
    pub trigger: String,
    pub planned: u32,
    pub in_progress: u32,
    pub moved: u32,
    pub skipped: u32,
    pub message: String,
}

pub async fn cluster_rebalance_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match get_leader_client(&state).await.rebalance_status().await {
        Ok(status) => Json(RebalanceStatusDto {
            running: status.running,
            trigger: status.trigger,
            planned: status.planned,
            in_progress: status.in_progress,
            moved: status.moved,
            skipped: status.skipped,
            message: status.message,
        })
        .into_response(),
        Err(e) => bad_gateway(e),
    }
}

pub async fn cluster_rebalance_cancel(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match get_leader_client(&state).await.cancel_rebalance().await {
        Ok(res) => Json(serde_json::json!({ "cancelled": res.cancelled })).into_response(),
        Err(e) => bad_gateway(e),
    }
}

fn bad_gateway(error: anyhow::Error) -> axum::response::Response {
    (
        axum::http::StatusCode::BAD_GATEWAY,
        Json(serde_json::json!({ "error": error.to_string() })),
    )
        .into_response()
}

async fn get_leader_client(state: &AppState) -> crate::core::AdminGrpcClient {
    let cached_leader = {
        let cache = state.cluster_page_cache.lock().await;
        cache.as_ref().and_then(|entry| {
            entry
                .value
                .brokers
                .iter()
                .find(|b| b.broker_role == "Cluster_Leader")
                .map(|b| b.admin_addr.clone())
        })
    };

    if let Some(endpoint) = cached_leader {
        return crate::server::ui::shared::connect_broker_client(state, &endpoint, "").await;
    }

    if let Ok(list) = state.client.list_brokers().await {
        if let Some(leader_broker) = list
            .brokers
            .iter()
            .find(|b| b.broker_role == "Cluster_Leader")
        {
            return crate::server::ui::shared::connect_broker_client(
                state,
                &leader_broker.admin_addr,
                &leader_broker.broker_addr,
            )
            .await;
        }
    }
    state.client.clone()
}
