use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use axum::{extract::State, response::IntoResponse, Json};
use danube_core::admin_proto::TopicInfo;
use serde::Serialize;
use tokio::task::JoinSet;

use crate::server::app::{AppState, CacheEntry};
use crate::server::ui::broker::{BrokerIdentity, BrokerTopicMini};
use crate::server::ui::shared::{fetch_brokers, normalize_topic_key};
use crate::server::ui::telemetry::fetch_broker_telemetry;

#[derive(Clone, Serialize)]
pub struct BrokerWithTopics {
    pub broker: BrokerIdentity,
    pub topics: Vec<BrokerTopicMini>,
}

#[derive(Clone, Serialize)]
pub struct TopicsResponse {
    pub timestamp: String,
    pub brokers: Vec<BrokerWithTopics>,
    pub errors: Vec<String>,
}

pub async fn cluster_topics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    {
        let cache = state.topics_cache.lock().await;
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
    for b in brokers.brokers.into_iter() {
        let st = Arc::clone(&state);
        join_set.spawn(async move {
            let ident = BrokerIdentity {
                broker_id: b.broker_id.clone(),
                broker_addr: b.broker_addr.clone(),
                broker_role: b.broker_role,
                broker_status: b.broker_status,
                admin_addr: b.admin_addr.clone(),
                metrics_addr: b.metrics_addr,
            };

            let req = danube_core::admin_proto::BrokerRequest {
                broker_id: b.broker_id.clone(),
            };
            let mut local_errors = Vec::new();
            let mut infos: Vec<TopicInfo> = match st.client.list_broker_topics(req).await {
                Ok(list) => list.topics,
                Err(e) => {
                    local_errors.push(format!(
                        "topics fetch failed for broker {}: {}",
                        b.broker_id, e
                    ));
                    Vec::new()
                }
            };
            infos.sort_by(|a, b| a.name.cmp(&b.name));

            let topic_names: HashSet<String> = infos.iter().map(|t| t.name.clone()).collect();
            let telemetry = fetch_broker_telemetry(
                &st,
                &b.broker_id,
                &b.admin_addr,
                &b.broker_addr,
                &topic_names,
            )
            .await;

            let topics = infos
                .into_iter()
                .map(|info| {
                    let key = normalize_topic_key(&info.name);
                    let (p, c, s) = telemetry
                        .per_topic_active
                        .get(&key)
                        .copied()
                        .unwrap_or((0, 0, 0));
                    BrokerTopicMini {
                        name: info.name,
                        delivery: info.delivery,
                        producers_connected: p,
                        consumers_connected: c,
                        subscriptions: s,
                    }
                })
                .collect();

            (
                BrokerWithTopics {
                    broker: ident,
                    topics,
                },
                local_errors,
            )
        });
    }

    let mut errors: Vec<String> = Vec::new();
    let mut brokers_with_topics: Vec<BrokerWithTopics> = Vec::new();

    while let Some(res) = join_set.join_next().await {
        match res {
            Ok((entry, mut errs)) => {
                errors.append(&mut errs);
                brokers_with_topics.push(entry);
            }
            Err(e) => {
                errors.push(format!("topics worker failed: {}", e));
            }
        }
    }

    brokers_with_topics.sort_by(|a, b| a.broker.broker_id.cmp(&b.broker.broker_id));

    let dto = TopicsResponse {
        timestamp: chrono::Utc::now().to_rfc3339(),
        brokers: brokers_with_topics,
        errors,
    };

    let mut cache = state.topics_cache.lock().await;
    *cache = Some(CacheEntry {
        expires_at: Instant::now() + state.ttl,
        value: dto.clone(),
    });

    Json(dto).into_response()
}
