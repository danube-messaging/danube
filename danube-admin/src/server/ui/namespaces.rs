use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use axum::{extract::State, response::IntoResponse, Json};
use serde::Serialize;
use tokio::task::JoinSet;

use crate::server::app::{AppState, CacheEntry};

#[derive(Clone, Serialize)]
pub struct NamespaceDto {
    pub name: String,
    pub topics: Vec<String>,
    pub policies: String,
}

#[derive(Clone, Serialize)]
pub struct NamespacesResponse {
    pub timestamp: String,
    pub namespaces: Vec<NamespaceDto>,
    pub errors: Vec<String>,
}

pub async fn list_namespaces_with_policies(
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    {
        let cache = state.namespaces_cache.lock().await;
        if let Some(entry) = cache.as_ref() {
            if entry.expires_at > Instant::now() {
                return Json(entry.value.clone()).into_response();
            }
        }
        drop(cache);
    }

    let ns_resp = match state.client.list_namespaces().await {
        Ok(v) => v,
        Err(e) => {
            let (code, body) = crate::server::http::map_error(e);
            return (code, body).into_response();
        }
    };

    let unique_names: BTreeSet<String> = ns_resp.namespaces.into_iter().collect();

    let mut join_set = JoinSet::new();
    for ns in unique_names {
        let st = Arc::clone(&state);
        join_set.spawn(async move {
            let mut local_errors = Vec::new();
            let req_topics = danube_core::admin_proto::NamespaceRequest { name: ns.clone() };
            let req_policies = danube_core::admin_proto::NamespaceRequest { name: ns.clone() };

            let (topics_res, policies_res) = tokio::join!(
                st.client.list_namespace_topics(req_topics),
                st.client.get_namespace_policies(req_policies)
            );

            let topics: Vec<String> = match topics_res {
                Ok(v) => v.topics.into_iter().map(|t| t.name).collect(),
                Err(e) => {
                    local_errors.push(format!("list_topics failed for {}: {}", ns, e));
                    Vec::new()
                }
            };

            let policies = match policies_res {
                Ok(v) => v.policies,
                Err(e) => {
                    local_errors.push(format!("get_namespace_policies failed for {}: {}", ns, e));
                    String::new()
                }
            };

            (
                NamespaceDto {
                    name: ns,
                    topics,
                    policies,
                },
                local_errors,
            )
        });
    }

    let mut errors: Vec<String> = Vec::new();
    let mut out: Vec<NamespaceDto> = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok((dto, mut errs)) => {
                errors.append(&mut errs);
                out.push(dto);
            }
            Err(e) => errors.push(format!("namespace worker failed: {}", e)),
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));

    let dto = NamespacesResponse {
        timestamp: chrono::Utc::now().to_rfc3339(),
        namespaces: out,
        errors,
    };

    let mut cache = state.namespaces_cache.lock().await;
    *cache = Some(CacheEntry {
        expires_at: Instant::now() + state.ttl,
        value: dto.clone(),
    });

    Json(dto).into_response()
}
