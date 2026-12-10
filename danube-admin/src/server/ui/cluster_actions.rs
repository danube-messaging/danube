use std::sync::Arc;

use axum::{extract::State, response::IntoResponse, Json};
use serde::{Deserialize, Serialize};

use crate::server::app::AppState;
use crate::server::ui::shared::invalidate_all_caches;
use tracing::info;

#[derive(Debug, Deserialize)]
pub struct ClusterActionRequest {
    pub action: String,    // unload | activate
    pub broker_id: String, // required for both
    // unload-only params (optional)
    pub max_parallel: Option<u32>,
    pub namespaces_include: Option<Vec<String>>,
    pub namespaces_exclude: Option<Vec<String>>,
    pub dry_run: Option<bool>,
    pub timeout_seconds: Option<u32>,
    // activate-only params (optional)
    pub reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ClusterActionResponse {
    pub success: bool,
    pub message: String,
}

pub async fn cluster_actions(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ClusterActionRequest>,
) -> impl IntoResponse {
    let action = req.action.to_ascii_lowercase();
    if req.broker_id.trim().is_empty() {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(ClusterActionResponse {
                success: false,
                message: "missing broker_id".to_string(),
            }),
        )
            .into_response();
    }

    let res = match action.as_str() {
        "unload" => {
            let max_parallel = req.max_parallel.unwrap_or(1);
            let namespaces_include = req.namespaces_include.unwrap_or_default();
            let namespaces_exclude = req.namespaces_exclude.unwrap_or_default();
            let dry_run = req.dry_run.unwrap_or(false);
            let timeout_seconds = req.timeout_seconds.unwrap_or(60);
            info!(
                target = "gateway",
                "cluster_actions unload request: broker_id={}, max_parallel={}, namespaces_include={:?}, namespaces_exclude={:?}, dry_run={}, timeout_seconds={}",
                req.broker_id,
                max_parallel,
                namespaces_include,
                namespaces_exclude,
                dry_run,
                timeout_seconds
            );
            let request = danube_core::admin_proto::UnloadBrokerRequest {
                broker_id: req.broker_id.clone(),
                max_parallel,
                namespaces_include,
                namespaces_exclude,
                dry_run,
                timeout_seconds,
                ..Default::default()
            };
            state.client.unload_broker(request).await.map(|r| {
                (
                    r.started,
                    format!(
                        "started={} total={} succeeded={} failed={} pending={}",
                        r.started, r.total, r.succeeded, r.failed, r.pending
                    ),
                )
            })
        }
        "activate" => {
            let reason = req.reason.unwrap_or_else(|| "admin_activate".to_string());
            info!(
                target = "gateway",
                "cluster_actions activate request: broker_id={}, reason={}", req.broker_id, reason
            );
            let request = danube_core::admin_proto::ActivateBrokerRequest {
                broker_id: req.broker_id.clone(),
                reason,
            };
            state
                .client
                .activate_broker(request)
                .await
                .map(|r| (r.success, format!("success={}", r.success)))
        }
        _ => Err(anyhow::anyhow!("unsupported action")),
    };

    match res {
        Ok((ok, msg)) => {
            if ok {
                invalidate_all_caches(&state).await;
            }
            let out = ClusterActionResponse {
                success: ok,
                message: msg,
            };
            info!(target = "gateway", "cluster_actions response: {:?}", out);
            Json(out).into_response()
        }
        Err(e) => {
            let out = ClusterActionResponse {
                success: false,
                message: e.to_string(),
            };
            info!(
                target = "gateway",
                "cluster_actions error response: {:?}", out
            );
            (axum::http::StatusCode::BAD_GATEWAY, Json(out)).into_response()
        }
    }
}
