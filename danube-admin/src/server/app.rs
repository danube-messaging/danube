use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
    Json, Router,
};
use rmcp::transport::streamable_http_server::{
    session::never::NeverSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use tokio::sync::Mutex;
use tower_http::{cors::CorsLayer, trace::TraceLayer};

use super::ui::{
    broker::{broker_logs, broker_page, broker_series, BrokerPage},
    cluster::{
        cluster_balance, cluster_page, cluster_rebalance, cluster_rebalance_cancel,
        cluster_rebalance_status, ClusterPage,
    },
    cluster_actions::cluster_actions,
    namespaces::{list_namespaces_with_policies, NamespacesResponse},
    raft::{raft_actions, raft_status},
    schemas::{
        list_schemas, schema_actions, schema_detail, SchemaDetailPageResponse, SchemasListResponse,
    },
    security,
    topic::{topic_page, TopicPage},
    topic_actions::topic_actions,
    topic_series::topic_series,
    topics::{cluster_topics, TopicsResponse},
};
use super::ServerArgs;
use crate::core::AdminGrpcClient;
use crate::mcp::config::McpConfig;
use crate::mcp::server::DanubeMcpServer;
use crate::metrics::{MetricsClient, MetricsConfig};

#[derive(Clone)]
pub struct CacheEntry<T> {
    pub expires_at: Instant,
    pub value: T,
}

pub struct AppState {
    pub client: AdminGrpcClient,
    pub broker_endpoint: String,
    pub ttl: Duration,
    pub metrics: MetricsClient,
    pub mcp_config: McpConfig,
    /// Allowed CORS origin; `None` keeps the permissive default.
    pub cors_allow_origin: Option<String>,
    pub auth_token: Option<String>,
    pub require_auth: bool,
    pub cluster_page_cache: Mutex<Option<CacheEntry<ClusterPage>>>,
    pub broker_page_cache: Mutex<HashMap<String, CacheEntry<BrokerPage>>>,
    pub topic_page_cache: Mutex<HashMap<String, CacheEntry<TopicPage>>>,
    pub topics_cache: Mutex<Option<CacheEntry<TopicsResponse>>>,
    pub namespaces_cache: Mutex<Option<CacheEntry<NamespacesResponse>>>,
    pub schemas_cache: Mutex<Option<CacheEntry<SchemasListResponse>>>,
    pub schema_detail_cache: Mutex<HashMap<String, CacheEntry<SchemaDetailPageResponse>>>,
}

#[derive(serde::Serialize)]
struct HealthDto {
    status: &'static str,
    leader_reachable: bool,
    prometheus_reachable: bool,
    telemetry_source: &'static str,
    broker_endpoint: String,
}

pub async fn create_app_state(args: ServerArgs) -> Result<Arc<AppState>> {
    tracing::info!("Connecting to broker at {}", args.broker_endpoint);

    let configured_token = args.http_token.clone();
    let require_auth = args.require_auth;
    let broker_endpoint = args.broker_endpoint.clone();

    let mcp_config = if let Some(ref config_path) = args.config {
        McpConfig::from_file(config_path)?
    } else {
        McpConfig::minimal(args.broker_endpoint.clone())
    };

    let grpc_config = args.grpc_config(args.broker_endpoint.clone());

    let client = AdminGrpcClient::connect(grpc_config).await?;
    tracing::info!("Connected to broker successfully");

    let metrics_config = MetricsConfig {
        base_url: args.prometheus_url.clone(),
        timeout_ms: args.metrics_timeout_ms,
    };
    let metrics = MetricsClient::new(metrics_config)?;

    let ttl = Duration::from_millis(args.cache_ttl_ms);

    Ok(Arc::new(AppState {
        client,
        broker_endpoint,
        ttl,
        metrics,
        mcp_config,
        cors_allow_origin: args.cors_allow_origin.clone(),
        auth_token: configured_token,
        require_auth,
        cluster_page_cache: Mutex::new(None),
        broker_page_cache: Mutex::new(HashMap::new()),
        topic_page_cache: Mutex::new(HashMap::new()),
        topics_cache: Mutex::new(None),
        namespaces_cache: Mutex::new(None),
        schemas_cache: Mutex::new(None),
        schema_detail_cache: Mutex::new(HashMap::new()),
    }))
}

// API endpoints
// - GET  /ui/v1/health
//   Health check for the gateway. Returns overall status and whether the broker cluster leader is reachable.
//
// - GET  /ui/v1/cluster
//   Cluster overview. Aggregates broker identities (id, role, status, addr) and selected metrics
//   such as rpc_total and topics_owned. Uses short-lived caching to reduce load.
//
// - POST /ui/v1/cluster/actions
//   Execute broker actions via Admin gRPC (e.g., unload, activate). Accepts a JSON payload with
//   action parameters and returns a status message.
//
// - GET  /ui/v1/cluster/balance
//   Load of each broker, and the advice of the load manager.
//
// - POST /ui/v1/cluster/rebalance, GET .../rebalance/status, POST .../rebalance/cancel
//   Plan or start a rebalance, follow it, stop it.
//
// - GET  /ui/v1/topics
//   Cluster-wide topics summary. Uses authoritative topic lists via gRPC and enriches with Prometheus
//   metrics (producers/consumers/subscriptions). Returns brokers with their topics.
//
// - GET  /ui/v1/namespaces
//   List namespaces, their topics, and current policies as reported by the Admin gRPC service.
//
// - GET  /ui/v1/brokers/{broker_id}
//   Detailed broker page. Returns broker identity, aggregated metrics, and the list of topics assigned
//   to that broker (including producers/consumers/subscriptions and delivery strategy).
//
// - GET  /ui/v1/topics/{topic}
//   Topic details page. Returns schema, subscriptions, and aggregated metrics. The topic path must be
//   URL-encoded (e.g., /default/my-topic => %2Fdefault%2Fmy-topic).
//
// - GET  /ui/v1/topics/{topic}/series
//   Time series for the topic using Prometheus range queries. Query params:
//   from (unix seconds), to (unix seconds), step (e.g., 15s, 30s, 1m).
//
// - POST /ui/v1/topics/actions
//   Execute topic actions via Admin gRPC (create, delete, unload). Accepts a JSON payload; the service
//   normalizes topic names and applies sensible defaults where applicable.
//
pub fn build_router(app_state: Arc<AppState>) -> Router {
    let cors = match app_state
        .cors_allow_origin
        .as_deref()
        .and_then(|origin| origin.parse::<axum::http::HeaderValue>().ok())
    {
        Some(origin) => CorsLayer::new()
            .allow_origin(origin)
            .allow_methods(tower_http::cors::Any)
            .allow_headers(tower_http::cors::Any),
        None => CorsLayer::permissive(),
    };

    let mcp_state = Arc::clone(&app_state);
    let mcp_service = StreamableHttpService::new(
        move || {
            Ok(DanubeMcpServer::new(
                Arc::new(mcp_state.client.clone()),
                mcp_state.mcp_config.clone(),
                mcp_state.metrics.clone(),
            ))
        },
        Arc::new(NeverSessionManager::default()),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true),
    );

    Router::new()
        .route("/ui/v1/health", get(health))
        .route("/ui/v1/cluster", get(cluster_page))
        .route("/ui/v1/cluster/actions", post(cluster_actions))
        .route("/ui/v1/cluster/balance", get(cluster_balance))
        .route("/ui/v1/cluster/rebalance", post(cluster_rebalance))
        .route(
            "/ui/v1/cluster/rebalance/status",
            get(cluster_rebalance_status),
        )
        .route(
            "/ui/v1/cluster/rebalance/cancel",
            post(cluster_rebalance_cancel),
        )
        .route("/ui/v1/cluster/raft", get(raft_status))
        .route("/ui/v1/cluster/raft/actions", post(raft_actions))
        .route("/ui/v1/topics", get(cluster_topics))
        .route("/ui/v1/namespaces", get(list_namespaces_with_policies))
        .route("/ui/v1/brokers/{broker_id}", get(broker_page))
        .route("/ui/v1/brokers/{broker_id}/series", get(broker_series))
        .route("/ui/v1/brokers/{broker_id}/logs", get(broker_logs))
        .route("/ui/v1/topics/{topic}", get(topic_page))
        .route("/ui/v1/topics/{topic}/series", get(topic_series))
        .route("/ui/v1/topics/actions", post(topic_actions))
        .route("/ui/v1/schemas", get(list_schemas))
        .route("/ui/v1/schemas/{subject}", get(schema_detail))
        .route("/ui/v1/schemas/actions", post(schema_actions))
        .route("/ui/v1/security/roles", get(security::list_roles))
        .route("/ui/v1/security/bindings", get(security::list_bindings))
        .route(
            "/ui/v1/security/roles/actions",
            post(security::role_actions),
        )
        .route(
            "/ui/v1/security/bindings/actions",
            post(security::binding_actions),
        )
        .nest_service("/mcp", mcp_service)
        .layer(middleware::from_fn_with_state(
            Arc::clone(&app_state),
            http_auth_middleware,
        ))
        .with_state(app_state)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
}

fn is_http_request_authorized(
    auth_token: Option<&str>,
    require_auth: bool,
    path: &str,
    headers: &axum::http::HeaderMap,
) -> bool {
    if path == "/ui/v1/health" {
        return true;
    }

    if auth_token.is_none() && !require_auth {
        return true;
    }

    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
        })
        .or_else(|| headers.get("x-api-key").and_then(|v| v.to_str().ok()))
        .map(str::trim)
        .filter(|s| !s.is_empty());

    matches!((auth_token, provided), (Some(expected), Some(actual)) if actual == expected)
}

async fn http_auth_middleware(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> std::result::Result<Response, StatusCode> {
    if is_http_request_authorized(
        state.auth_token.as_deref(),
        state.require_auth,
        request.uri().path(),
        request.headers(),
    ) {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn health(State(state): State<Arc<AppState>>) -> Json<HealthDto> {
    let (leader_res, prom_res) =
        tokio::join!(state.client.get_leader(), state.metrics.health_check());
    let leader_reachable = leader_res.is_ok();
    let prometheus_reachable = prom_res.unwrap_or(false);
    let telemetry_source = if prometheus_reachable {
        "prometheus"
    } else {
        "grpc"
    };
    Json(HealthDto {
        status: "ok",
        leader_reachable,
        prometheus_reachable,
        telemetry_source,
        broker_endpoint: state.broker_endpoint.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::is_http_request_authorized;
    use axum::http::{header, HeaderMap, HeaderValue};

    #[test]
    fn http_auth_fails_closed_when_require_auth_has_no_configured_token() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer arbitrary-token"),
        );
        assert!(!is_http_request_authorized(
            None,
            true,
            "/ui/v1/cluster",
            &headers
        ));
        assert!(is_http_request_authorized(
            None,
            true,
            "/ui/v1/health",
            &headers
        ));
    }

    #[test]
    fn http_auth_checks_expected_token() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer secret-123"),
        );
        assert!(is_http_request_authorized(
            Some("secret-123"),
            true,
            "/ui/v1/cluster",
            &headers
        ));
        assert!(!is_http_request_authorized(
            Some("other-token"),
            true,
            "/ui/v1/cluster",
            &headers
        ));
    }

    #[tokio::test]
    async fn mcp_http_supports_stateless_2026_07_28_discover_and_tools_list() {
        use super::{build_router, AppState};
        use crate::core::AdminGrpcClient;
        use crate::mcp::McpConfig;
        use crate::metrics::{MetricsClient, MetricsConfig};
        use axum::body::{to_bytes, Body};
        use axum::http::{Request, StatusCode};
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Mutex;
        use tower::ServiceExt;

        let state = Arc::new(AppState {
            client: AdminGrpcClient::connect_lazy("http://127.0.0.1:6650"),
            broker_endpoint: "http://127.0.0.1:6650".to_string(),
            ttl: Duration::from_secs(3),
            metrics: MetricsClient::new(MetricsConfig::default()).unwrap(),
            mcp_config: McpConfig::minimal("http://127.0.0.1:6650".to_string()),
            cors_allow_origin: None,
            auth_token: None,
            require_auth: false,
            cluster_page_cache: Mutex::new(None),
            broker_page_cache: Mutex::new(HashMap::new()),
            topic_page_cache: Mutex::new(HashMap::new()),
            topics_cache: Mutex::new(None),
            namespaces_cache: Mutex::new(None),
            schemas_cache: Mutex::new(None),
            schema_detail_cache: Mutex::new(HashMap::new()),
        });
        let router = build_router(state);

        let discover_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2026-07-28")
                    .header("Mcp-Method", "server/discover")
                    .body(Body::from(discover_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp.headers().get("mcp-session-id").is_none());

        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let result = &json["result"];
        assert_eq!(result["resultType"], "complete");
        assert!(result["supportedVersions"]
            .as_array()
            .is_some_and(|v| v.iter().any(|s| s == "2026-07-28")));
        assert_eq!(
            result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            "danube"
        );
        assert!(result["capabilities"]["tools"].is_object());
        assert!(result["capabilities"]["prompts"].is_object());
        assert!(result["capabilities"]["resources"].is_object());

        let tools_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        let resp = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2026-07-28")
                    .header("Mcp-Method", "tools/list")
                    .body(Body::from(tools_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp.headers().get("mcp-session-id").is_none());

        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["result"]["tools"].as_array().unwrap().len(), 76);
    }
}
