use crate::core::AdminGrpcClient;
use crate::server::app::AppState;

pub async fn fetch_brokers(
    state: &AppState,
) -> anyhow::Result<danube_core::admin_proto::BrokerListResponse> {
    let brokers = state.client.list_brokers().await?;
    Ok(brokers)
}

/// Normalize an endpoint address from `admin_addr` (falling back to `broker_addr`),
/// add `http://` when no scheme is present, replace `0.0.0.0` with `127.0.0.1`,
/// and connect using the configured TLS/token settings.
pub async fn connect_broker_client(
    state: &AppState,
    admin_addr: &str,
    broker_addr: &str,
) -> AdminGrpcClient {
    let raw = if !admin_addr.trim().is_empty() {
        admin_addr.trim()
    } else {
        broker_addr.trim()
    };

    if raw.is_empty() {
        return state.client.clone();
    }

    let endpoint = if raw.starts_with("http://") || raw.starts_with("https://") {
        raw.to_string()
    } else {
        format!("http://{}", raw)
    }
    .replace("0.0.0.0", "127.0.0.1");

    let config = crate::core::GrpcClientConfig {
        request_timeout_ms: 3000,
        ..state.client.config_for_endpoint(endpoint)
    };

    match AdminGrpcClient::connect(config).await {
        Ok(client) => client,
        Err(_) => state.client.clone(),
    }
}

/// Clear all UI response caches after a cluster, broker, namespace, or topic mutation.
pub async fn invalidate_all_caches(state: &AppState) {
    *state.cluster_page_cache.lock().await = None;
    state.broker_page_cache.lock().await.clear();
    state.topic_page_cache.lock().await.clear();
    *state.topics_cache.lock().await = None;
    *state.namespaces_cache.lock().await = None;
}

/// Normalize topic names so metric labels with or without a leading slash match reliably.
pub fn normalize_topic_key(topic: &str) -> String {
    let trimmed = topic.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{}", trimmed)
    }
}
