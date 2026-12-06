//! Prometheus and cluster metrics MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = metric_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// Get cluster-wide metrics summary from Prometheus.
    ///
    /// **Prometheus Required**: Queries Prometheus at the configured URL (default: http://localhost:9090).
    /// Set prometheus_url in mcp-config.yml or ensure Prometheus is accessible at the default location.
    ///
    /// Returns: broker count, total topics/producers/consumers/subscriptions, message rates
    /// (messages in/out, bytes in/out per second), and cluster balance coefficient of variation.
    ///
    /// Use this for high-level cluster health overview and capacity planning.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_cluster_metrics(&self) -> Result<CallToolResult, McpError> {
        let output = tools::metrics::get_cluster_metrics(&self.metrics, &self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Get metrics for a specific broker from Prometheus (or gRPC snapshot fallback).
    ///
    /// **Prometheus Required**: Queries Prometheus for broker-specific metrics.
    ///
    /// Returns: topics owned, total RPC count, active producers/consumers, and cumulative
    /// bytes in/out. Use list_brokers first to discover valid broker IDs.
    ///
    /// Use this to identify overloaded brokers or investigate broker-specific issues.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_broker_metrics(
        &self,
        Parameters(params): Parameters<tools::metrics::BrokerMetricsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::metrics::get_broker_metrics(&self.metrics, &self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get comprehensive metrics for a specific topic from Prometheus (or gRPC snapshot fallback).
    ///
    /// **Prometheus Required**: Queries Prometheus for topic-specific metrics.
    ///
    /// Returns: message/byte counters (in/out totals), active producers/consumers/subscriptions,
    /// publish and dispatch rates (1m average), total subscription lag, and latency percentiles
    /// (p50/p95/p99 in milliseconds).
    ///
    /// Use this for performance analysis and troubleshooting consumer lag or latency issues.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_topic_metrics(
        &self,
        Parameters(params): Parameters<tools::metrics::TopicMetricsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::metrics::get_topic_metrics(&self.metrics, &self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Execute a raw PromQL query against Prometheus.
    ///
    /// **Prometheus Required**: Sends a custom PromQL query to Prometheus.
    ///
    /// Use this for advanced metric investigations not covered by other tools.
    /// Supports full PromQL syntax including aggregations, functions, and time ranges.
    ///
    /// Example queries:
    /// - `sum(rate(danube_topic_messages_in_total[5m]))` - Total cluster message rate
    /// - `histogram_quantile(0.99, rate(danube_producer_send_latency_bucket[5m]))` - p99 latency
    /// - `danube_subscription_lag{topic="/default/events"}` - Lag for specific topic
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn query_prometheus(
        &self,
        Parameters(params): Parameters<tools::metrics::RawQueryParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::metrics::query_prometheus(&self.metrics, params).await;
        Ok(Self::tool_result(output))
    }
}
