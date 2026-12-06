//! Diagnostic MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = diagnostic_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// Analyze consumer lag data for a topic and subscription.
    ///
    /// Returns factual data about the topic, subscription status, and cluster balance metrics.
    /// Use this to gather diagnostic information that helps identify the root cause of lag.
    ///
    /// Checks: topic existence, subscription presence, broker assignment, cluster balance status.
    /// Does not provide recommendations - use troubleshooting prompts for guided workflows.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn analyze_consumer_lag(
        &self,
        Parameters(params): Parameters<tools::diagnostics::ConsumerLagParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::diagnostics::analyze_consumer_lag(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Perform a comprehensive cluster health check.
    ///
    /// Returns health status for brokers (active/inactive count), leader election status,
    /// cluster balance metrics (CoV), and namespace count. Lists detected issues if any.
    ///
    /// Use this as a first step for troubleshooting or regular health monitoring. Provides
    /// factual status without prescriptive recommendations.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn health_check(&self) -> Result<CallToolResult, McpError> {
        let output = tools::diagnostics::health_check(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Get optimization recommendations based on current cluster state.
    ///
    /// Analyzes cluster metrics and provides prioritized recommendations for:
    /// load imbalance, overloaded brokers, and high availability concerns.
    ///
    /// Recommendations include specific tool calls to address issues. Use this after health_check
    /// to get actionable next steps. Note: This tool provides suggestions based on heuristics;
    /// use troubleshooting prompts for comprehensive guided workflows.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_recommendations(&self) -> Result<CallToolResult, McpError> {
        let output = tools::diagnostics::get_recommendations(&self.client).await;
        Ok(Self::tool_result(output))
    }
}
