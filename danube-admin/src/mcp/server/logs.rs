//! Log access MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = log_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// Get logs from a specific broker by its ID.
    ///
    /// **Config Required**: This tool requires mcp-config.yml with deployment configuration
    /// (Docker, Kubernetes, or local file paths). Returns an error message if config is missing.
    ///
    /// Returns the last N lines (default 500) of log output for the specified broker.
    /// Use list_configured_brokers first to discover available broker IDs.
    ///
    /// Supports: Docker containers (docker logs), Kubernetes pods (kubectl logs),
    /// and local log files (file reads).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_broker_logs(
        &self,
        Parameters(params): Parameters<tools::logs::BrokerLogsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::logs::get_broker_logs(&self.config, &self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all brokers configured in the MCP config file.
    ///
    /// **Config Required**: Returns available broker IDs only if mcp-config.yml is provided.
    /// Returns an error message if no deployment configuration exists.
    ///
    /// Call this first before get_broker_logs to discover which broker IDs are available.
    /// Output format depends on deployment type (Docker container names, K8s service info,
    /// or local file mappings).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_configured_brokers(&self) -> Result<CallToolResult, McpError> {
        let output = tools::logs::list_configured_brokers(&self.config);
        Ok(Self::tool_result(output))
    }

    /// List all running Docker containers on the host.
    ///
    /// **No Config Required**: Directly queries Docker daemon via `docker ps` command.
    /// Returns container names, status, and exposed ports.
    ///
    /// Use this to discover container names for fetch_container_logs when you don't have
    /// a config file, or to see all containers beyond configured brokers.
    /// Requires Docker to be installed and running.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_docker_containers(&self) -> Result<CallToolResult, McpError> {
        let output = tools::logs::list_docker_containers();
        Ok(Self::tool_result(output))
    }

    /// List all Kubernetes pods in a specific namespace.
    ///
    /// **No Config Required**: Directly queries Kubernetes via `kubectl get pods` command.
    /// Returns pod names, status, and node placement.
    ///
    /// Use this to discover pod names for fetch_pod_logs. Requires kubectl to be installed
    /// and configured with access to the cluster.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_k8s_pods(
        &self,
        Parameters(params): Parameters<tools::logs::ListPodsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::logs::list_k8s_pods(&params.namespace);
        Ok(Self::tool_result(output))
    }

    /// Fetch logs directly from any Docker container.
    ///
    /// **No Config Required**: Directly executes `docker logs` command.
    /// Works with any container name, not limited to configured brokers.
    ///
    /// Use list_docker_containers to discover container names. Returns the last N lines
    /// (default 500). Useful when config is unavailable or for ad-hoc log inspection.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn fetch_container_logs(
        &self,
        Parameters(params): Parameters<tools::logs::ContainerLogsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::logs::fetch_docker_logs(&params.container_name, params.lines);
        Ok(Self::tool_result(output))
    }

    /// Fetch logs directly from a Kubernetes pod.
    ///
    /// **No Config Required**: Directly executes `kubectl logs` command.
    /// Works with any pod in any namespace.
    ///
    /// Use list_k8s_pods to discover pod names. Returns the last N lines (default 500).
    /// Requires kubectl to be installed and configured with cluster access.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn fetch_pod_logs(
        &self,
        Parameters(params): Parameters<tools::logs::PodLogsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::logs::fetch_k8s_logs(&params.namespace, &params.pod_name, params.lines);
        Ok(Self::tool_result(output))
    }
}
