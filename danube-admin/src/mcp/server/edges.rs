//! Edge fleet MCP tools (read-only).

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = edge_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// List the edge nodes registered with this cluster.
    ///
    /// Returns each edge's name, state (online, or stale after about 7 minutes without a
    /// heartbeat), when it was last seen, its number of registered topics and its config
    /// version. Use this to spot edges that stopped reporting, and to find edge names for
    /// edge_status.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_edges(&self) -> Result<CallToolResult, McpError> {
        let output = tools::edges::list_edges(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Show one edge node and the topics it registered.
    ///
    /// Returns the edge's state and last heartbeat, and for each topic its schema subject
    /// and version. The replication backlog is not here: it is on the edge's own metrics
    /// (edge_wal_head_offset - edge_replicated_offset).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn edge_status(
        &self,
        Parameters(params): Parameters<tools::edges::EdgeStatusParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::edges::edge_status(&self.client, params).await;
        Ok(Self::tool_result(output))
    }
}
