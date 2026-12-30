//! MCP Server implementation
//!
//! Defines `DanubeMcpServer`, combines the domain tool routers,
//! and implements `rmcp::ServerHandler`.

mod cluster;
mod diagnostics;
mod edges;
mod logs;
mod metrics;
mod schemas;
mod security;
mod topics;

use super::config::McpConfig;
use super::{prompts, resources};
use crate::core::AdminGrpcClient;
use crate::metrics::MetricsClient;
use rmcp::{
    handler::server::tool::ToolRouter, model::*, tool_handler, ErrorData as McpError, ServerHandler,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct DanubeMcpServer {
    pub(super) client: Arc<AdminGrpcClient>,
    pub(super) config: Arc<McpConfig>,
    pub(super) metrics: Arc<MetricsClient>,
    tool_router: ToolRouter<Self>,
}

impl DanubeMcpServer {
    pub fn new(client: Arc<AdminGrpcClient>, config: McpConfig, metrics: MetricsClient) -> Self {
        let tool_router = Self::cluster_tools()
            + Self::edge_tools()
            + Self::topic_tools()
            + Self::schema_tools()
            + Self::security_tools()
            + Self::diagnostic_tools()
            + Self::log_tools()
            + Self::metric_tools();

        Self {
            client,
            config: Arc::new(config),
            metrics: Arc::new(metrics),
            tool_router,
        }
    }

    pub(super) fn tool_result(output: String) -> CallToolResult {
        if output.starts_with("Error")
            || output.starts_with("Refused:")
            || output.starts_with("Failed ")
            || output.starts_with("✗ ")
            || output.starts_with("Query failed:")
        {
            CallToolResult::error(vec![ContentBlock::text(output)])
        } else {
            CallToolResult::success(vec![ContentBlock::text(output)])
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for DanubeMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_prompts()
                .build(),
        )
        .with_server_info(
            Implementation::new("danube", env!("CARGO_PKG_VERSION"))
                .with_title("Danube MCP Server"),
        )
        .with_instructions(
            "Danube messaging and streaming cluster administration server. \
             Inspect state with read-only tools (list_brokers, cluster_status, list_topics, \
             describe_topic, health_check) before making changes. When a mutation supports \
             dry_run=true, preview it first; pass confirm_destructive=true only after verifying \
             destructive actions. Read the danube://metrics resource before writing custom \
             PromQL queries, and use the built-in prompts for guided workflows.",
        )
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        Ok(resources::list_resources())
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        resources::read_resource(&request)
            .map(Into::into)
            .ok_or_else(|| {
                McpError::resource_not_found(format!("Unknown resource: {}", request.uri), None)
            })
    }

    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListPromptsResult, McpError> {
        Ok(prompts::list_prompts())
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<GetPromptResponse, McpError> {
        prompts::get_prompt(&request)
            .map(Into::into)
            .ok_or_else(|| {
                McpError::invalid_params(format!("Unknown prompt: {}", request.name), None)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::DanubeMcpServer;
    use rmcp::handler::server::ServerHandler;
    use std::collections::HashSet;

    fn combined_router() -> rmcp::handler::server::tool::ToolRouter<DanubeMcpServer> {
        DanubeMcpServer::cluster_tools()
            + DanubeMcpServer::edge_tools()
            + DanubeMcpServer::topic_tools()
            + DanubeMcpServer::schema_tools()
            + DanubeMcpServer::security_tools()
            + DanubeMcpServer::diagnostic_tools()
            + DanubeMcpServer::log_tools()
            + DanubeMcpServer::metric_tools()
    }

    #[test]
    fn tool_result_marks_errors_and_refusals() {
        let refused = DanubeMcpServer::tool_result(
            "Refused: destructive operation 'delete_topic' requires confirm_destructive=true"
                .to_string(),
        );
        assert_eq!(refused.is_error, Some(true));

        let err = DanubeMcpServer::tool_result("Error deleting topic: nope".to_string());
        assert_eq!(err.is_error, Some(true));

        let ok = DanubeMcpServer::tool_result("✓ Topic created".to_string());
        assert_ne!(ok.is_error, Some(true));
    }

    #[test]
    fn combined_router_registers_all_tools_with_annotations() {
        let router = combined_router();
        let tools = router.list_all();
        assert_eq!(tools.len(), 76, "expected all 76 Danube MCP tools");

        let mut names = HashSet::new();
        for tool in &tools {
            assert!(
                names.insert(tool.name.as_ref()),
                "duplicate tool name: {}",
                tool.name
            );
            assert!(
                tool.description.as_deref().is_some_and(|d| !d.is_empty()),
                "tool {} missing description",
                tool.name
            );
            assert!(
                tool.annotations.is_some(),
                "tool {} missing MCP ToolAnnotations",
                tool.name
            );
        }

        let by_name = |name: &str| {
            router
                .get(name)
                .unwrap_or_else(|| panic!("missing tool {name}"))
        };

        let list_brokers_ann = by_name("list_brokers").annotations.as_ref().unwrap();
        assert_eq!(list_brokers_ann.read_only_hint, Some(true));
        assert_eq!(list_brokers_ann.destructive_hint, Some(false));

        for name in ["list_edges", "edge_status"] {
            let ann = by_name(name).annotations.as_ref().unwrap();
            assert_eq!(ann.read_only_hint, Some(true), "{name}");
        }

        let delete_topic_ann = by_name("delete_topic").annotations.as_ref().unwrap();
        assert_eq!(delete_topic_ann.read_only_hint, Some(false));
        assert_eq!(delete_topic_ann.destructive_hint, Some(true));

        let configure_schema_ann = by_name("configure_topic_schema")
            .annotations
            .as_ref()
            .unwrap();
        assert_eq!(configure_schema_ann.read_only_hint, Some(false));
        assert_eq!(configure_schema_ann.destructive_hint, Some(false));
        assert_eq!(configure_schema_ann.idempotent_hint, Some(true));
    }

    /// A tool that can ask for `confirm_destructive=true` must say so in its hints:
    /// hosts use `destructiveHint` to decide when to ask the user. Hints describe the
    /// tool, not one call, so a guard on any argument path (`prune`, `dry_run=false`)
    /// makes the tool destructive.
    #[test]
    fn tools_that_require_confirmation_are_annotated_destructive() {
        let sources = [
            include_str!("../tools/cluster.rs"),
            include_str!("../tools/topics.rs"),
            include_str!("../tools/schemas.rs"),
            include_str!("../tools/security.rs"),
        ];
        let mut guarded = Vec::new();
        for src in sources {
            for (i, _) in src.match_indices("require_destructive_confirmation(") {
                let call = &src[i..src[i..].find(')').map_or(src.len(), |e| i + e)];
                // the label may carry a note: "apply_desired_state (prune=true)"
                if let Some(name) = call
                    .split('"')
                    .nth(1)
                    .and_then(|label| label.split_whitespace().next())
                {
                    guarded.push(name.to_string());
                }
            }
        }
        assert!(
            guarded.len() >= 10,
            "guard scan found too few tools: {guarded:?}"
        );

        let router = combined_router();
        for name in &guarded {
            let tool = router
                .get(name)
                .unwrap_or_else(|| panic!("guarded tool {name} is not registered"));
            let ann = tool.annotations.as_ref().expect("annotations");
            assert_eq!(
                ann.destructive_hint,
                Some(true),
                "{name} requires confirm_destructive but is not annotated destructive"
            );
            assert_eq!(ann.read_only_hint, Some(false), "{name}");
        }

        // Moving topics between brokers: every tool is destructive, not just one.
        for name in ["trigger_rebalance", "unload_broker", "move_topic"] {
            let ann = router.get(name).unwrap().annotations.clone().unwrap();
            assert_eq!(ann.destructive_hint, Some(true), "{name}");
        }
    }

    #[tokio::test]
    async fn server_config_exposes_danube_identity_capabilities_and_instructions() {
        let client = crate::core::AdminGrpcClient::connect_lazy("http://127.0.0.1:6650");
        let metrics =
            crate::metrics::MetricsClient::new(crate::metrics::MetricsConfig::default()).unwrap();
        let server = DanubeMcpServer::new(
            std::sync::Arc::new(client),
            crate::mcp::McpConfig::minimal("http://127.0.0.1:6650".to_string()),
            metrics,
        );
        let info = server.get_info();
        assert_eq!(info.server_info.name, "danube");
        assert_eq!(info.server_info.version, env!("CARGO_PKG_VERSION"));
        assert!(info.capabilities.tools.is_some());
        assert!(info.capabilities.resources.is_some());
        assert!(info.capabilities.prompts.is_some());
        assert!(info.instructions.as_deref().is_some_and(|i| !i.is_empty()));
    }
}
