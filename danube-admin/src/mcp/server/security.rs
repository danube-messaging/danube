//! Security, RBAC, and JWT token MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = security_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// Create a new authorization role with specified permissions.
    ///
    /// Side effects: Creates a role in the cluster's security metadata.
    /// Roles define a set of permissions that can be granted to principals via bindings.
    ///
    /// Valid permissions: Lookup, Produce, Consume, Replicate, ManageNamespace,
    /// ManageTopic, ManageSchema, ManageBroker, ManageCluster.
    /// Use list_roles to verify the role was created.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn create_role(
        &self,
        Parameters(params): Parameters<tools::security::CreateRoleParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::create_role(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get details of an authorization role.
    ///
    /// Returns the role name, permissions list, and whether it is a system role.
    /// System roles cannot be deleted.
    ///
    /// Use list_roles to discover available role names.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_role(
        &self,
        Parameters(params): Parameters<tools::security::GetRoleParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::get_role(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all authorization roles in the cluster.
    ///
    /// Returns all roles with their permissions and system flags.
    /// Use this before creating bindings to discover available roles.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_roles(&self) -> Result<CallToolResult, McpError> {
        let output = tools::security::list_roles(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Delete an authorization role.
    ///
    /// WARNING: This will remove the role from all bindings that reference it.
    /// Side effects: Permanently removes the role definition from cluster metadata.
    ///
    /// System roles cannot be deleted. Use get_role to check if it's a system role.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn delete_role(
        &self,
        Parameters(params): Parameters<tools::security::DeleteRoleParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::delete_role(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Create an authorization binding granting roles to a principal.
    ///
    /// Side effects: Creates a binding that grants the specified roles to a principal
    /// (user or service account) at the specified scope (cluster/namespace/topic).
    ///
    /// Roles must exist first (use create_role). Scopes: "cluster" (global),
    /// "namespace" (namespace-level), "topic" (topic-level).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn create_binding(
        &self,
        Parameters(params): Parameters<tools::security::CreateBindingParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::create_binding(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get details of an authorization binding.
    ///
    /// Returns the binding ID, principal, roles, scope, and resource.
    ///
    /// Use list_bindings to discover binding IDs at a given scope.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_binding(
        &self,
        Parameters(params): Parameters<tools::security::GetBindingParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::get_binding(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all authorization bindings at a given scope.
    ///
    /// Returns all bindings for the specified scope and optional resource.
    /// Use this to audit who has access to what in the cluster.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_bindings(
        &self,
        Parameters(params): Parameters<tools::security::ListBindingsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::list_bindings(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Delete an authorization binding.
    ///
    /// WARNING: This revokes the roles granted by the binding. Principals may lose access.
    /// Side effects: Permanently removes the binding from cluster metadata.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn delete_binding(
        &self,
        Parameters(params): Parameters<tools::security::DeleteBindingParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::delete_binding(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Create a signed JWT token (offline — no broker connection needed).
    ///
    /// Generates a JWT token locally using the provided signing secret.
    /// The secret_key must match the broker's jwt.secret_key configuration.
    ///
    /// Useful for bootstrapping service accounts, testing authentication,
    /// or scripting token generation. TTL format: number + 'h' (hours) or 'd' (days).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn create_token(
        &self,
        Parameters(params): Parameters<tools::security::CreateTokenParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::create_token(params);
        Ok(Self::tool_result(output))
    }

    /// Validate a JWT token and display its claims (offline — no broker connection needed).
    ///
    /// Decodes and validates the token using the provided signing secret.
    /// Returns subject, principal type, issuer, expiration, and remaining time.
    ///
    /// Use this to debug authentication issues or verify token contents.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn validate_token(
        &self,
        Parameters(params): Parameters<tools::security::ValidateTokenParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::security::validate_token(params);
        Ok(Self::tool_result(output))
    }
}
