//! Schema registry MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = schema_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// Register a new schema or update an existing schema subject.
    ///
    /// Side effects: Creates a new schema version if the definition differs from existing versions.
    /// Automatically performs compatibility checking against existing versions based on the subject's
    /// compatibility mode.
    ///
    /// Schema types: "json_schema", "avro", "string", "number" and "bytes" (the last three take no definition).
    /// Returns schema ID, version number, and fingerprint. Use this before configure_topic_schema.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn register_schema(
        &self,
        Parameters(params): Parameters<tools::schemas::RegisterSchemaParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::register_schema(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get the latest version of a schema by subject name.
    ///
    /// Returns schema ID, version, type, definition, compatibility mode, creation metadata,
    /// and fingerprint for the most recent version.
    ///
    /// Use this to inspect schema definitions before registering updates or configuring topics.
    /// The schema definition is returned as-is (JSON Schema or Avro; empty for string, number and bytes).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_schema(
        &self,
        Parameters(params): Parameters<tools::schemas::GetSchemaParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::get_schema(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all versions of a schema subject.
    ///
    /// Returns version numbers, schema IDs, creation timestamps, creators, descriptions,
    /// and fingerprints for all versions of the subject.
    ///
    /// Use this to track schema evolution history, identify who made changes, or select
    /// a specific version for rollback or comparison.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_schema_versions(
        &self,
        Parameters(params): Parameters<tools::schemas::ListVersionsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::list_schema_versions(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Check if a new schema is compatible with existing versions.
    ///
    /// Returns compatibility status and detailed error messages if incompatible.
    /// Checks against the subject's configured compatibility mode (backward/forward/full/none).
    ///
    /// Use this BEFORE register_schema to validate changes won't break existing consumers/producers.
    /// Prevents registration failures and identifies breaking changes early in development.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn check_schema_compatibility(
        &self,
        Parameters(params): Parameters<tools::schemas::CheckCompatibilityParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::check_compatibility(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get the current compatibility mode for a schema subject.
    ///
    /// Returns the compatibility mode: none, backward, forward, or full.
    /// This mode determines how strictly schema evolution is enforced.
    ///
    /// Use this to understand what schema changes are allowed before attempting updates.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_schema_compatibility_mode(
        &self,
        Parameters(params): Parameters<tools::schemas::CompatibilityModeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::get_compatibility_mode(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Set the compatibility mode for a schema subject.
    ///
    /// Side effects: Changes schema evolution rules for all future versions of this subject.
    /// Does not re-validate existing versions against the new mode.
    ///
    /// Modes: "none" (no checks), "backward" (new reads old data), "forward" (old reads new data),
    /// "full" (both backward and forward). Use this to enforce stricter or looser evolution policies.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn set_schema_compatibility_mode(
        &self,
        Parameters(params): Parameters<tools::schemas::SetCompatibilityModeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::set_compatibility_mode(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Delete a schema version, or a whole subject when no version is given.
    ///
    /// Soft by default: the version is hidden from listings and "latest", but stored
    /// messages that use it stay decodable by id and version, and re-registering it
    /// later continues the same schema_id. permanent = true removes it; a permanent
    /// delete of a subject (or its last version) that topics or edges use needs force.
    /// Requires confirm_destructive = true.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn delete_schema(
        &self,
        Parameters(params): Parameters<tools::schemas::DeleteSchemaParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::delete_schema(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all registered schema subjects.
    ///
    /// Returns a summary of every schema subject: name, type (json_schema/avro/string/number/bytes),
    /// latest version number, schema ID, compatibility mode, and tags.
    ///
    /// Use this for a quick overview of all schemas in the registry before drilling into
    /// specific subjects with get_schema or list_schema_versions.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_subjects(&self) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::list_subjects(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Get a schema by its numeric ID and optional version.
    ///
    /// Unlike get_schema (which uses the subject name), this retrieves by the global
    /// numeric schema ID. Returns schema definition, type, version, and metadata.
    ///
    /// Use list_subjects or list_schema_versions to discover schema IDs.
    /// If version is omitted, returns the latest version.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_schema_by_id(
        &self,
        Parameters(params): Parameters<tools::schemas::GetSchemaByIdParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::schemas::get_schema_by_id(&self.client, params).await;
        Ok(Self::tool_result(output))
    }
}
