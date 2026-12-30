//! Cluster and Raft management MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = cluster_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// List all brokers in the cluster.
    ///
    /// Returns broker IDs, status (active/inactive), role (leader/follower), and network
    /// addresses (broker, admin, metrics endpoints).
    ///
    /// Use this first to discover broker IDs required by other broker-specific tools like
    /// get_broker_metrics, unload_broker, or activate_broker.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_brokers(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::list_brokers(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Get the current leader broker in the cluster.
    ///
    /// Returns the broker ID of the leader responsible for cluster coordination,
    /// metadata management, and load balancing decisions.
    ///
    /// The leader is automatically elected via Raft consensus. Use this to verify cluster health
    /// or troubleshoot coordination issues. For detailed Raft state, use cluster_status instead.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_leader(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::get_leader(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Show how the load is spread over the brokers, and what to do about it.
    ///
    /// The first lines are the advice of the load manager: whether the cluster is balanced,
    /// what a rebalance would bring, and topics too hot for any broker. Then the load, CPU,
    /// memory and busiest topics of each broker.
    ///
    /// Follow the advice instead of judging the numbers.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_cluster_balance(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::get_cluster_balance(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Trigger cluster rebalancing to distribute topics evenly across brokers.
    ///
    /// Side effects: Moves topics between brokers gracefully. With shared cluster storage no
    /// messages are lost. With local storage, reliable topics would leave their stored
    /// messages behind, so they stay where they are and the warnings name them.
    ///
    /// Always use dry_run=true first: it shows exactly the moves that would run.
    /// Only execute when get_cluster_balance advises it, for example after adding brokers.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn trigger_rebalance(
        &self,
        Parameters(params): Parameters<tools::cluster::RebalanceParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::trigger_rebalance(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Show the progress of the current rebalance, or the result of the last one.
    ///
    /// Use it after trigger_rebalance. The leader keeps this in memory: after a leader
    /// change there is nothing to show, and the rest of the plan does not run.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn rebalance_status(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::rebalance_status(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Stop the current rebalance, manual or automatic. Moves that have started still finish.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cancel_rebalance(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::cancel_rebalance(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Unload all topics from a broker to prepare for maintenance or removal.
    ///
    /// Side effects: Topics are unloaded and reassigned to other brokers automatically.
    /// The broker stays drained, also after a restart, until activate_broker.
    ///
    /// Use this before graceful broker shutdown, rolling upgrades, or decommissioning.
    /// Always use dry_run=true first to preview which topics will be unloaded.
    /// Use list_brokers first to get available broker IDs.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn unload_broker(
        &self,
        Parameters(params): Parameters<tools::cluster::UnloadBrokerParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::unload_broker(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all namespaces in the cluster.
    ///
    /// Returns the names of all namespaces. Namespaces provide logical isolation for
    /// topics and policies (rate limits, consumer limits, message size limits).
    ///
    /// Use this before creating topics if you're unsure about available namespaces.
    /// The 'default' namespace is always present.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_namespaces(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::list_namespaces(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Activate a broker to bring it back into service after maintenance.
    ///
    /// Side effects: Changes broker state to active, making it eligible for topic assignment.
    /// It gets new topics at once. Existing topics move to it with trigger_rebalance, or on
    /// their own when the load manager mode is "auto".
    ///
    /// Use this after completing maintenance on a broker that was previously unloaded.
    /// Provide a reason parameter for audit trail and operational documentation.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn activate_broker(
        &self,
        Parameters(params): Parameters<tools::cluster::ActivateBrokerParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::activate_broker(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get configuration policies for a specific namespace.
    ///
    /// Returns policies including max producers/consumers per topic, publish/dispatch rate limits,
    /// and max message size. These policies control resource usage and prevent overload.
    ///
    /// Use list_namespaces first to discover available namespaces. Policies are optional and
    /// may be unset (no limits enforced).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_namespace_policies(
        &self,
        Parameters(params): Parameters<tools::cluster::NamespaceParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::get_namespace_policies(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Create a new namespace for logical isolation of topics.
    ///
    /// Side effects: Creates a new namespace in the cluster metadata. Namespaces provide
    /// isolation boundaries for topics and allow different policies per namespace.
    ///
    /// Use this to organize topics by environment (dev/staging/prod), team, or application.
    /// After creation, use get_namespace_policies to configure resource limits.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn create_namespace(
        &self,
        Parameters(params): Parameters<tools::cluster::NamespaceParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::create_namespace(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Delete an empty namespace.
    ///
    /// WARNING: Namespace must be empty (no topics) before deletion.
    /// Side effects: Permanently removes the namespace from cluster metadata.
    ///
    /// This operation will fail if any topics exist in the namespace. Use list_topics
    /// first to verify the namespace is empty, then delete any remaining topics before
    /// attempting namespace deletion.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn delete_namespace(
        &self,
        Parameters(params): Parameters<tools::cluster::NamespaceParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::delete_namespace(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get the current Raft consensus cluster state.
    ///
    /// Returns detailed Raft internals: leader node ID, current term, last applied log index,
    /// voter set (full voting members), and learner set (non-voting replicas).
    ///
    /// Use this to verify cluster health at the consensus level: confirm all expected brokers
    /// are voters, check that a leader is elected, and detect split-brain or membership issues.
    /// More detailed than get_leader — includes term, voter list, and learner list.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_status(&self) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::cluster_status(&self.client).await;
        Ok(Self::tool_result(output))
    }

    /// Add a new broker to the Raft cluster as a non-voting learner.
    ///
    /// WARNING: This mutates cluster membership. The new broker must already be running
    /// with the --join flag before calling this tool.
    ///
    /// Side effects: Adds the node as a Raft learner (non-voting). It will begin receiving
    /// log replication but cannot participate in elections or quorum decisions.
    ///
    /// Workflow: Start broker with --join → add_cluster_node → promote_cluster_node →
    /// trigger_rebalance. Use cluster_status to verify the node appears
    /// as a learner after this operation.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn add_cluster_node(
        &self,
        Parameters(params): Parameters<tools::cluster::AddClusterNodeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::add_cluster_node(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Promote a Raft learner to a full voting member.
    ///
    /// WARNING: This mutates cluster membership and affects quorum size. Adding a voter
    /// changes the majority requirement for all future Raft decisions.
    ///
    /// Side effects: The node becomes a full voter, participating in leader elections and
    /// quorum decisions. Quorum size increases (e.g., 2-node → needs 2/2, 3-node → needs 2/3).
    ///
    /// Use cluster_status first to verify the node is a learner. A learner serves topics too:
    /// promotion only changes who votes.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn promote_cluster_node(
        &self,
        Parameters(params): Parameters<tools::cluster::PromoteClusterNodeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::promote_cluster_node(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Remove a node from the Raft cluster (voter or learner).
    ///
    /// WARNING: This is a DESTRUCTIVE operation that mutates cluster membership.
    /// Removing a voter reduces quorum size. Removing the last voter will break the cluster.
    /// Cannot be undone — the node must be re-added with add_cluster_node.
    ///
    /// Side effects: The node is removed from Raft membership and will no longer receive
    /// log replication. If it was a voter, quorum requirements are recalculated.
    ///
    /// Before removing: unload_broker to migrate topics off the node, then remove it from
    /// the Raft cluster. Use cluster_status to verify current membership before and after.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn remove_cluster_node(
        &self,
        Parameters(params): Parameters<tools::cluster::RemoveClusterNodeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::remove_cluster_node(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Live-register or update the cluster object store (S3/GCS/Azblob/Filesystem) after
    /// running a write/read/delete connectivity probe.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn configure_object_store(
        &self,
        Parameters(params): Parameters<tools::cluster::ConfigureObjectStoreParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::configure_object_store(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Plan or apply a declarative YAML/JSON desired-state manifest cleanly (additive by default;
    /// prune only with prune=true).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn apply_desired_state(
        &self,
        Parameters(params): Parameters<tools::cluster::ApplyDesiredStateParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::apply_desired_state(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Configure cluster storage mode live across the cluster via Raft (local, shared_fs, or object_store).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_configure_storage(
        &self,
        Parameters(params): Parameters<tools::cluster::ConfigureClusterStorageParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::configure_cluster_storage(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Configure or disable the Valkey warm write buffer live across the cluster via Raft.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_configure_write_buffer(
        &self,
        Parameters(params): Parameters<tools::cluster::ConfigureWriteBufferParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::configure_write_buffer(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Configure cluster-wide WAL rotation/flush and retention settings live via Raft.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_configure_wal(
        &self,
        Parameters(params): Parameters<tools::cluster::ConfigureWalRetentionParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::configure_wal_retention(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Change how topics are balanced: mode, pace, pinned topics and failover delay.
    ///
    /// Only the given settings change. export_cluster_config shows the current ones.
    /// Mode "auto" lets the cluster move topics on its own.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_configure_load_manager(
        &self,
        Parameters(params): Parameters<tools::cluster::ConfigureLoadManagerParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::configure_load_manager(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Export live cluster configuration as a valid RecoveryConfig YAML or JSON for break-glass recovery.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn cluster_export_config(
        &self,
        Parameters(params): Parameters<tools::cluster::ExportClusterConfigParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::cluster::export_cluster_config(&self.client, params).await;
        Ok(Self::tool_result(output))
    }
}
