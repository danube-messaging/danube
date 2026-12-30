//! Topic and subscription management MCP tools.

use super::DanubeMcpServer;
use crate::mcp::tools;
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router,
    ErrorData as McpError,
};

#[tool_router(router = topic_tools, vis = "pub(super)")]
impl DanubeMcpServer {
    /// List all topics in a specific namespace or for a specific broker.
    ///
    /// Returns topic names, assigned broker IDs, and delivery strategy (reliable/non_reliable).
    /// Topics may show as "unassigned" if not yet assigned to a broker.
    ///
    /// Provide either namespace or broker parameter (not both).
    /// Use list_namespaces to discover available namespaces, or list_brokers for broker IDs.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_topics(
        &self,
        Parameters(params): Parameters<tools::topics::ListTopicsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::list_topics(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get detailed information about a specific topic.
    ///
    /// Returns broker assignment, delivery strategy, schema configuration (subject, ID, version,
    /// type, compatibility mode), and list of active subscriptions.
    ///
    /// Use this to inspect topic configuration before making changes or troubleshooting issues.
    /// Schema information is only present if the topic has schema validation configured.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn describe_topic(
        &self,
        Parameters(params): Parameters<tools::topics::DescribeTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::describe_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Create a new topic with optional partitioning, schema validation, and workload intent.
    ///
    /// Side effects: Creates a new topic in cluster metadata and assigns it to a broker.
    /// Supports both non-partitioned (partitions=0) and partitioned topics (explicitly via partitions > 0).
    /// Storage mode follows the cluster default automatically unless updated later with set_topic_storage_mode.
    ///
    /// Topic name must follow format: "/namespace/topic-name". Use list_namespaces to verify
    /// namespace exists. For schema-validated topics, register the schema first with register_schema.
    /// Delivery strategy: "reliable" (WAL + cluster storage) or "non_reliable" (in-memory only).
    /// Workload intents ("intent" parameter):
    /// - "realtime": non_reliable in-memory streaming (heartbeats, live tokens, RPC)
    /// - "event_stream": reliable pub/sub with wal_sync=os_cache_flush, 3 retries (500ms), DLQ <topic>-dlq
    /// - "task_queue": reliable job queue with wal_sync=fsync_batch, 5 retries (1000ms), DLQ <topic>-dlq
    /// - "audit_log": reliable compliance/tool log with wal_sync=fsync_batch, 10 retries (500ms), poison_policy=block
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn create_topic(
        &self,
        Parameters(params): Parameters<tools::topics::CreateTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::create_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Delete a topic and all its data permanently.
    ///
    /// WARNING: This operation is IRREVERSIBLE. All messages, subscriptions, and metadata
    /// will be permanently deleted. There is no recovery mechanism.
    ///
    /// Use describe_topic first to verify you're deleting the correct topic. Consider unsubscribing
    /// consumers first to avoid application errors. Use list_subscriptions to check for active consumers.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn delete_topic(
        &self,
        Parameters(params): Parameters<tools::topics::DeleteTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::delete_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// List all active subscriptions on a topic.
    ///
    /// Returns subscription names for all consumers currently subscribed to the topic.
    /// Subscriptions represent consumer groups with independent message cursors.
    ///
    /// Use this before deleting a topic to identify active consumers, or when troubleshooting
    /// consumer lag issues.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn list_subscriptions(
        &self,
        Parameters(params): Parameters<tools::topics::ListSubscriptionsParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::list_subscriptions(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Delete a subscription from a topic.
    ///
    /// Side effects: Removes the subscription and its cursor position. Consumers using this
    /// subscription will be disconnected and unable to reconnect with the same subscription name.
    ///
    /// Use this to clean up abandoned subscriptions or reset consumer position (delete and recreate).
    /// Use list_subscriptions first to verify the subscription exists.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn unsubscribe(
        &self,
        Parameters(params): Parameters<tools::topics::UnsubscribeParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::unsubscribe(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Unload a topic from its current broker for reassignment.
    ///
    /// Side effects: Topic is unloaded and will be reassigned to a different broker automatically
    /// by the load manager. Brief disruption to producers/consumers during reassignment.
    ///
    /// Use this for load balancing, broker maintenance, or troubleshooting broker-specific issues.
    /// The topic remains available but may experience a few seconds of unavailability during transfer.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn unload_topic(
        &self,
        Parameters(params): Parameters<tools::topics::UnloadTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::unload_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Move a topic to a chosen broker.
    ///
    /// Side effects: the clients of the topic reconnect, a short interruption. A reliable
    /// topic on local storage is refused, because its stored messages would stay behind.
    ///
    /// Use trigger_rebalance to even out the whole cluster, and unload_topic when any other
    /// broker is fine. In mode "auto" the cluster may move the topic again later: pin it
    /// with cluster_configure_load_manager.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn move_topic(
        &self,
        Parameters(params): Parameters<tools::topics::MoveTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::move_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Configure schema validation for a topic.
    ///
    /// Side effects: Associates a schema subject with the topic and sets validation policy.
    /// Producers must publish messages matching the schema when validation is enforced.
    ///
    /// The schema subject must already exist in the schema registry (use register_schema first).
    /// Validation policies: "none" (no validation), "warn" (log violations), "enforce" (reject invalid messages).
    /// Payload validation performs deep field-level checks beyond schema structure validation.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn configure_topic_schema(
        &self,
        Parameters(params): Parameters<tools::topics::ConfigureTopicSchemaParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::configure_topic_schema(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Update the schema validation policy for a topic.
    ///
    /// Side effects: Changes how strictly the broker validates messages against the configured schema.
    /// Existing messages are not re-validated, only new incoming messages.
    ///
    /// Use this to gradually enforce schema validation (none → warn → enforce) without disrupting producers.
    /// The topic must already have a schema configured (use configure_topic_schema first).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn set_topic_validation_policy(
        &self,
        Parameters(params): Parameters<tools::topics::SetValidationPolicyParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::set_validation_policy(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get the current schema validation configuration for a topic.
    ///
    /// Returns schema subject, validation policy (none/warn/enforce), payload validation status,
    /// and cached schema ID if present.
    ///
    /// Use this to verify schema configuration before publishing messages or troubleshooting
    /// validation errors. Returns empty if no schema is configured.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_topic_schema_config(
        &self,
        Parameters(params): Parameters<tools::topics::GetSchemaConfigParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::get_topic_schema_config(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Peek raw messages from a topic without consuming them (requires ReadPayload permission).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn peek_messages(
        &self,
        Parameters(params): Parameters<tools::topics::PeekMessagesParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::peek_messages(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Diagnose why a subscription is stalled or building backlog.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn explain_consumer_stall(
        &self,
        Parameters(params): Parameters<tools::topics::ExplainConsumerStallParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::explain_consumer_stall(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Sample recent JSON messages from a topic and infer a Draft-07 JSON Schema (requires ReadPayload).
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn infer_topic_schema(
        &self,
        Parameters(params): Parameters<tools::topics::InferTopicSchemaParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::infer_topic_schema(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Zero-copy branch a source topic into a new target topic at an optional offset or timestamp.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn branch_topic(
        &self,
        Parameters(params): Parameters<tools::topics::BranchTopicParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::branch_topic(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Seek a subscription cursor to a specific offset or timestamp (requires confirm_destructive=true).
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn seek_subscription(
        &self,
        Parameters(params): Parameters<tools::topics::SeekSubscriptionParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::seek_subscription(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Republish matching messages from a dead-letter topic back to its source topic (requires confirm_destructive=true).
    ///
    /// All active subscriptions on the source topic will receive replayed messages.
    /// Shared DLQs are filtered by `x-original-subscription` (and `x-original-topic`).
    /// Original DLQ entries remain readable; use `start_offset = last_replayed_offset + 1`
    /// on subsequent runs to avoid replaying duplicates. Pass `dry_run = true` first to
    /// list the DLQ offsets a replay would copy: a dry run publishes nothing and needs no
    /// confirmation.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = true,
        idempotent_hint = false,
        open_world_hint = false
    ))]
    async fn replay_dlq(
        &self,
        Parameters(params): Parameters<tools::topics::ReplayDlqParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::replay_dlq(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Set the failure policy for a topic subscription.
    ///
    /// Side effects: Configures how the broker handles failed message deliveries for a
    /// specific subscription. Controls redelivery attempts, backoff delays, and what
    /// happens to poison (unprocessable) messages.
    ///
    /// Use list_subscriptions first to discover subscription names. The dead_letter_topic
    /// must exist if using the "dead_letter" poison policy.
    #[tool(annotations(
        read_only_hint = false,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn set_subscription_failure_policy(
        &self,
        Parameters(params): Parameters<tools::topics::SetFailurePolicyParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::set_subscription_failure_policy(&self.client, params).await;
        Ok(Self::tool_result(output))
    }

    /// Get the current failure policy for a topic subscription.
    ///
    /// Returns the configured redelivery count, ack timeout, backoff strategy, delays,
    /// poison policy, and dead letter topic (if any).
    ///
    /// Use this to inspect subscription failure handling before modifying it with
    /// set_subscription_failure_policy.
    #[tool(annotations(
        read_only_hint = true,
        destructive_hint = false,
        idempotent_hint = true,
        open_world_hint = false
    ))]
    async fn get_subscription_failure_policy(
        &self,
        Parameters(params): Parameters<tools::topics::GetFailurePolicyParams>,
    ) -> Result<CallToolResult, McpError> {
        let output = tools::topics::get_subscription_failure_policy(&self.client, params).await;
        Ok(Self::tool_result(output))
    }
}
