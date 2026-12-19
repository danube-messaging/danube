//! Admin requests that read a topic's messages run on the broker that owns the topic.
//!
//! A topic has exactly one owning broker (ADR 0002), and with local storage only that
//! broker holds the messages. Another broker must not open its own, empty, copy of the
//! storage: it refuses with `FailedPrecondition` and names the owner's admin endpoint
//! in the [`OWNER_ADMIN_ADDR_METADATA`] response metadata, so admin clients can send
//! the request again to the owner.

use crate::admin::DanubeAdminImpl;
use crate::cli::up::BrokerMode;
use crate::topic::TopicStore;
use danube_core::admin_proto::OWNER_ADMIN_ADDR_METADATA;
use danube_core::message::StreamMessage;
use serde_json::{Map, Value};
use tonic::metadata::MetadataValue;
use tonic::Status;

impl DanubeAdminImpl {
    /// Ok when this broker serves `topic_name`, or when no other broker owns it
    /// (standalone, or a topic not assigned yet). Otherwise `FailedPrecondition`
    /// naming the owner.
    pub(super) async fn ensure_topic_served_here(&self, topic_name: &str) -> Result<(), Status> {
        if !matches!(self.broker_service.mode, BrokerMode::Cluster) {
            return Ok(());
        }
        let normalized = format!("/{}", topic_name.trim_start_matches('/'));
        let Some(owner) = self
            .resources
            .cluster
            .get_broker_for_topic(&normalized)
            .await
        else {
            return Ok(());
        };
        if owner == self.broker_service.broker_id.to_string() {
            return Ok(());
        }
        let endpoint = self
            .resources
            .cluster
            .get_broker_register_info(&owner)
            .await
            .and_then(|info| owner_admin_endpoint(&info));
        Err(served_elsewhere(&normalized, &owner, endpoint))
    }

    /// The message store of a topic this broker serves.
    pub(super) async fn resolve_topic_store(&self, topic_name: &str) -> Result<TopicStore, Status> {
        // Before the registry: a topic being deleted may still be loaded (see
        // `ensure_topic_exists`). Opening storage for a name creates it, so never do that
        // for a topic that does not exist either (danube#262).
        self.ensure_topic_exists(topic_name, false).await?;

        // Raft first: while a topic unloads after its ownership moved, the old owner
        // still has it in its registry and must not serve it.
        self.ensure_topic_served_here(topic_name).await?;

        let trimmed = topic_name.trim_start_matches('/');
        if let Some(topic) = self
            .broker_service
            .topic_registry
            .get_topic(topic_name)
            .or_else(|| self.broker_service.topic_registry.get_topic(trimmed))
        {
            if let Some(store) = topic.topic_store() {
                return Ok(store.clone());
            }
        }

        // Not loaded here, and no other broker owns it: standalone, or a topic waiting
        // for assignment. Its storage is this node's (or the shared tier).
        let normalized = format!("/{trimmed}");
        let storage = self
            .broker_service
            .storage_factory()
            .for_topic(&normalized)
            .await
            .map_err(|e| Status::not_found(format!("topic storage unavailable: {e}")))?;
        Ok(TopicStore::new(normalized, storage))
    }

    /// Publish a copy of a message to `topic` through the replicator, which follows
    /// the topic to its owner. When that fails and the topic is loaded here, append
    /// to its store directly. Used by DLQ replay and topic branching.
    pub(super) async fn publish_to_topic_owner(
        &self,
        topic: &str,
        message: StreamMessage,
    ) -> Result<(), Status> {
        let Err(err) = self
            .broker_service
            .replicator
            .publish_message_async(topic, message.clone())
            .await
        else {
            return Ok(());
        };
        let registry = &self.broker_service.topic_registry;
        let store = registry
            .get_topic(topic)
            .or_else(|| registry.get_topic(topic.trim_start_matches('/')))
            .and_then(|loaded| loaded.topic_store().cloned());
        match store {
            Some(store) => {
                store.store_message(message).await.map(|_| ()).map_err(|e| {
                    Status::internal(format!("failed storing message on {topic}: {e}"))
                })
            }
            None => Err(Status::internal(format!(
                "failed publishing to {topic}: {err}"
            ))),
        }
    }
}

/// The refusal sent by a broker that does not own `topic`.
fn served_elsewhere(topic: &str, owner: &str, endpoint: Option<String>) -> Status {
    let message = match &endpoint {
        Some(endpoint) => format!(
            "topic {topic} is served by broker {owner}: send the request to its admin endpoint {endpoint}"
        ),
        None => format!(
            "topic {topic} is served by broker {owner}, which has no registered admin endpoint"
        ),
    };
    let mut status = Status::failed_precondition(message);
    if let Some(value) = endpoint.and_then(|e| MetadataValue::try_from(e.as_str()).ok()) {
        status
            .metadata_mut()
            .insert(OWNER_ADMIN_ADDR_METADATA, value);
    }
    status
}

/// The admin endpoint a client can reach, from a broker's registration. A broker that
/// binds its admin port on all interfaces (`0.0.0.0`, `::`) registers that address:
/// use the host of its advertised `broker_url` instead.
fn owner_admin_endpoint(info: &Map<String, Value>) -> Option<String> {
    let admin = info.get("admin_addr")?.as_str()?;
    let (scheme, address) = admin.split_once("://").unwrap_or(("http", admin));
    let (host, port) = address.rsplit_once(':')?;
    if !matches!(host, "0.0.0.0" | "[::]" | "::") {
        return Some(format!("{scheme}://{host}:{port}"));
    }
    let broker_url = info.get("broker_url")?.as_str()?;
    let broker_address = broker_url
        .split_once("://")
        .map_or(broker_url, |(_, rest)| rest);
    let (broker_host, _) = broker_address.rsplit_once(':')?;
    Some(format!("{scheme}://{broker_host}:{port}"))
}

#[cfg(test)]
#[path = "topic_owner_test.rs"]
mod tests;
