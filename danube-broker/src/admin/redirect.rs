//! Requests that only one broker can answer: the owner of a topic, or the cluster leader.
//!
//! Any other broker refuses with `FailedPrecondition` and names the right admin endpoint
//! in the [`OWNER_ADMIN_ADDR_METADATA`] response metadata. Admin clients then send the
//! request once more, to that endpoint.

use std::time::Duration;

use danube_core::admin_proto::OWNER_ADMIN_ADDR_METADATA;
use serde_json::{Map, Value};
use tonic::metadata::MetadataValue;
use tonic::Status;

use super::{ClusterAdmin, DanubeAdminImpl};

const LEADER_CONFIRM_TIME_LIMIT: Duration = Duration::from_secs(5);

impl DanubeAdminImpl {
    /// The cluster services, when this broker is the leader. Another broker refuses and
    /// names the leader. `subject` is what was asked, for example `cluster balance`.
    ///
    /// Leadership is confirmed with a quorum, so the answer uses all committed metadata.
    pub(super) async fn ensure_leader(&self, subject: &str) -> Result<&ClusterAdmin, Status> {
        let cluster = self.cluster.as_ref().ok_or_else(|| {
            Status::unimplemented(format!(
                "{subject} is not available in standalone or edge mode"
            ))
        })?;
        if cluster.leadership.is_leader() {
            let confirmed = tokio::time::timeout(
                LEADER_CONFIRM_TIME_LIMIT,
                cluster.leadership.ensure_linearizable(),
            );
            if confirmed.await == Ok(true) {
                return Ok(cluster);
            }
        }
        match cluster.leadership.current_leader() {
            Some(leader) if leader != self.broker_service.broker_id => {
                Err(self.served_elsewhere(subject, &leader.to_string()).await)
            }
            _ => Err(Status::unavailable(format!(
                "{subject} needs the cluster leader, and none is confirmed right now. Try again."
            ))),
        }
    }

    /// The refusal that sends the client to `broker_id`.
    pub(super) async fn served_elsewhere(&self, subject: &str, broker_id: &str) -> Status {
        let endpoint = self
            .resources
            .cluster
            .get_broker_register_info(broker_id)
            .await
            .and_then(|info| reachable_admin_endpoint(&info));
        refusal(subject, broker_id, endpoint)
    }
}

fn refusal(subject: &str, broker_id: &str, endpoint: Option<String>) -> Status {
    let message = match &endpoint {
        Some(endpoint) => format!(
            "{subject} is served by broker {broker_id}: send the request to its admin endpoint {endpoint}"
        ),
        None => format!(
            "{subject} is served by broker {broker_id}, which has no registered admin endpoint"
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
fn reachable_admin_endpoint(info: &Map<String, Value>) -> Option<String> {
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
#[path = "redirect_test.rs"]
mod tests;
