//! `EdgeAdmin`: the edge fleet as the cluster sees it (`danube edge list |
//! status | remove`). Everything comes from the edge registry in Raft, so
//! any broker answers. Read-only except `RemoveEdge`, which forgets an edge
//! but never touches its cloud topics.

use danube_core::admin_proto::{
    edge_admin_server::EdgeAdmin, EdgeListResponse, EdgeRequest, EdgeStatusResponse, EdgeSummary,
    EdgeTopicStatus, Empty, RemoveEdgeRequest, RemoveEdgeResponse,
};
use tonic::{Request, Response, Status};
use tracing::{info, Level};

use crate::admin::DanubeAdminImpl;
use crate::edge_service::edge_registry::{
    now_secs, EdgeRegistry, EdgeState, EDGE_STALE_AFTER_SECS,
};
use crate::metadata_storage::MetadataStorage;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};

impl DanubeAdminImpl {
    fn edge_registry(&self) -> EdgeRegistry<MetadataStorage> {
        EdgeRegistry::new(self.resources.store.clone())
    }

    /// The edge fleet is cluster-wide: every RPC needs `ManageCluster`.
    async fn authorize_edge_admin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let context = get_security_context(request)?;
        enforce_authorization(
            &context,
            &Resource::Cluster,
            Permission::ManageCluster,
            &self.resources.security,
        )
        .await
    }

    async fn load_edge(&self, name: &str) -> Result<EdgeState, Status> {
        self.edge_registry()
            .load_edge_state(name)
            .await
            .map_err(|e| Status::internal(format!("failed to read edge '{name}': {e}")))?
            .ok_or_else(|| Status::not_found(format!("edge '{name}' is not registered")))
    }
}

fn summary(name: String, state: &EdgeState, now: u64) -> EdgeSummary {
    EdgeSummary {
        name,
        online: state.is_online(now),
        last_heartbeat: state.last_heartbeat,
        registered_at: state.registered_at,
        config_version: state.config_version,
        topic_count: state.topics.len() as u32,
    }
}

/// A running edge keeps heartbeating and registers again at its next
/// restart, so removing it is refused unless forced.
fn refuse_online(name: &str, state: &EdgeState, now: u64, force: bool) -> Result<(), Status> {
    if state.is_online(now) && !force {
        return Err(Status::failed_precondition(format!(
            "edge '{name}' is online (last heartbeat {}s ago): stop it first, or pass --force \
             (a running edge registers again when it restarts)",
            now.saturating_sub(state.last_heartbeat)
        )));
    }
    Ok(())
}

fn topic_statuses(state: &EdgeState) -> Vec<EdgeTopicStatus> {
    let mut topics: Vec<_> = state
        .topics
        .iter()
        .map(|(topic, t)| EdgeTopicStatus {
            topic: topic.clone(),
            schema_subject: t.schema_subject.clone(),
            schema_version: t.schema_version,
            schema_id: t.schema_id,
        })
        .collect();
    topics.sort_by(|a, b| a.topic.cmp(&b.topic));
    topics
}

#[tonic::async_trait]
impl EdgeAdmin for DanubeAdminImpl {
    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_edges(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<EdgeListResponse>, Status> {
        self.authorize_edge_admin(&request).await?;
        let edges = self
            .edge_registry()
            .list_edges()
            .await
            .map_err(|e| Status::internal(format!("failed to list edges: {e}")))?;
        let now = now_secs();
        Ok(Response::new(EdgeListResponse {
            edges: edges
                .into_iter()
                .map(|(name, state)| summary(name, &state, now))
                .collect(),
            stale_after_secs: EDGE_STALE_AFTER_SECS,
        }))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_edge_status(
        &self,
        request: Request<EdgeRequest>,
    ) -> Result<Response<EdgeStatusResponse>, Status> {
        self.authorize_edge_admin(&request).await?;
        let name = request.into_inner().name;
        let state = self.load_edge(&name).await?;
        Ok(Response::new(EdgeStatusResponse {
            topics: topic_statuses(&state),
            edge: Some(summary(name, &state, now_secs())),
            stale_after_secs: EDGE_STALE_AFTER_SECS,
        }))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn remove_edge(
        &self,
        request: Request<RemoveEdgeRequest>,
    ) -> Result<Response<RemoveEdgeResponse>, Status> {
        self.authorize_edge_admin(&request).await?;
        let req = request.into_inner();
        let state = self.load_edge(&req.name).await?;
        refuse_online(&req.name, &state, now_secs(), req.force)?;
        let removed = self
            .edge_registry()
            .remove_edge(&req.name)
            .await
            .map_err(|e| Status::internal(format!("failed to remove edge '{}': {e}", req.name)))?;
        info!(edge_name = %req.name, force = req.force, "edge removed by admin");
        Ok(Response::new(RemoveEdgeResponse { removed }))
    }
}

#[cfg(test)]
#[path = "edge_admin_test.rs"]
mod tests;
