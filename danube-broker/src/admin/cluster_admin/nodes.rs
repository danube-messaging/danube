//! Raft membership handlers: cluster status, add, promote and remove a node,
//! and the join request a new node sends to the seeds.

use crate::admin::DanubeAdminImpl;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{
    AddNodeRequest, AddNodeResponse, ClusterStatusResponse, Empty, JoinClusterRequest,
    JoinClusterResponse, PromoteNodeRequest, PromoteNodeResponse, RemoveNodeRequest,
    RemoveNodeResponse,
};
use danube_raft::BasicNode;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

/// Return current Raft cluster state.
pub(super) async fn cluster_status(
    admin: &DanubeAdminImpl,
    request: Request<Empty>,
) -> Result<Response<ClusterStatusResponse>, Status> {
    let security_context = get_security_context(&request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("cluster operations not available in standalone/edge mode")
    })?;

    let metrics = cluster.raft.metrics().borrow().clone();

    let membership = metrics.membership_config.membership();
    let voters: Vec<u64> = membership
        .get_joint_config()
        .first()
        .map(|s| s.iter().copied().collect())
        .unwrap_or_default();

    let all_nodes: std::collections::BTreeSet<u64> =
        membership.nodes().map(|(id, _)| *id).collect();
    let voter_set: std::collections::BTreeSet<u64> = voters.iter().copied().collect();
    let learners: Vec<u64> = all_nodes.difference(&voter_set).copied().collect();

    let last_applied = metrics.last_applied.map(|lid| lid.index).unwrap_or(0);

    Ok(Response::new(ClusterStatusResponse {
        leader_id: metrics.current_leader.unwrap_or(0),
        current_term: metrics.current_term,
        last_applied,
        voters,
        learners,
        self_node_id: cluster.leadership.node_id(),
        raft_addr: cluster.raft_addr.to_string(),
    }))
}

/// Add a node as a Raft learner (non-voting).
pub(super) async fn add_node(
    admin: &DanubeAdminImpl,
    request: Request<AddNodeRequest>,
) -> Result<Response<AddNodeResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("cluster operations not available in standalone/edge mode")
    })?;

    if req.addr.is_empty() {
        return Err(Status::invalid_argument("addr is required"));
    }
    if req.node_id == 0 {
        return Err(Status::invalid_argument(
            "node_id is required (discovered from the target node's {data_dir}/node_id)",
        ));
    }

    info!(node_id = req.node_id, addr = %req.addr, "adding learner node");

    cluster
        .raft
        .add_learner(
            req.node_id,
            BasicNode {
                addr: req.addr.clone(),
            },
            true,
        )
        .await
        .map_err(|e| Status::internal(format!("failed to add learner: {}", e)))?;

    info!(node_id = req.node_id, "learner added successfully");

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "add_node",
        &req.node_id.to_string(),
        serde_json::json!({ "addr": req.addr }),
    )
    .await;

    Ok(Response::new(AddNodeResponse {
        success: true,
        node_id: req.node_id,
        message: format!("Node {} added as learner at {}", req.node_id, req.addr),
    }))
}

/// Promote a learner to a full voting member.
pub(super) async fn promote_node(
    admin: &DanubeAdminImpl,
    request: Request<PromoteNodeRequest>,
) -> Result<Response<PromoteNodeResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("cluster operations not available in standalone/edge mode")
    })?;

    if req.node_id == 0 {
        return Err(Status::invalid_argument("node_id is required"));
    }

    info!(node_id = req.node_id, "promoting learner to voter");

    // Get current voters and add the new one.
    let metrics = cluster.raft.metrics().borrow().clone();
    let mut voters: std::collections::BTreeSet<u64> = metrics
        .membership_config
        .membership()
        .get_joint_config()
        .first()
        .map(|s| s.clone())
        .unwrap_or_default();

    if voters.contains(&req.node_id) {
        return Ok(Response::new(PromoteNodeResponse {
            success: true,
            message: format!("Node {} is already a voter", req.node_id),
        }));
    }

    let target_cap = admin.target_voter_count(0).await;
    if voters.len() >= target_cap {
        return Err(Status::failed_precondition(format!(
            "voter cap ({}) reached; node {} will remain a non-voting broker",
            target_cap, req.node_id
        )));
    }

    voters.insert(req.node_id);

    cluster
        .raft
        .change_membership(voters, false)
        .await
        .map_err(|e| Status::internal(format!("failed to promote node: {}", e)))?;

    info!(node_id = req.node_id, "node promoted to voter");

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "promote_node",
        &req.node_id.to_string(),
        serde_json::json!({}),
    )
    .await;

    Ok(Response::new(PromoteNodeResponse {
        success: true,
        message: format!("Node {} promoted to voter", req.node_id),
    }))
}

/// Remove a node from the Raft cluster.
pub(super) async fn remove_node(
    admin: &DanubeAdminImpl,
    request: Request<RemoveNodeRequest>,
) -> Result<Response<RemoveNodeResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("cluster operations not available in standalone/edge mode")
    })?;

    if req.node_id == 0 {
        return Err(Status::invalid_argument("node_id is required"));
    }

    info!(node_id = req.node_id, "removing node from cluster");

    // Get current voters and remove the target.
    let metrics = cluster.raft.metrics().borrow().clone();
    let mut voters: std::collections::BTreeSet<u64> = metrics
        .membership_config
        .membership()
        .get_joint_config()
        .first()
        .map(|s| s.clone())
        .unwrap_or_default();

    if !voters.remove(&req.node_id) {
        warn!(
            node_id = req.node_id,
            "node is not a voter — may be a learner or unknown"
        );
    }

    if voters.is_empty() {
        return Err(Status::failed_precondition(
            "cannot remove the last voter from the cluster",
        ));
    }

    cluster
        .raft
        .change_membership(voters, false)
        .await
        .map_err(|e| Status::internal(format!("failed to remove node: {}", e)))?;

    info!(node_id = req.node_id, "node removed from cluster");
    crate::danube_service::storage_apply::forget_broker(&admin.resources.store, req.node_id).await;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "remove_node",
        &req.node_id.to_string(),
        serde_json::json!({}),
    )
    .await;

    Ok(Response::new(RemoveNodeResponse {
        success: true,
        message: format!("Node {} removed from cluster", req.node_id),
    }))
}

pub(super) async fn join_cluster(
    admin: &DanubeAdminImpl,
    request: Request<JoinClusterRequest>,
) -> Result<Response<JoinClusterResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let cluster = admin.cluster.as_ref().ok_or_else(|| {
        Status::unimplemented("cluster operations not available in standalone/edge mode")
    })?;

    if req.node_id == 0 || req.raft_addr.trim().is_empty() {
        return Err(Status::invalid_argument(
            "node_id and raft_addr are required",
        ));
    }

    let metrics = cluster.raft.metrics().borrow().clone();
    let mut voters: std::collections::BTreeSet<u64> = metrics
        .membership_config
        .membership()
        .get_joint_config()
        .first()
        .cloned()
        .unwrap_or_default();

    if voters.contains(&req.node_id) {
        return Ok(Response::new(JoinClusterResponse {
            success: true,
            promoted_to_voter: true,
            role: "voter".to_string(),
            message: format!("Node {} is already a voter", req.node_id),
        }));
    }

    cluster
        .raft
        .add_learner(
            req.node_id,
            BasicNode {
                addr: req.raft_addr.clone(),
            },
            true,
        )
        .await
        .map_err(|e| Status::internal(format!("failed to add learner {}: {}", req.node_id, e)))?;

    let target_cap = admin.target_voter_count(req.target_voter_count).await;
    if voters.len() < target_cap {
        voters.insert(req.node_id);
        cluster
            .raft
            .change_membership(voters, false)
            .await
            .map_err(|e| Status::internal(format!("failed to promote voter: {}", e)))?;
        let _ = crate::audit::record_audit_event(
            &admin.resources.store,
            security_context.principal.principal_name(),
            "join_cluster",
            &req.node_id.to_string(),
            serde_json::json!({ "raft_addr": req.raft_addr, "role": "voter" }),
        )
        .await;
        Ok(Response::new(JoinClusterResponse {
            success: true,
            promoted_to_voter: true,
            role: "voter".to_string(),
            message: format!(
                "Node {} joined as voter (voter cap={})",
                req.node_id, target_cap
            ),
        }))
    } else {
        let _ = crate::audit::record_audit_event(
            &admin.resources.store,
            security_context.principal.principal_name(),
            "join_cluster",
            &req.node_id.to_string(),
            serde_json::json!({ "raft_addr": req.raft_addr, "role": "learner" }),
        )
        .await;
        Ok(Response::new(JoinClusterResponse {
            success: true,
            promoted_to_voter: false,
            role: "learner".to_string(),
            message: format!(
                "Node {} joined as non-voting learner (voter cap {} reached)",
                req.node_id, target_cap
            ),
        }))
    }
}

impl DanubeAdminImpl {
    pub(super) async fn target_voter_count(&self, explicit: u32) -> usize {
        if explicit > 0 {
            return explicit as usize;
        }
        if let Ok(Some(val)) = danube_core::metadata::MetadataStore::get(
            &self.resources.store,
            "/cluster/config/target_voter_count",
            danube_core::metadata::MetaOptions::None,
        )
        .await
        {
            if let Some(n) = val.as_u64() {
                if n > 0 {
                    return n as usize;
                }
            }
        }
        5
    }
}
