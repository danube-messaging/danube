//! Cluster admin gRPC service (`ClusterAdmin`).
//!
//! The trait impl below is the index of the service: each handler calls a function
//! in a submodule grouped by job.
//!
//! - `nodes`: cluster status, add, promote, remove and join a node
//! - `storage`: shared storage, object store, write buffer, WAL retention
//! - `load_manager`: assignment and rebalancing settings
//! - `apply`: plan and apply a desired-state manifest
//! - `export`: export the configuration as a recovery file, secret redaction
//! - `lakehouse`: cluster-managed lakehouse export (ADR 0013)

mod apply;
mod export;
mod lakehouse;
mod load_manager;
mod nodes;
mod storage;

use crate::admin::DanubeAdminImpl;
use danube_core::admin_proto::{
    cluster_admin_server::ClusterAdmin, AddNodeRequest, AddNodeResponse, ClusterStatusResponse,
    ClusterStorageStatusResponse, ConfigureClusterStorageRequest, ConfigureClusterStorageResponse,
    ConfigureLoadManagerRequest, ConfigureLoadManagerResponse, ConfigureObjectStoreRequest,
    ConfigureObjectStoreResponse, ConfigureWalRetentionRequest, ConfigureWalRetentionResponse,
    ConfigureWriteBufferRequest, ConfigureWriteBufferResponse, DesiredStateApplyResponse,
    DesiredStatePlanResponse, DesiredStateRequest, Empty, ExportClusterConfigRequest,
    ExportClusterConfigResponse, JoinClusterRequest, JoinClusterResponse, LakehouseConfigResponse,
    LakehouseStatusRequest, LakehouseStatusResponse, ObjectStoreConfigResponse, PromoteNodeRequest,
    PromoteNodeResponse, RemoveNodeRequest, RemoveNodeResponse, UpdateLakehouseConfigRequest,
};
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl ClusterAdmin for DanubeAdminImpl {
    async fn cluster_status(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ClusterStatusResponse>, Status> {
        nodes::cluster_status(self, request).await
    }

    async fn add_node(
        &self,
        request: Request<AddNodeRequest>,
    ) -> Result<Response<AddNodeResponse>, Status> {
        nodes::add_node(self, request).await
    }

    async fn promote_node(
        &self,
        request: Request<PromoteNodeRequest>,
    ) -> Result<Response<PromoteNodeResponse>, Status> {
        nodes::promote_node(self, request).await
    }

    async fn remove_node(
        &self,
        request: Request<RemoveNodeRequest>,
    ) -> Result<Response<RemoveNodeResponse>, Status> {
        nodes::remove_node(self, request).await
    }

    async fn configure_object_store(
        &self,
        request: Request<ConfigureObjectStoreRequest>,
    ) -> Result<Response<ConfigureObjectStoreResponse>, Status> {
        storage::configure_object_store(self, request).await
    }

    async fn get_object_store_config(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ObjectStoreConfigResponse>, Status> {
        storage::get_object_store_config(self, request).await
    }

    async fn plan_desired_state(
        &self,
        request: Request<DesiredStateRequest>,
    ) -> Result<Response<DesiredStatePlanResponse>, Status> {
        apply::plan_desired_state(self, request).await
    }

    async fn apply_desired_state(
        &self,
        request: Request<DesiredStateRequest>,
    ) -> Result<Response<DesiredStateApplyResponse>, Status> {
        apply::apply_desired_state(self, request).await
    }

    async fn join_cluster(
        &self,
        request: Request<JoinClusterRequest>,
    ) -> Result<Response<JoinClusterResponse>, Status> {
        nodes::join_cluster(self, request).await
    }

    async fn configure_cluster_storage(
        &self,
        request: Request<ConfigureClusterStorageRequest>,
    ) -> Result<Response<ConfigureClusterStorageResponse>, Status> {
        storage::configure_cluster_storage(self, request).await
    }

    async fn get_cluster_storage_status(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ClusterStorageStatusResponse>, Status> {
        storage::get_cluster_storage_status(self, request).await
    }

    async fn configure_write_buffer(
        &self,
        request: Request<ConfigureWriteBufferRequest>,
    ) -> Result<Response<ConfigureWriteBufferResponse>, Status> {
        storage::configure_write_buffer(self, request).await
    }

    async fn configure_wal_retention(
        &self,
        request: Request<ConfigureWalRetentionRequest>,
    ) -> Result<Response<ConfigureWalRetentionResponse>, Status> {
        storage::configure_wal_retention(self, request).await
    }

    async fn get_lakehouse_config(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<LakehouseConfigResponse>, Status> {
        lakehouse::get_lakehouse_config(self, request).await
    }

    async fn update_lakehouse_config(
        &self,
        request: Request<UpdateLakehouseConfigRequest>,
    ) -> Result<Response<LakehouseConfigResponse>, Status> {
        lakehouse::update_lakehouse_config(self, request).await
    }

    async fn get_lakehouse_status(
        &self,
        request: Request<LakehouseStatusRequest>,
    ) -> Result<Response<LakehouseStatusResponse>, Status> {
        lakehouse::get_lakehouse_status(self, request).await
    }

    async fn configure_load_manager(
        &self,
        request: Request<ConfigureLoadManagerRequest>,
    ) -> Result<Response<ConfigureLoadManagerResponse>, Status> {
        load_manager::configure_load_manager(self, request).await
    }

    async fn export_cluster_config(
        &self,
        request: Request<ExportClusterConfigRequest>,
    ) -> Result<Response<ExportClusterConfigResponse>, Status> {
        export::export_cluster_config(self, request).await
    }
}
