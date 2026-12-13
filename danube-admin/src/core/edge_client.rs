//! `EdgeAdmin` calls: the edge fleet (`danube edge ...`, MCP edge tools).

use anyhow::Result;
use danube_core::admin_proto as admin;
use danube_core::admin_proto::edge_admin_client::EdgeAdminClient;

use super::AdminGrpcClient;

impl AdminGrpcClient {
    pub async fn list_edges(&self) -> Result<admin::EdgeListResponse> {
        let mut client =
            EdgeAdminClient::with_interceptor(self.channel.clone(), self.auth_interceptor());
        let fut = async move { client.list_edges(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_edge_status(&self, name: &str) -> Result<admin::EdgeStatusResponse> {
        let mut client =
            EdgeAdminClient::with_interceptor(self.channel.clone(), self.auth_interceptor());
        let req = admin::EdgeRequest {
            name: name.to_string(),
        };
        let fut = async move { client.get_edge_status(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn remove_edge(&self, name: &str, force: bool) -> Result<admin::RemoveEdgeResponse> {
        let mut client =
            EdgeAdminClient::with_interceptor(self.channel.clone(), self.auth_interceptor());
        let req = admin::RemoveEdgeRequest {
            name: name.to_string(),
            force,
        };
        let fut = async move { client.remove_edge(req).await };
        self.execute_with_timeout(fut).await
    }
}
