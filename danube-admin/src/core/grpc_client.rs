use anyhow::{anyhow, Result};
use danube_core::admin_proto as admin;
use danube_core::proto::danube_schema;
use std::time::Duration;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{metadata::MetadataValue, Request, Status};

use super::config::GrpcClientConfig;

/// Adds the admin token, if any, as a bearer `authorization` header.
#[derive(Clone)]
pub(super) struct BearerToken(Option<String>);

impl tonic::service::Interceptor for BearerToken {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(token) = self.0.as_deref() {
            let value = MetadataValue::try_from(format!("Bearer {}", token))
                .map_err(|_| Status::unauthenticated("Invalid admin token"))?;
            request.metadata_mut().insert("authorization", value);
        }
        Ok(request)
    }
}

type BrokerAdminClient = admin::broker_admin_client::BrokerAdminClient<
    tonic::service::interceptor::InterceptedService<Channel, BearerToken>,
>;
type ClusterAdminClient = admin::cluster_admin_client::ClusterAdminClient<
    tonic::service::interceptor::InterceptedService<Channel, BearerToken>,
>;
type TopicAdminClient = admin::topic_admin_client::TopicAdminClient<
    tonic::service::interceptor::InterceptedService<Channel, BearerToken>,
>;

/// The admin endpoint to ask instead, from a broker's refusal to answer for the owner of
/// a topic or for the cluster leader.
fn serving_admin_endpoint(status: &Status) -> Option<String> {
    if status.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    status
        .metadata()
        .get(admin::OWNER_ADMIN_ADDR_METADATA)?
        .to_str()
        .ok()
        .map(str::to_string)
}

/// Unified gRPC client for Danube admin operations
/// Shared by the `danube` CLI, `danube console` and `danube mcp`.
#[derive(Clone)]
pub struct AdminGrpcClient {
    pub(super) channel: Channel,
    timeout: Duration,
    token: Option<String>,
    /// Effective connection settings, reused to reach other brokers with the
    /// same credentials and TLS material (see [`Self::config_for_endpoint`]).
    config: GrpcClientConfig,
}

impl AdminGrpcClient {
    /// Connect to a Danube broker using the provided configuration
    pub async fn connect(config: GrpcClientConfig) -> Result<Self> {
        let token = config.token.clone();
        let mut effective = config.clone();

        // Accept either full URL (http/https) or host:port; default to http if no scheme
        let mut endpoint_url =
            if config.endpoint.starts_with("http://") || config.endpoint.starts_with("https://") {
                config.endpoint.clone()
            } else {
                format!("http://{}", config.endpoint)
            };

        // TLS enablement: explicit enable_tls, otherwise inferred from an https scheme
        let enable_tls = config
            .enable_tls
            .unwrap_or_else(|| endpoint_url.starts_with("https://"));

        effective.enable_tls = Some(enable_tls);

        if enable_tls && endpoint_url.starts_with("http://") {
            endpoint_url = endpoint_url.replacen("http://", "https://", 1);
        }

        let mut endpoint = Endpoint::from_shared(endpoint_url.clone())?.tcp_nodelay(true);

        if enable_tls {
            let domain = config.domain.unwrap_or_else(|| "localhost".to_string());

            let mut tls = ClientTlsConfig::new().domain_name(domain);

            // Optional Root CA
            if let Some(ca_path) = config.ca_path {
                let ca_pem = tokio::fs::read(ca_path).await?;
                let ca = Certificate::from_pem(ca_pem);
                tls = tls.ca_certificate(ca);
            }

            // Optional client identity (mTLS)
            if let (Some(cert_path), Some(key_path)) = (config.cert_path, config.key_path) {
                let cert = tokio::fs::read(cert_path).await?;
                let key = tokio::fs::read(key_path).await?;
                let identity = Identity::from_pem(cert, key);
                tls = tls.identity(identity);
            }

            endpoint = endpoint.tls_config(tls)?;
        }

        let channel = endpoint.connect().await?;
        Ok(Self {
            channel,
            timeout: Duration::from_millis(config.request_timeout_ms),
            token,
            config: effective,
        })
    }

    #[cfg(test)]
    pub(crate) fn connect_lazy(endpoint: &str) -> Self {
        let config = GrpcClientConfig {
            endpoint: endpoint.to_string(),
            ..Default::default()
        };
        let channel = Endpoint::from_shared(endpoint.to_string())
            .expect("valid test endpoint")
            .connect_lazy();
        Self {
            channel,
            timeout: Duration::from_millis(config.request_timeout_ms),
            token: None,
            config,
        }
    }

    pub fn token(&self) -> Option<String> {
        self.token.clone()
    }

    /// Connection settings for another broker (e.g. the Raft leader or a node
    /// being added), inheriting this client's token and TLS configuration.
    pub fn config_for_endpoint(&self, endpoint: String) -> GrpcClientConfig {
        GrpcClientConfig {
            endpoint,
            ..self.config.clone()
        }
    }

    pub(super) fn auth_interceptor(&self) -> BearerToken {
        BearerToken(self.token.clone())
    }

    fn topic_admin(&self) -> TopicAdminClient {
        admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        )
    }

    fn cluster_admin(&self) -> ClusterAdminClient {
        admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        )
    }

    fn broker_admin(&self) -> BrokerAdminClient {
        admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        )
    }

    /// Run a request that only one broker can answer: the owner of a topic, or the
    /// cluster leader. Another broker refuses and names the right admin endpoint, and
    /// the request is sent once more, to that endpoint.
    async fn on_serving_broker<Req, T, F, Fut>(&self, req: Req, call: F) -> Result<T>
    where
        Req: Clone,
        F: Fn(&AdminGrpcClient, Req) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let status = match tokio::time::timeout(self.timeout, call(self, req.clone())).await {
            Err(_) => return Err(anyhow!("request timeout")),
            Ok(Ok(resp)) => return Ok(resp.into_inner()),
            Ok(Err(status)) => status,
        };
        let Some(endpoint) = serving_admin_endpoint(&status) else {
            return Err(anyhow!("gRPC error: {}", status));
        };
        let serving_client = AdminGrpcClient::connect(self.config_for_endpoint(endpoint.clone()))
            .await
            .map_err(|e| anyhow!("{} (connecting to {endpoint}: {e})", status.message()))?;
        serving_client
            .execute_with_timeout(call(&serving_client, req))
            .await
    }

    /// Helper: Execute request with timeout
    pub(super) async fn execute_with_timeout<F, T>(&self, fut: F) -> Result<T>
    where
        F: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        match tokio::time::timeout(self.timeout, fut).await {
            Err(_) => Err(anyhow!("request timeout")),
            Ok(Err(status)) => Err(anyhow!("gRPC error: {}", status)),
            Ok(Ok(resp)) => Ok(resp.into_inner()),
        }
    }

    // ===== BROKER ADMIN METHODS =====

    pub async fn list_brokers(&self) -> Result<admin::BrokerListResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_brokers(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_leader(&self) -> Result<admin::BrokerResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_leader_broker(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn unload_broker(
        &self,
        req: admin::UnloadBrokerRequest,
    ) -> Result<admin::UnloadBrokerResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.unload_broker(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn activate_broker(
        &self,
        req: admin::ActivateBrokerRequest,
    ) -> Result<admin::ActivateBrokerResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.activate_broker(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_cluster_balance(
        &self,
        req: admin::ClusterBalanceRequest,
    ) -> Result<admin::ClusterBalanceResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.broker_admin();
            async move { client.get_cluster_balance(req).await }
        })
        .await
    }

    pub async fn trigger_rebalance(
        &self,
        req: admin::RebalanceRequest,
    ) -> Result<admin::RebalanceResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.broker_admin();
            async move { client.trigger_rebalance(req).await }
        })
        .await
    }

    pub async fn rebalance_status(&self) -> Result<admin::RebalanceStatusResponse> {
        self.on_serving_broker(admin::RebalanceStatusRequest {}, |admin, req| {
            let mut client = admin.broker_admin();
            async move { client.get_rebalance_status(req).await }
        })
        .await
    }

    pub async fn cancel_rebalance(&self) -> Result<admin::CancelRebalanceResponse> {
        self.on_serving_broker(admin::CancelRebalanceRequest {}, |admin, req| {
            let mut client = admin.broker_admin();
            async move { client.cancel_rebalance(req).await }
        })
        .await
    }

    // ===== CLUSTER ADMIN METHODS =====

    pub async fn cluster_status(&self) -> Result<admin::ClusterStatusResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.cluster_status(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn add_node(&self, req: admin::AddNodeRequest) -> Result<admin::AddNodeResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.cluster_admin();
            async move { client.add_node(req).await }
        })
        .await
    }

    pub async fn promote_node(
        &self,
        req: admin::PromoteNodeRequest,
    ) -> Result<admin::PromoteNodeResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.cluster_admin();
            async move { client.promote_node(req).await }
        })
        .await
    }

    pub async fn remove_node(
        &self,
        req: admin::RemoveNodeRequest,
    ) -> Result<admin::RemoveNodeResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.cluster_admin();
            async move { client.remove_node(req).await }
        })
        .await
    }

    pub async fn join_cluster(
        &self,
        req: admin::JoinClusterRequest,
    ) -> Result<admin::JoinClusterResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.join_cluster(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_object_store(
        &self,
        req: admin::ConfigureObjectStoreRequest,
    ) -> Result<admin::ConfigureObjectStoreResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.configure_object_store(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_object_store_config(&self) -> Result<admin::ObjectStoreConfigResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_object_store_config(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn plan_desired_state(
        &self,
        req: admin::DesiredStateRequest,
    ) -> Result<admin::DesiredStatePlanResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.plan_desired_state(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn apply_desired_state(
        &self,
        req: admin::DesiredStateRequest,
    ) -> Result<admin::DesiredStateApplyResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.apply_desired_state(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_cluster_storage(
        &self,
        req: admin::ConfigureClusterStorageRequest,
    ) -> Result<admin::ConfigureClusterStorageResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.configure_cluster_storage(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_cluster_storage_status(&self) -> Result<admin::ClusterStorageStatusResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_cluster_storage_status(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_write_buffer(
        &self,
        req: admin::ConfigureWriteBufferRequest,
    ) -> Result<admin::ConfigureWriteBufferResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.configure_write_buffer(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_wal_retention(
        &self,
        req: admin::ConfigureWalRetentionRequest,
    ) -> Result<admin::ConfigureWalRetentionResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.configure_wal_retention(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_load_manager(
        &self,
        req: admin::ConfigureLoadManagerRequest,
    ) -> Result<admin::ConfigureLoadManagerResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.configure_load_manager(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_lakehouse_config(&self) -> Result<admin::LakehouseConfigResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_lakehouse_config(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn update_lakehouse_config(
        &self,
        req: admin::UpdateLakehouseConfigRequest,
    ) -> Result<admin::LakehouseConfigResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.update_lakehouse_config(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_lakehouse_status(
        &self,
        req: admin::LakehouseStatusRequest,
    ) -> Result<admin::LakehouseStatusResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_lakehouse_status(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn export_cluster_config(
        &self,
        req: admin::ExportClusterConfigRequest,
    ) -> Result<admin::ExportClusterConfigResponse> {
        let mut client = admin::cluster_admin_client::ClusterAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.export_cluster_config(req).await };
        self.execute_with_timeout(fut).await
    }

    // ===== NAMESPACE ADMIN METHODS =====

    pub async fn list_namespaces(&self) -> Result<admin::NamespaceListResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_namespaces(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn create_namespace(
        &self,
        req: admin::NamespaceRequest,
    ) -> Result<admin::NamespaceResponse> {
        let mut client = admin::namespace_admin_client::NamespaceAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.create_namespace(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_namespace(
        &self,
        req: admin::NamespaceRequest,
    ) -> Result<admin::NamespaceResponse> {
        let mut client = admin::namespace_admin_client::NamespaceAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.delete_namespace(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_namespace_policies(
        &self,
        req: admin::NamespaceRequest,
    ) -> Result<admin::PolicyResponse> {
        let mut client = admin::namespace_admin_client::NamespaceAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_namespace_policies(req).await };
        self.execute_with_timeout(fut).await
    }

    // ===== TOPIC ADMIN METHODS =====

    pub async fn list_namespace_topics(
        &self,
        req: admin::NamespaceRequest,
    ) -> Result<admin::TopicInfoListResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_namespace_topics(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_broker_topics(
        &self,
        req: admin::BrokerRequest,
    ) -> Result<admin::TopicInfoListResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_broker_topics(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn create_topic(&self, req: admin::NewTopicRequest) -> Result<admin::TopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.create_topic(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn create_partitioned_topic(
        &self,
        req: admin::PartitionedTopicRequest,
    ) -> Result<admin::TopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.create_partitioned_topic(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_topic(&self, req: admin::TopicRequest) -> Result<admin::TopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.delete_topic(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn unload_topic(&self, req: admin::TopicRequest) -> Result<admin::TopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.unload_topic(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn move_topic(
        &self,
        req: admin::MoveTopicRequest,
    ) -> Result<admin::MoveTopicResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.move_topic(req).await }
        })
        .await
    }

    pub async fn update_topic_storage_mode(
        &self,
        req: admin::UpdateTopicStorageModeRequest,
    ) -> Result<admin::TopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.update_topic_storage_mode(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn describe_topic(
        &self,
        req: admin::DescribeTopicRequest,
    ) -> Result<admin::DescribeTopicResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.describe_topic(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_subscriptions(
        &self,
        req: admin::TopicRequest,
    ) -> Result<admin::SubscriptionListResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_subscriptions(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn unsubscribe(
        &self,
        req: admin::SubscriptionRequest,
    ) -> Result<admin::SubscriptionResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.unsubscribe(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn set_subscription_failure_policy(
        &self,
        req: admin::SetSubscriptionFailurePolicyRequest,
    ) -> Result<admin::SubscriptionResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.set_subscription_failure_policy(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_subscription_failure_policy(
        &self,
        req: admin::GetSubscriptionFailurePolicyRequest,
    ) -> Result<admin::GetSubscriptionFailurePolicyResponse> {
        let mut client = admin::topic_admin_client::TopicAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_subscription_failure_policy(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn peek_messages(
        &self,
        req: admin::PeekMessagesRequest,
    ) -> Result<admin::PeekMessagesResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.peek_messages(req).await }
        })
        .await
    }

    pub async fn get_topic_time_range(
        &self,
        req: admin::TopicRequest,
    ) -> Result<admin::GetTopicTimeRangeResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.get_topic_time_range(req).await }
        })
        .await
    }

    pub async fn sample_topic_json(
        &self,
        req: admin::SampleTopicJsonRequest,
    ) -> Result<admin::SampleTopicJsonResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.sample_topic_json(req).await }
        })
        .await
    }

    pub async fn explain_consumer_stall(
        &self,
        req: admin::ExplainConsumerStallRequest,
    ) -> Result<admin::ExplainConsumerStallResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.explain_consumer_stall(req).await }
        })
        .await
    }

    pub async fn infer_topic_schema(
        &self,
        req: admin::InferTopicSchemaRequest,
    ) -> Result<admin::InferTopicSchemaResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.infer_topic_schema(req).await }
        })
        .await
    }

    pub async fn branch_topic(
        &self,
        req: admin::BranchTopicRequest,
    ) -> Result<admin::BranchTopicResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.branch_topic(req).await }
        })
        .await
    }

    pub async fn seek_subscription(
        &self,
        req: admin::SeekSubscriptionRequest,
    ) -> Result<admin::SeekSubscriptionResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.seek_subscription(req).await }
        })
        .await
    }

    pub async fn replay_dlq(
        &self,
        req: admin::ReplayDlqRequest,
    ) -> Result<admin::ReplayDlqResponse> {
        self.on_serving_broker(req, |admin, req| {
            let mut client = admin.topic_admin();
            async move { client.replay_dlq(req).await }
        })
        .await
    }

    // ===== SCHEMA REGISTRY METHODS =====

    pub async fn list_subjects(
        &self,
        req: danube_schema::ListSubjectsRequest,
    ) -> Result<danube_schema::ListSubjectsResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.list_subjects(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn register_schema(
        &self,
        req: danube_schema::RegisterSchemaRequest,
    ) -> Result<danube_schema::RegisterSchemaResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.register_schema(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_schema(
        &self,
        req: danube_schema::GetSchemaRequest,
    ) -> Result<danube_schema::GetSchemaResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.get_schema(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_latest_schema(
        &self,
        req: danube_schema::GetLatestSchemaRequest,
    ) -> Result<danube_schema::GetSchemaResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.get_latest_schema(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_versions(
        &self,
        req: danube_schema::ListVersionsRequest,
    ) -> Result<danube_schema::ListVersionsResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.list_versions(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn check_compatibility(
        &self,
        req: danube_schema::CheckCompatibilityRequest,
    ) -> Result<danube_schema::CheckCompatibilityResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.check_compatibility(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn set_compatibility_mode(
        &self,
        req: danube_schema::SetCompatibilityModeRequest,
    ) -> Result<danube_schema::SetCompatibilityModeResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.set_compatibility_mode(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_schema_version(
        &self,
        req: danube_schema::DeleteSchemaVersionRequest,
    ) -> Result<danube_schema::DeleteSchemaVersionResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.delete_schema_version(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_subject(
        &self,
        req: danube_schema::DeleteSubjectRequest,
    ) -> Result<danube_schema::DeleteSubjectResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.delete_subject(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn configure_topic_schema(
        &self,
        req: danube_schema::ConfigureTopicSchemaRequest,
    ) -> Result<danube_schema::ConfigureTopicSchemaResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.configure_topic_schema(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_topic_schema_config(
        &self,
        req: danube_schema::GetTopicSchemaConfigRequest,
    ) -> Result<danube_schema::GetTopicSchemaConfigResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.get_topic_schema_config(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn update_topic_validation_policy(
        &self,
        req: danube_schema::UpdateTopicValidationPolicyRequest,
    ) -> Result<danube_schema::UpdateTopicValidationPolicyResponse> {
        let mut client =
            danube_schema::schema_registry_client::SchemaRegistryClient::with_interceptor(
                self.channel.clone(),
                self.auth_interceptor(),
            );
        let fut = async move { client.update_topic_validation_policy(req).await };
        self.execute_with_timeout(fut).await
    }

    // ===== SECURITY ADMIN METHODS =====

    pub async fn issue_token(
        &self,
        req: admin::IssueTokenRequest,
    ) -> Result<admin::IssueTokenResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.issue_token(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn revoke_token(
        &self,
        req: admin::RevokeTokenRequest,
    ) -> Result<admin::RevokeTokenResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.revoke_token(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn create_role(
        &self,
        req: admin::CreateRoleRequest,
    ) -> Result<admin::CreateRoleResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.create_role(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_role(&self, req: admin::GetRoleRequest) -> Result<admin::GetRoleResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_role(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_roles(&self) -> Result<admin::ListRolesResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_roles(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_role(
        &self,
        req: admin::DeleteRoleRequest,
    ) -> Result<admin::DeleteRoleResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.delete_role(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn create_binding(
        &self,
        req: admin::CreateBindingRequest,
    ) -> Result<admin::CreateBindingResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.create_binding(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_binding(
        &self,
        req: admin::GetBindingRequest,
    ) -> Result<admin::GetBindingResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_binding(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_bindings(
        &self,
        req: admin::ListBindingsRequest,
    ) -> Result<admin::ListBindingsResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_bindings(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn list_all_bindings(&self) -> Result<admin::ListBindingsResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.list_all_bindings(admin::Empty {}).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn delete_binding(
        &self,
        req: admin::DeleteBindingRequest,
    ) -> Result<admin::DeleteBindingResponse> {
        let mut client = admin::security_admin_client::SecurityAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.delete_binding(req).await };
        self.execute_with_timeout(fut).await
    }

    // ---- Broker Telemetry & Logs ----

    pub async fn get_broker_logs(
        &self,
        req: admin::GetBrokerLogsRequest,
    ) -> Result<admin::GetBrokerLogsResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_broker_logs(req).await };
        self.execute_with_timeout(fut).await
    }

    pub async fn get_metrics_snapshot(
        &self,
        req: admin::GetMetricsSnapshotRequest,
    ) -> Result<admin::GetMetricsSnapshotResponse> {
        let mut client = admin::broker_admin_client::BrokerAdminClient::with_interceptor(
            self.channel.clone(),
            self.auth_interceptor(),
        );
        let fut = async move { client.get_metrics_snapshot(req).await };
        self.execute_with_timeout(fut).await
    }
}

#[cfg(test)]
mod tests {
    use super::serving_admin_endpoint;
    use danube_core::admin_proto::OWNER_ADMIN_ADDR_METADATA;
    use tonic::Status;

    fn with_owner(mut status: Status, endpoint: &str) -> Status {
        status
            .metadata_mut()
            .insert(OWNER_ADMIN_ADDR_METADATA, endpoint.parse().unwrap());
        status
    }

    #[test]
    fn owner_endpoint_comes_from_a_refusal_naming_the_owner() {
        let refused = with_owner(
            Status::failed_precondition("served by broker 7"),
            "http://10.0.0.7:6650",
        );
        assert_eq!(
            serving_admin_endpoint(&refused).as_deref(),
            Some("http://10.0.0.7:6650")
        );
    }

    #[test]
    fn other_errors_are_not_retried_on_another_broker() {
        assert_eq!(
            serving_admin_endpoint(&Status::failed_precondition("no owner key")),
            None
        );
        let not_found = with_owner(Status::not_found("x"), "http://10.0.0.7:6650");
        assert_eq!(serving_admin_endpoint(&not_found), None);
    }
}
