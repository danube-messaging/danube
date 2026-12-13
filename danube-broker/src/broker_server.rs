mod consumer_handler;
mod discovery_handler;
mod health_check_handler;
mod producer_handler;
mod schema_registry_handler;
mod storage_handler;

pub(crate) use schema_registry_handler::SchemaRegistryService;

use crate::admin::DanubeAdminImpl;
use crate::broker_service::BrokerService;
use crate::security::authn::authenticate_request;
use crate::security::config::{AuthConfig, AuthMode};
use danube_core::edge_proto::edge_replicator_service_server::EdgeReplicatorServiceServer;
use danube_core::proto::{
    consumer_service_server::ConsumerServiceServer,
    danube_schema::schema_registry_server::SchemaRegistryServer, discovery_server::DiscoveryServer,
    health_check_server::HealthCheckServer, producer_service_server::ProducerServiceServer,
    storage_service_server::StorageServiceServer,
};

use crate::edge_service::EdgeReplicatorServiceImpl;

use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Server;
use tonic::transport::{server::ServerTlsConfig, Identity};
use tracing::warn;

#[derive(Debug, Clone)]
pub(crate) struct DanubeServerImpl {
    service: Arc<BrokerService>,
    schema_registry: Arc<SchemaRegistryService>,
    broker_addr: SocketAddr,
    broker_url: String,
    connect_url: String,
    proxy_enabled: bool,
    auth: AuthConfig,
    /// Edge replicator service (only for Cluster/Standalone — edge brokers are the client).
    edge_service: Option<EdgeReplicatorServiceImpl>,
    /// Multiplexed admin services served on the single gRPC port.
    admin_impl: Option<DanubeAdminImpl>,
}

/// Error returned to Danube producers and consumers on an edge node.
pub(crate) const EDGE_NO_LOCAL_CLIENTS: &str =
    "edge nodes ingest MQTT only: publish over MQTT, and produce or consume on the Danube cluster";

impl DanubeServerImpl {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        service: Arc<BrokerService>,
        schema_registry: Arc<SchemaRegistryService>,
        broker_addr: SocketAddr,
        broker_url: String,
        connect_url: String,
        proxy_enabled: bool,
        auth: AuthConfig,
        edge_service: Option<EdgeReplicatorServiceImpl>,
        admin_impl: Option<DanubeAdminImpl>,
    ) -> Self {
        DanubeServerImpl {
            service,
            schema_registry,
            broker_addr,
            broker_url,
            connect_url,
            proxy_enabled,
            auth,
            edge_service,
            admin_impl,
        }
    }

    pub(crate) async fn start(&self, ready_tx: oneshot::Sender<()>) -> JoinHandle<()> {
        let socket_addr = self.broker_addr.clone();
        let mut server_builder = Server::builder();

        if self.auth.mode == AuthMode::Tls {
            server_builder = self.configure_tls(server_builder).await;
        }

        let producer_service = ProducerServiceServer::new(self.clone());
        let consumer_service = ConsumerServiceServer::new(self.clone());
        let discovery_service = DiscoveryServer::new(self.clone());
        let health_check_service = HealthCheckServer::new(self.clone());

        let schema_registry_service =
            SchemaRegistryServer::new((*self.schema_registry.as_ref()).clone());

        // Always attach the auth interceptor. When mode=none it creates Anonymous
        // contexts that the authorization engine allows unconditionally.
        // The JWT validation cache avoids HMAC re-computation on hot paths.
        let auth = self.auth.clone();
        let jwt_cache = crate::security::authn::JwtValidationCache::with_revoked(
            self.service.resources.security.revoked_subjects(),
        );
        let interceptor = move |request| authenticate_request(request, &auth, &jwt_cache);

        // Edge nodes ingest MQTT only (ADR 0012): every producer, consumer and
        // discovery (topic lookup / partitions, which only route those) RPC is
        // refused here, so no handler can be missed. Health, schema and admin
        // stay available.
        let edge_node = self.service.is_edge_node();
        let data_interceptor = {
            let interceptor = interceptor.clone();
            move |request| {
                if edge_node {
                    Err(tonic::Status::failed_precondition(EDGE_NO_LOCAL_CLIENTS))
                } else {
                    interceptor(request)
                }
            }
        };

        let server_builder = server_builder
            .add_service(InterceptedService::new(
                producer_service,
                data_interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                consumer_service,
                data_interceptor.clone(),
            ))
            .add_service(InterceptedService::new(discovery_service, data_interceptor))
            .add_service(InterceptedService::new(
                health_check_service,
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                schema_registry_service,
                interceptor.clone(),
            ));

        // Storage service for external tooling (danube-iceberg)
        let storage_service = StorageServiceServer::new(self.clone());
        let mut server_builder = server_builder.add_service(InterceptedService::new(
            storage_service,
            interceptor.clone(),
        ));

        // Edge replicator service (only for Cluster/Standalone — edge brokers are the client)
        if let Some(ref edge_svc) = self.edge_service {
            let edge_replicator_service = EdgeReplicatorServiceServer::new(edge_svc.clone());
            server_builder = server_builder.add_service(InterceptedService::new(
                edge_replicator_service,
                interceptor.clone(),
            ));
        }

        // Multiplex Admin gRPC services on the main broker listener (single port 6650)
        if let Some(ref admin) = self.admin_impl {
            let (
                broker_admin_service,
                cluster_admin_service,
                namespace_admin_service,
                security_admin_service,
                topic_admin_service,
            ) = admin.admin_services();
            server_builder = server_builder
                .add_service(InterceptedService::new(
                    broker_admin_service,
                    interceptor.clone(),
                ))
                .add_service(InterceptedService::new(
                    cluster_admin_service,
                    interceptor.clone(),
                ))
                .add_service(InterceptedService::new(
                    namespace_admin_service,
                    interceptor.clone(),
                ))
                .add_service(InterceptedService::new(
                    security_admin_service,
                    interceptor.clone(),
                ))
                .add_service(InterceptedService::new(topic_admin_service, interceptor));
        }

        let server = server_builder.serve(socket_addr);

        self.spawn_server(server, ready_tx)
    }

    async fn configure_tls(&self, server: Server) -> Server {
        // Install crypto provider if not already installed (ignore AlreadyInstalled errors)
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let tls_config = self.auth.tls.as_ref().expect("TLS config required");
        let cert = tokio::fs::read(&tls_config.cert_file).await.unwrap();
        let key = tokio::fs::read(&tls_config.key_file).await.unwrap();
        let identity = Identity::from_pem(cert, key);

        // Client port uses server-only TLS. Clients authenticate via JWT, not client certs.
        let tls = ServerTlsConfig::new().identity(identity);

        server.tls_config(tls).unwrap()
    }

    fn spawn_server(
        &self,
        server: impl futures::Future<Output = Result<(), tonic::transport::Error>> + Send + 'static,
        ready_tx: oneshot::Sender<()>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let _ = ready_tx.send(());
            if let Err(e) = server.await {
                warn!("Server error: {:?}", e);
            }
        })
    }
}
