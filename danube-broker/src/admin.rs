mod brokers_admin;
mod cluster_admin;
pub(crate) mod desired_state;
mod lakehouse_admin;
mod namespace_admin;
mod security_admin;
mod topics_admin;

use crate::{
    broker_server::SchemaRegistryService, broker_service::BrokerService,
    danube_service::LoadManager, resources::Resources, security::authn::authenticate_request,
    security::config::AuthConfig,
};
use danube_core::admin_proto::{
    broker_admin_server::BrokerAdminServer, cluster_admin_server::ClusterAdminServer,
    namespace_admin_server::NamespaceAdminServer, security_admin_server::SecurityAdminServer,
    topic_admin_server::TopicAdminServer,
};
use danube_core::proto::danube_schema::schema_registry_server::SchemaRegistryServer;
use danube_raft::leadership::LeadershipHandle;
use danube_raft::Raft;
use std::{net::SocketAddr, sync::Arc};
use tokio::task::JoinHandle;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tracing::warn;

/// Cluster-specific admin state. Only available in cluster mode.
///
/// Contains the Raft handle, leadership handle, load manager, and raft address
/// needed by cluster-only admin RPCs (cluster status, add/remove node, rebalancing).
#[derive(Clone)]
pub(crate) struct ClusterAdmin {
    pub(crate) load_manager: LoadManager,
    pub(crate) raft: Raft<danube_raft::typ::TypeConfig>,
    pub(crate) leadership: LeadershipHandle,
    pub(crate) raft_addr: String,
}

impl std::fmt::Debug for ClusterAdmin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterAdmin")
            .field("leadership", &self.leadership)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(crate) struct DanubeAdminImpl {
    admin_addr: SocketAddr,
    broker_service: Arc<BrokerService>,
    resources: Resources,
    auth: AuthConfig,
    admin_tls: bool,
    schema_registry: Arc<SchemaRegistryService>,
    /// Cluster-specific admin state. `None` in standalone/edge mode.
    pub(crate) cluster: Option<ClusterAdmin>,
}

impl std::fmt::Debug for DanubeAdminImpl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DanubeAdminImpl")
            .field("admin_addr", &self.admin_addr)
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
}

impl DanubeAdminImpl {
    pub(crate) fn new(
        admin_addr: SocketAddr,
        broker_service: Arc<BrokerService>,
        resources: Resources,
        auth: AuthConfig,
        admin_tls: bool,
        schema_registry: Arc<SchemaRegistryService>,
        cluster: Option<ClusterAdmin>,
    ) -> Self {
        DanubeAdminImpl {
            admin_addr,
            broker_service,
            resources,
            auth,
            admin_tls,
            schema_registry,
            cluster,
        }
    }
    pub(crate) async fn start(self) -> JoinHandle<()> {
        let socket_addr = self.admin_addr.clone();
        let mut server_builder = Server::builder();

        if self.admin_tls {
            server_builder = self.configure_tls(server_builder).await;
        }

        // Get schema registry service
        let schema_registry_service =
            SchemaRegistryServer::new((*self.schema_registry.as_ref()).clone());

        let (
            broker_admin_service,
            cluster_admin_service,
            namespace_admin_service,
            security_admin_service,
            topic_admin_service,
        ) = self.admin_services();

        // Always attach the auth interceptor. When mode=none it creates Anonymous
        // contexts that the authorization engine allows unconditionally.
        let auth = self.auth.clone();
        let jwt_cache = crate::security::authn::JwtValidationCache::with_revoked(
            self.resources.security.revoked_subjects(),
        );
        let interceptor = move |request| authenticate_request(request, &auth, &jwt_cache);

        let server_builder = server_builder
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
            .add_service(InterceptedService::new(
                topic_admin_service,
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                schema_registry_service,
                interceptor,
            ));

        let server = server_builder.serve(socket_addr);

        // Server has started
        let handle = tokio::spawn(async move {
            // info!("Admin is listening on address: {}", socket_addr);
            if let Err(e) = server.await {
                warn!(error = ?e, "admin server error");
            }
        });

        handle
    }

    pub(crate) fn admin_services(
        &self,
    ) -> (
        BrokerAdminServer<Self>,
        ClusterAdminServer<Self>,
        NamespaceAdminServer<Self>,
        SecurityAdminServer<Self>,
        TopicAdminServer<Self>,
    ) {
        (
            BrokerAdminServer::new(self.clone()),
            ClusterAdminServer::new(self.clone()),
            NamespaceAdminServer::new(self.clone()),
            SecurityAdminServer::new(self.clone()),
            TopicAdminServer::new(self.clone()),
        )
    }

    async fn configure_tls(&self, server: Server) -> Server {
        // Install crypto provider if not already installed (ignore AlreadyInstalled errors)
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let tls_config = self.auth.tls.as_ref().expect("TLS config required");
        let cert = tokio::fs::read(&tls_config.cert_file).await.unwrap();
        let key = tokio::fs::read(&tls_config.key_file).await.unwrap();
        let identity = Identity::from_pem(cert, key);

        // Admin port uses server-only TLS. Admins authenticate via JWT, not client certs.
        let tls = ServerTlsConfig::new().identity(identity);

        server.tls_config(tls).unwrap()
    }
}
