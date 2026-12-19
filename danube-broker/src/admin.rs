mod brokers_admin;
mod cluster_admin;
pub(crate) mod desired_state;
mod dlq_replay;
mod edge_admin;
mod lakehouse_admin;
mod namespace_admin;
mod security_admin;
mod topic_owner;
mod topics_admin;

use crate::{
    broker_server::SchemaRegistryService, broker_service::BrokerService,
    danube_service::LoadManager, resources::Resources, security::authn::authenticate_request,
    security::config::AuthConfig,
};
use danube_core::admin_proto::{
    broker_admin_server::BrokerAdminServer, cluster_admin_server::ClusterAdminServer,
    edge_admin_server::EdgeAdminServer, namespace_admin_server::NamespaceAdminServer,
    security_admin_server::SecurityAdminServer, topic_admin_server::TopicAdminServer,
};
use danube_core::proto::danube_schema::schema_registry_server::SchemaRegistryServer;
use danube_raft::leadership::LeadershipHandle;
use danube_raft::Raft;
use std::{net::SocketAddr, sync::Arc};
use tokio::task::JoinHandle;
use tonic::service::interceptor::{InterceptedService, Interceptor};
use tonic::transport::server::Router;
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

        let schema_registry_service =
            SchemaRegistryServer::new((*self.schema_registry.as_ref()).clone());

        // Always attach the auth interceptor. When mode=none it creates Anonymous
        // contexts that the authorization engine allows unconditionally.
        let auth = self.auth.clone();
        let jwt_cache = crate::security::authn::JwtValidationCache::with_revoked(
            self.resources.security.revoked_subjects(),
        );
        let interceptor = move |request| authenticate_request(request, &auth, &jwt_cache);

        let router = server_builder.add_service(InterceptedService::new(
            schema_registry_service,
            interceptor.clone(),
        ));
        let server_builder = self.add_admin_services(router, interceptor);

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

    /// Adds every admin gRPC service to `router`, each behind `interceptor`
    /// (authentication). Used by the admin listener and, on a shared port,
    /// by the broker listener.
    pub(crate) fn add_admin_services<L, I>(&self, router: Router<L>, interceptor: I) -> Router<L>
    where
        I: Interceptor + Clone + Send + Sync + 'static,
    {
        router
            .add_service(InterceptedService::new(
                BrokerAdminServer::new(self.clone()),
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                ClusterAdminServer::new(self.clone()),
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                EdgeAdminServer::new(self.clone()),
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                NamespaceAdminServer::new(self.clone()),
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                SecurityAdminServer::new(self.clone()),
                interceptor.clone(),
            ))
            .add_service(InterceptedService::new(
                TopicAdminServer::new(self.clone()),
                interceptor,
            ))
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
