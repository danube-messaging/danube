//! Steps every node runs at startup, whatever its mode: register the broker,
//! create the default namespaces and system topic, load the authorization cache,
//! and start the broker gRPC server with the replicator's internal client.

use std::sync::Arc;

use anyhow::{Context, Result};
use danube_client::DanubeClient;
use tokio::time::Duration;
use tracing::info;

use super::{register_broker, DanubeService};
use crate::{
    admin::DanubeAdminImpl,
    broker_server::{self, SchemaRegistryService},
    edge_service::EdgeReplicatorServiceImpl,
    policies::Policies,
    resources::{Resources, DEFAULT_NAMESPACE, SYSTEM_NAMESPACE},
    security::config::AuthMode,
    topic::SYSTEM_TOPIC,
};

impl DanubeService {
    /// Registers this broker in the metadata store.
    pub(super) async fn register_broker(&self, ttl: i64) -> Result<()> {
        let is_secure = self.service_config.auth.mode == AuthMode::Tls;
        let admin_addr = self.service_config.admin_addr.to_string();
        let metrics_addr = self
            .service_config
            .prom_exporter
            .as_ref()
            .map(|a| a.to_string());

        register_broker(
            self.meta_store.clone(),
            &self.broker_id.to_string(),
            &self.service_config.broker_url,
            &self.service_config.connect_url,
            &admin_addr,
            metrics_addr.as_deref(),
            ttl,
            is_secure,
        )
        .await
    }

    /// Creates default namespaces, system topic, bootstrap namespaces,
    /// and initializes the authorization cache.
    pub(super) async fn initialize_metadata_and_auth(&mut self) -> Result<()> {
        // Namespaces
        create_namespace_if_absent(
            &mut self.resources,
            DEFAULT_NAMESPACE,
            &self.service_config.policies,
        )
        .await?;

        create_namespace_if_absent(
            &mut self.resources,
            SYSTEM_NAMESPACE,
            &self.service_config.policies,
        )
        .await?;

        // System topic
        if !self.resources.topic.topic_exists(SYSTEM_TOPIC).await? {
            self.resources.topic.create_topic(SYSTEM_TOPIC, 0).await?;
        }

        // Bootstrap namespaces from config
        for namespace in &self.service_config.bootstrap_namespaces {
            create_namespace_if_absent(
                &mut self.resources,
                namespace,
                &self.service_config.policies,
            )
            .await?;
        }

        info!(
            broker_id = %self.broker_id,
            cluster = %self.service_config.cluster_name,
            "metadata initialization completed"
        );

        // Authorization cache
        self.resources
            .security
            .load_cache()
            .await
            .expect("failed to load authorization cache");
        self.resources.security.start_watcher().await;

        Ok(())
    }

    /// Starts the broker gRPC server and initializes the replicator's internal
    /// DanubeClient. Returns the server JoinHandle.
    pub(super) async fn start_broker_grpc(
        &self,
        schema_registry: Arc<SchemaRegistryService>,
        edge_service: Option<EdgeReplicatorServiceImpl>,
        admin_impl: Option<DanubeAdminImpl>,
    ) -> Result<tokio::task::JoinHandle<()>> {
        let grpc_server = broker_server::DanubeServerImpl::new(
            self.broker.clone(),
            schema_registry,
            self.service_config.broker_addr.clone(),
            self.service_config.broker_url.clone(),
            self.service_config.connect_url.clone(),
            self.service_config.proxy_enabled,
            self.service_config.auth.clone(),
            edge_service,
            admin_impl,
        );

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let server_handle = grpc_server.start(ready_tx).await;

        info!(
            broker_addr = %self.service_config.broker_addr,
            broker_id = %self.broker_id,
            "broker gRPC server listening"
        );

        // Wait for the server to bind, then create the replicator's internal client
        ready_rx.await?;

        let broker_client_url = self.service_config.broker_url.clone();
        let danube_client = loop {
            let mut builder = DanubeClient::builder()
                .service_url(&broker_client_url)
                .with_internal_broker(format!("broker/{}", self.broker_id));

            if let Some(ref tls_config) = self.service_config.auth.tls {
                builder = match builder.with_mtls(
                    &tls_config.ca_file,
                    &tls_config.cert_file,
                    &tls_config.key_file,
                ) {
                    Ok(b) => b,
                    Err(err) => {
                        return Err(anyhow::anyhow!(err)).context(format!(
                            "Failed to configure mTLS for internal broker client (ca_file={})",
                            tls_config.ca_file
                        ));
                    }
                };
            }

            match builder.build().await {
                Ok(client) => break client,
                Err(err) => {
                    if broker_client_url.starts_with("https://") {
                        return Err(err).context(format!(
                            "Failed to connect internal broker client to {}",
                            broker_client_url
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        };

        self.broker.replicator.set_client(danube_client).await;
        info!("replicator DanubeClient initialized");

        Ok(server_handle)
    }
}

async fn create_namespace_if_absent(
    resources: &mut Resources,
    namespace_name: &str,
    policies: &Policies,
) -> Result<()> {
    if !resources.namespace.namespace_exist(namespace_name).await? {
        resources
            .namespace
            .create_namespace(namespace_name, Some(policies))
            .await?;
    } else {
        info!(namespace = %namespace_name, "namespace already exists");
    }
    Ok(())
}
