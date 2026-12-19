use crate::metadata_storage::MetadataStorage;
mod broker_register;
mod broker_watcher;
mod leader_election;
pub(crate) mod load_manager;
pub(crate) mod load_report;
pub(crate) mod metrics_collector;
mod reconcile;
mod resource_monitor;
pub(crate) mod storage_apply;
mod syncronizer;

pub(crate) use broker_register::register_broker;
pub(crate) use leader_election::LeaderElection;
pub(crate) use load_manager::LoadManager;
pub(crate) use load_report::LoadReport;

use crate::cli::up::{BrokerMode, NodeRole};

use anyhow::{Context, Result};
use danube_client::DanubeClient;
use danube_core::metadata::{MetaOptions, MetadataStore, WatchEvent, WatchStream};
use danube_edge::edge_service::EdgeService;
use danube_raft::leadership::LeadershipHandle;
use danube_raft::Raft;
use futures::StreamExt;
use std::sync::Arc;

use tokio::time::{self, Duration};
use tracing::{debug, info, warn};

use crate::edge_service::{EdgeReplicationStorage, EdgeReplicatorServiceImpl};

use crate::{
    admin::{ClusterAdmin, DanubeAdminImpl},
    broker_server::{self, SchemaRegistryService},
    broker_service::BrokerService,
    policies::Policies,
    resources::{Resources, BASE_BROKER_LOAD_PATH, DEFAULT_NAMESPACE, SYSTEM_NAMESPACE},
    security::config::AuthMode,
    service_configuration::ServiceConfiguration,
    topic::SYSTEM_TOPIC,
    utils::join_path,
};

// =============================================================================
// ClusterServices — injected by main.rs only in cluster mode
// =============================================================================

/// Cluster-only services that are constructed in `main.rs` and passed to
/// `DanubeService::start()` only when running in cluster mode.
pub(crate) struct ClusterServices {
    pub leader_election: LeaderElection,
    pub load_manager: LoadManager,
    pub raft: Raft<danube_raft::typ::TypeConfig>,
    pub leadership: LeadershipHandle,
    pub raft_addr: String,
    /// When true, the broker was started with --join and should wait
    /// for cluster membership before registering. Joins as Drained.
    pub join_cluster: bool,
    /// True if bootstrap_cluster found persisted Raft state (restart, not first boot).
    pub was_restart: bool,
}

// =============================================================================
// DanubeService — top-level coordinator
// =============================================================================

/// Top-level coordinator for the Danube message broker.
///
/// Manages cluster/standalone lifecycle including:
/// - Broker registration and state management
/// - Namespace and metadata initialization
/// - gRPC server startup (admin + broker)
/// - Cluster orchestration (leader election, load manager, rebalancing)
///   only in cluster mode
pub(crate) struct DanubeService {
    broker_id: u64,
    mode: BrokerMode,
    broker: Arc<BrokerService>,
    service_config: ServiceConfiguration,
    meta_store: MetadataStorage,
    resources: Resources,
    edge_service: Option<Arc<EdgeService>>,
}

impl std::fmt::Debug for DanubeService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DanubeService")
            .field("broker_id", &self.broker_id)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl DanubeService {
    pub(crate) fn new(
        broker_id: u64,
        mode: BrokerMode,
        broker: Arc<BrokerService>,
        service_config: ServiceConfiguration,
        meta_store: MetadataStorage,
        resources: Resources,
        edge_service: Option<Arc<EdgeService>>,
    ) -> Self {
        DanubeService {
            broker_id,
            mode,
            broker,
            service_config,
            meta_store,
            resources,
            edge_service,
        }
    }

    // =========================================================================
    // Public entry point
    // =========================================================================

    pub(crate) async fn start(&mut self, cluster: Option<ClusterServices>) -> Result<()> {
        info!(
            cluster = %self.service_config.cluster_name,
            broker_id = %self.broker_id,
            mode = ?self.mode,
            "initializing Danube broker"
        );

        // ----- Common: admin gRPC (must be up before --join so add-node can reach us)
        let schema_registry = Arc::new(SchemaRegistryService::new(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
            self.resources.security.clone(),
        ));

        let cluster_admin = cluster.as_ref().map(|c| ClusterAdmin {
            load_manager: c.load_manager.clone(),
            raft: c.raft.clone(),
            leadership: c.leadership.clone(),
            raft_addr: c.raft_addr.clone(),
        });

        let admin_impl = DanubeAdminImpl::new(
            self.service_config.admin_addr.clone(),
            Arc::clone(&self.broker),
            self.resources.clone(),
            self.service_config.auth.clone(),
            self.service_config.admin_tls,
            schema_registry.clone(),
            cluster_admin,
        );

        let same_port_multiplex = self.service_config.admin_addr == self.service_config.broker_addr
            || (self.service_config.admin_addr.port() == self.service_config.broker_addr.port()
                && (self.service_config.broker_addr.ip().is_unspecified()
                    || self.service_config.admin_addr.ip().is_unspecified()));
        let admin_handle = if !same_port_multiplex {
            let handle = admin_impl.clone().start().await;
            info!(
                admin_addr = %self.service_config.admin_addr,
                broker_id = %self.broker_id,
                "dedicated admin gRPC server listening"
            );
            Some(handle)
        } else {
            info!(
                admin_addr = %self.service_config.broker_addr,
                broker_id = %self.broker_id,
                "admin gRPC multiplexed on broker listener"
            );
            None
        };

        // ----- Build edge replicator gRPC service (only for Cluster/Standalone).
        // Edge brokers are the *client* side — they don't host this service.
        // Auth is handled by the standard gRPC interceptor.
        let edge_service = if self.mode != BrokerMode::Edge {
            let storage = Arc::new(EdgeReplicationStorage::new(Arc::clone(&self.broker)));
            let topic_cluster =
                crate::topic_cluster::TopicCluster::new(self.broker.resources.clone());
            Some(EdgeReplicatorServiceImpl::new(
                storage,
                topic_cluster,
                self.meta_store.clone(),
                self.broker.resources.schema.clone(),
                self.broker.resources.security.clone(),
            ))
        } else {
            None
        };

        let lakehouse_runtime =
            start_lakehouse_runtime_if_enabled(self.service_config.node_role).await?;
        let lakehouse_supervisor = start_lakehouse_supervisor(
            self.mode,
            self.service_config.node_role,
            lakehouse_runtime.is_some(),
            self.broker.clone(),
            self.meta_store.clone(),
        );

        // ----- Mode-specific startup
        match self.mode {
            BrokerMode::Cluster => {
                self.start_cluster_mode(
                    cluster.expect("ClusterServices required for cluster mode"),
                    schema_registry,
                    edge_service,
                    admin_impl,
                )
                .await?;
            }
            BrokerMode::Standalone => {
                self.start_standalone_mode(schema_registry, edge_service, admin_impl)
                    .await?;
            }
            BrokerMode::Edge => {
                self.start_edge_mode(
                    schema_registry,
                    edge_service,
                    self.edge_service
                        .clone()
                        .expect("edge_service must be set for Edge mode"),
                    admin_impl,
                )
                .await?;
            }
        }

        shutdown_lakehouse_runtime(lakehouse_runtime).await;
        shutdown_lakehouse_supervisor(lakehouse_supervisor).await;

        // ----- Wait for dedicated admin server to complete (if started)
        if let Some(handle) = admin_handle {
            if let Err(e) = handle.await {
                eprintln!("Danube Admin failed: {:?}", e);
            }
        }

        Ok(())
    }

    // =========================================================================
    // Cluster mode
    // =========================================================================

    /// Cluster startup sequence (order matters):
    ///
    /// 1. Wait for Raft membership (--join only)
    /// 2. Create cluster record
    /// 3. Register broker
    /// 4. Determine initial state (active/drained)
    /// 5. Reconcile pre-existing topic assignments
    /// 6. Initialize namespaces + system topic
    /// 7. Load authorization cache
    /// 8. Start broker gRPC + replicator client
    /// 9. Start cluster orchestration (leader election, load manager, etc.)
    async fn start_cluster_mode(
        &mut self,
        mut cluster: ClusterServices,
        schema_registry: Arc<SchemaRegistryService>,
        edge_service: Option<EdgeReplicatorServiceImpl>,
        admin_impl: DanubeAdminImpl,
    ) -> Result<()> {
        // 1. Wait for Raft membership (--join or scale-up JoinExisting)
        let auto_joined = if cluster.join_cluster {
            self.wait_for_cluster_membership(&cluster.raft, &cluster.raft_addr)
                .await
        } else {
            false
        };

        // 2. Create cluster record
        let _ = self
            .resources
            .cluster
            .create_cluster(&self.service_config.cluster_name)
            .await;

        // 3. Register broker
        self.register_broker(32).await?; // TTL = 32s for cluster

        // 4. Determine and set initial broker state
        self.determine_initial_state(&cluster, auto_joined).await;

        // 4b. Reconcile cluster-wide runtime config stored in Raft (storage, WAL, load
        //     manager) before loading topics. Open the watch *before* the read, so a
        //     change written in between is not lost: the broker's ports are already
        //     open, and `danube cluster storage ...` may arrive at any time.
        let config_watch = self.meta_store.watch("/cluster/config").await;
        let storage_applier = self.storage_applier();
        self.reconcile_cluster_config(Some(&cluster.load_manager), &storage_applier)
            .await;
        spawn_cluster_config_watcher(
            config_watch,
            storage_applier.clone(),
            self.broker.storage_factory().clone(),
            cluster.load_manager.clone(),
        );

        // 4c. Topic schema bindings live in Raft. Watch before loading topics, so a
        //     binding changed on another broker while they load is applied here.
        crate::topic_schema_binding::start_topic_schema_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 4d. Subscription failure policies and dispatch configs live in Raft. Watch
        //     before loading topics so updates from any broker apply live on the owner.
        crate::subscription_config_watcher::start_subscription_config_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 5. Recover this broker's interrupted moves and deletions (#256), then load the
        //    topics it owns.
        reconcile::reclaim_interrupted_moves(
            self.broker_id,
            &self.meta_store,
            &self.resources,
            &self.broker.topic_manager,
        )
        .await;
        self.reconcile_topic_assignments().await;

        // 6–7. Namespaces + auth cache
        self.initialize_metadata_and_auth().await?;

        // 8. Broker gRPC + replicator
        let server_handle = self
            .start_broker_grpc(schema_registry, edge_service, Some(admin_impl))
            .await?;

        // 9. Start cluster orchestration services
        cluster
            .load_manager
            .set_storage_factory(self.broker.storage_factory().clone());
        self.start_orchestration_services(&mut cluster).await?;

        // 10. Leader-side reconciliation of interrupted moves, failovers and deletions.
        //     Started after the broker watcher, so assignments it writes are loaded.
        let reconciler = reconcile::Reconciler::new(
            self.broker_id,
            self.meta_store.clone(),
            self.resources.clone(),
            cluster.load_manager.clone(),
            cluster.leadership.clone(),
            self.broker.storage_factory().clone(),
        );
        tokio::spawn(reconciler.run());

        spawn_graceful_sigterm_drain(
            self.broker_id,
            self.resources.clone(),
            Arc::clone(&self.broker),
        );
        spawn_dead_node_reaper(
            cluster.raft.clone(),
            cluster.leadership.clone(),
            self.meta_store.clone(),
        );
        spawn_object_store_credential_refresher(self.broker.storage_factory().clone());

        // Block until broker gRPC shuts down
        if let Err(e) = server_handle.await {
            eprintln!("Broker Server failed: {:?}", e);
        }

        Ok(())
    }

    // =========================================================================
    // Standalone mode
    // =========================================================================

    /// Standalone startup sequence (order matters):
    ///
    /// 1. Register broker (no TTL)
    /// 2. Set state to active
    /// 3. Initialize namespaces + system topic
    /// 4. Load authorization cache
    /// 5. Start broker gRPC + replicator client
    async fn start_standalone_mode(
        &mut self,
        schema_registry: Arc<SchemaRegistryService>,
        edge_service: Option<EdgeReplicatorServiceImpl>,
        admin_impl: DanubeAdminImpl,
    ) -> Result<()> {
        // 1–2. Register + immediate active state
        self.register_broker(0).await?; // TTL = 0 for standalone (no renewal)

        if let Err(e) = self
            .resources
            .cluster
            .set_broker_state(&self.broker_id.to_string(), "active", Some("standalone"))
            .await
        {
            warn!(error = %e, "failed to set standalone broker state");
        }

        // Create cluster record (single-node Raft auto-commits)
        let _ = self
            .resources
            .cluster
            .create_cluster(&self.service_config.cluster_name)
            .await;

        // 3–4. Namespaces + auth cache
        self.initialize_metadata_and_auth().await?;

        // 4b. Reconcile cluster object store configuration if already persisted. The
        //     applier retries a failed setting in the background while the node runs.
        //     `danube cluster storage ...` applies a change here directly; the watcher
        //     (opened before the read) keeps this broker's reported state in step.
        let storage_watch = self.meta_store.watch("/cluster/config/storage").await;
        let storage_applier = self.storage_applier();
        self.reconcile_cluster_config(None, &storage_applier).await;
        spawn_storage_config_watcher(storage_watch, storage_applier);

        // 4c. Topic schema bindings live in Raft; apply changes to topics owned here.
        crate::topic_schema_binding::start_topic_schema_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 4d. Subscription failure policies and dispatch configs live in Raft; apply
        //     changes to materialized subscriptions owned here.
        crate::subscription_config_watcher::start_subscription_config_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 5. Broker gRPC + replicator
        let server_handle = self
            .start_broker_grpc(schema_registry, edge_service, Some(admin_impl))
            .await?;

        // 6. Clean shutdown on SIGTERM / Ctrl-C (also as PID 1 in a container).
        spawn_shutdown_keep_topics(self.broker_id, Arc::clone(&self.broker));

        info!(
            broker_id = %self.broker_id,
            "standalone mode: broker active (no leader election, no load manager, no broker watcher)"
        );

        // Block until broker gRPC shuts down
        if let Err(e) = server_handle.await {
            eprintln!("Broker Server failed: {:?}", e);
        }

        Ok(())
    }

    // =========================================================================
    // Edge mode
    // =========================================================================

    /// Edge broker startup sequence:
    ///
    /// 1. Register broker (single-node Raft, no TTL renewal)
    /// 2. Set broker state to active
    /// 3. Create cluster record
    /// 4. Initialize default namespaces + auth cache
    /// 5. Start broker gRPC (local producers/consumers still work)
    /// 6. Reconcile pre-existing topics and start WAL replication
    async fn start_edge_mode(
        &mut self,
        schema_registry: Arc<SchemaRegistryService>,
        edge_service: Option<EdgeReplicatorServiceImpl>,
        edge_svc: Arc<EdgeService>,
        admin_impl: DanubeAdminImpl,
    ) -> Result<()> {
        // 1–2. Register + immediate active state (same as standalone)
        self.register_broker(0).await?;

        if let Err(e) = self
            .resources
            .cluster
            .set_broker_state(&self.broker_id.to_string(), "active", Some("edge"))
            .await
        {
            warn!(error = %e, "failed to set edge broker state");
        }

        // Create cluster record (single-node Raft auto-commits)
        let _ = self
            .resources
            .cluster
            .create_cluster(&self.service_config.cluster_name)
            .await;

        // 3–4. Namespaces + auth cache
        self.initialize_metadata_and_auth().await?;

        // 5. Broker gRPC: health, discovery, schema and admin. Producer and
        //    consumer RPCs are refused on edge nodes (MQTT is the only ingest).
        //    MQTT topics need no broker-side topic: the ingester writes the
        //    WAL directly.
        let server_handle = self
            .start_broker_grpc(schema_registry, edge_service, Some(admin_impl))
            .await?;
        spawn_shutdown_edge(
            self.broker_id,
            Arc::clone(&self.broker),
            Arc::clone(&edge_svc),
        );

        let mqtt_topics = edge_svc.mqtt_danube_topics();

        // 6. Start all edge background tasks (replicator + MQTT gateway).
        // EdgeService handles: topic reconciliation, MQTT provisioning,
        // flush loop, and TCP listener — all in one call.
        let existing_topics = self.broker.topic_registry.get_all_topics();
        edge_svc.start(&existing_topics).await?;

        info!(
            broker_id = %self.broker_id,
            edge_name = %edge_svc.edge_name(),
            existing_topics = existing_topics.len(),
            mqtt_topics = mqtt_topics.len(),
            "edge mode: broker active"
        );

        // Block until broker gRPC shuts down
        if let Err(e) = server_handle.await {
            eprintln!("Broker Server failed: {:?}", e);
        }

        Ok(())
    }

    // =========================================================================
    // Shared helpers
    // =========================================================================

    /// Registers this broker in the metadata store.
    async fn register_broker(&self, ttl: i64) -> Result<()> {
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
    async fn initialize_metadata_and_auth(&mut self) -> Result<()> {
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
    async fn start_broker_grpc(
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

    // =========================================================================
    // Cluster-only helpers
    // =========================================================================

    /// Attempts `JoinCluster` against seed admin endpoints (when `seed_nodes` are configured)
    /// and waits until this node detects a Raft leader.
    ///
    /// Returns `true` if `JoinCluster` succeeded or seed discovery auto-joined the node.
    async fn wait_for_cluster_membership(
        &self,
        raft: &Raft<danube_raft::typ::TypeConfig>,
        raft_addr: &str,
    ) -> bool {
        info!(
            broker_id = %self.broker_id,
            seeds = ?self.service_config.meta_store.seed_nodes,
            "waiting for cluster membership..."
        );
        let mut auto_joined = false;
        let mut attempt = 0u64;
        loop {
            let metrics = raft.metrics().borrow().clone();
            if metrics.current_leader.is_some() {
                info!(
                    broker_id = %self.broker_id,
                    leader = ?metrics.current_leader,
                    auto_joined,
                    "cluster membership detected — node has joined the cluster"
                );
                return auto_joined;
            }

            if !auto_joined
                && !self.service_config.meta_store.seed_nodes.is_empty()
                && attempt % 4 == 0
            {
                if self.try_join_cluster_via_seeds(raft_addr).await {
                    auto_joined = true;
                }
            }

            attempt = attempt.wrapping_add(1);
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn try_join_cluster_via_seeds(&self, raft_addr: &str) -> bool {
        use danube_core::admin_proto::cluster_admin_client::ClusterAdminClient;
        use danube_core::admin_proto::JoinClusterRequest;

        let scheme = if self.service_config.admin_tls {
            "https"
        } else {
            "http"
        };
        let local_admin_port = self.service_config.admin_addr.port();
        let mut candidates: Vec<String> = Vec::new();
        for seed in &self.service_config.meta_store.seed_nodes {
            let trimmed = seed.trim();
            if trimmed.is_empty() {
                continue;
            }
            let normalized = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                trimmed.to_string()
            } else {
                format!("{scheme}://{trimmed}")
            };
            candidates.push(normalized);

            let host_port = trimmed
                .strip_prefix("http://")
                .or_else(|| trimmed.strip_prefix("https://"))
                .unwrap_or(trimmed);
            if let Some((host, _port)) = host_port.rsplit_once(':') {
                for port in [local_admin_port, 50051] {
                    let alt = format!("{scheme}://{host}:{port}");
                    if !candidates.contains(&alt) {
                        candidates.push(alt);
                    }
                }
            }
        }

        for endpoint_url in candidates {
            let Ok(mut ep) = tonic::transport::Endpoint::from_shared(endpoint_url.clone()) else {
                continue;
            };
            ep = ep.connect_timeout(Duration::from_secs(3));
            if endpoint_url.starts_with("https://") {
                if let Some(ref tls_cfg) = self.service_config.auth.tls {
                    if let (Ok(ca), Ok(cert), Ok(key)) = (
                        std::fs::read(&tls_cfg.ca_file),
                        std::fs::read(&tls_cfg.cert_file),
                        std::fs::read(&tls_cfg.key_file),
                    ) {
                        let tls = tonic::transport::ClientTlsConfig::new()
                            .ca_certificate(tonic::transport::Certificate::from_pem(ca))
                            .identity(tonic::transport::Identity::from_pem(cert, key));
                        if let Ok(configured) = ep.clone().tls_config(tls) {
                            ep = configured;
                        }
                    }
                }
            }

            let Ok(channel) = ep.connect().await else {
                continue;
            };

            let mut client = ClusterAdminClient::new(channel);
            let mut req = tonic::Request::new(JoinClusterRequest {
                node_id: self.broker_id,
                raft_addr: raft_addr.to_string(),
                target_voter_count: 0,
            });
            if let Ok(val) = format!("broker/{}", self.broker_id).parse() {
                req.metadata_mut().insert("x-danube-internal-broker", val);
            }

            match client.join_cluster(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    info!(
                        endpoint = %endpoint_url,
                        role = %inner.role,
                        promoted = inner.promoted_to_voter,
                        message = %inner.message,
                        "auto-joined cluster via JoinCluster"
                    );
                    return true;
                }
                Err(status) => {
                    debug!(
                        endpoint = %endpoint_url,
                        error = %status,
                        "JoinCluster attempt on candidate endpoint failed"
                    );
                }
            }
        }
        false
    }

    /// Determines the initial broker state based on how it was started:
    ///
    /// - `--join` mode       → **active** (reason `"joined"`) once Raft membership is established
    /// - `--role lakehouse` → **drained** (does not serve client topics)
    /// - restart < TTL       → **active** (fast restart, still registered)
    /// - full cluster restart → **active** (all registrations expired, safe)
    /// - restart > TTL       → **drained** (registration expired, admin must investigate)
    /// - first boot          → **active**
    async fn determine_initial_state(&self, cluster: &ClusterServices, _auto_joined: bool) {
        let (initial_state, state_reason) = if self.service_config.node_role == NodeRole::Lakehouse
        {
            ("drained", "lakehouse_only")
        } else if cluster.join_cluster {
            ("active", "joined")
        } else if cluster.was_restart {
            let my_reg_path = join_path(&[
                crate::resources::BASE_REGISTER_PATH,
                &self.broker_id.to_string(),
            ]);
            let my_reg_exists = self
                .meta_store
                .get(&my_reg_path, MetaOptions::None)
                .await
                .ok()
                .flatten()
                .is_some();

            if my_reg_exists {
                info!(
                    broker_id = %self.broker_id,
                    "restart detected: registration still valid (within TTL)"
                );
                ("active", "fast_restart")
            } else {
                let all_regs = self
                    .meta_store
                    .get_childrens(crate::resources::BASE_REGISTER_PATH)
                    .await
                    .unwrap_or_default();

                if all_regs.is_empty() {
                    info!(
                        broker_id = %self.broker_id,
                        "full cluster restart detected (no brokers registered). Registering as active."
                    );
                    ("active", "full_cluster_restart")
                } else {
                    warn!(
                        broker_id = %self.broker_id,
                        registered_brokers = all_regs.len(),
                        "broker registration expired (unavailable > TTL). \
                         Registering as drained. Use `danube broker activate --broker-id <id>` to resume."
                    );
                    ("drained", "stale_restart")
                }
            }
        } else {
            ("active", "boot")
        };

        if let Err(e) = self
            .resources
            .cluster
            .set_broker_state(
                &self.broker_id.to_string(),
                initial_state,
                Some(state_reason),
            )
            .await
        {
            warn!(
                state = initial_state,
                reason = state_reason,
                error = %e,
                "failed to set initial broker state"
            );
        }
        if initial_state == "drained" {
            info!(
                broker_id = %self.broker_id,
                reason = state_reason,
                "broker registered as drained (use `danube broker activate --broker-id <id>` to enable topic assignment)"
            );
        }
    }

    /// Reads `/cluster/config/storage` from the metadata store and configures the
    /// broker's `StorageFactory` before assigned topics are loaded.
    /// Applies `/cluster/config/storage` on this broker, retrying failures, and
    /// publishes its state at `/cluster/storage_status/{broker_id}`.
    fn storage_applier(&self) -> storage_apply::StorageConfigApplier {
        storage_apply::StorageConfigApplier::spawn(
            self.broker.storage_factory().clone(),
            storage_apply::StatusReporter::new(self.meta_store.clone(), self.broker_id),
            storage_apply::Backoff::default(),
        )
    }

    async fn reconcile_cluster_config(
        &self,
        load_manager: Option<&load_manager::LoadManager>,
        storage_applier: &storage_apply::StorageConfigApplier,
    ) {
        let storage_factory = self.broker.storage_factory();

        match self
            .meta_store
            .get("/cluster/config/storage", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => storage_applier.apply_now(val).await,
            Ok(None) => storage_applier.report_default().await,
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/storage on startup");
            }
        }

        match self
            .meta_store
            .get("/cluster/config/write_buffer", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => apply_stored_write_buffer_config(&storage_factory, &val).await,
            Ok(None) => {}
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/write_buffer on startup");
            }
        }

        match self
            .meta_store
            .get("/cluster/config/wal", MetaOptions::None)
            .await
        {
            Ok(Some(val)) => apply_stored_wal_config(&storage_factory, &val),
            Ok(None) => {}
            Err(err) => {
                warn!(error = %err, "failed to read /cluster/config/wal on startup");
            }
        }

        if let Some(lm) = load_manager {
            match self
                .meta_store
                .get("/cluster/config/load_manager", MetaOptions::None)
                .await
            {
                Ok(Some(val)) => apply_stored_load_manager_config(lm, &val),
                Ok(None) => {}
                Err(err) => {
                    warn!(error = %err, "failed to read /cluster/config/load_manager on startup");
                }
            }
        }
    }

    /// On restart, the in-memory TopicManager is empty but metadata may still
    /// have topics assigned to this broker. The broker_watcher only fires on
    /// *new* events, so pre-existing assignments are invisible. Scan and
    /// recreate them now.
    async fn reconcile_topic_assignments(&self) {
        let broker_path = join_path(&[
            crate::resources::BASE_BROKER_PATH,
            &self.broker_id.to_string(),
        ]);

        let children = match self.meta_store.get_childrens(&broker_path).await {
            Ok(c) => c,
            Err(e) => {
                warn!(
                    broker_id = %self.broker_id,
                    error = %e,
                    "failed to scan broker assignments for startup reconciliation"
                );
                return;
            }
        };

        let mut reconciled = 0u32;
        for full_path in &children {
            let parts: Vec<&str> = full_path.split('/').collect();
            // Expected: /cluster/brokers/{id}/{ns}/{topic...}
            if parts.len() < 6 || parts[4] == "state" {
                continue;
            }
            let topic_name = format!("/{}/{}", parts[4], parts[5..].join("/"));
            match self.broker.topic_manager.ensure_local(&topic_name).await {
                Ok(_) => {
                    reconciled += 1;
                    info!(topic = %topic_name, "reconciled topic on startup");
                }
                Err(e) => {
                    warn!(
                        topic = %topic_name,
                        error = %e,
                        "failed to reconcile topic on startup"
                    );
                }
            }
        }

        if reconciled > 0 {
            info!(
                broker_id = %self.broker_id,
                count = reconciled,
                "startup topic reconciliation complete"
            );
        }
    }

    /// Starts the cluster orchestration background tasks:
    /// leader election, load manager, rebalancing, load reports, broker watcher.
    async fn start_orchestration_services(&self, cluster: &mut ClusterServices) -> Result<()> {
        // Leader election
        let leader_check_interval = time::interval(Duration::from_secs(10));
        let mut leader_election_cloned = cluster.leader_election.clone();
        tokio::spawn(async move {
            leader_election_cloned.start(leader_check_interval).await;
        });
        info!("leader election service started");

        // Load manager
        let rx_event = cluster.load_manager.bootstrap(self.broker_id).await?;
        let mut load_manager_cloned = cluster.load_manager.clone();
        let broker_id = self.broker_id;
        let leader_election_cloned = cluster.leader_election.clone();
        tokio::spawn(async move {
            load_manager_cloned
                .start(rx_event, broker_id, leader_election_cloned)
                .await
        });
        info!("load manager service started");

        // Automated rebalancing loop (always spawned so live LoadManager config updates via Raft activate immediately)
        let lm_config = cluster.load_manager.current_config();
        info!(
            enabled = lm_config.rebalancing.enabled,
            check_interval_seconds = lm_config.rebalancing.check_interval_seconds,
            aggressiveness = ?lm_config.rebalancing.aggressiveness,
            max_moves_per_hour = lm_config.rebalancing.max_moves_per_hour,
            "starting automated rebalancing monitor"
        );
        let load_manager = cluster.load_manager.clone();
        let rebalancing_config = lm_config.rebalancing;
        let leader_election = cluster.leader_election.clone();
        tokio::spawn(async move {
            let _handle = load_manager.start_rebalancing_loop(rebalancing_config, leader_election);
        });

        // Periodic load reports (dynamically tracks LoadManager's interval handle)
        let load_report_interval = cluster.load_manager.load_report_interval_handle();
        let broker_service = Arc::clone(&self.broker);
        let meta_store = self.meta_store.clone();
        tokio::spawn(async move {
            post_broker_load_report(broker_service, meta_store, load_report_interval).await
        });

        // Broker watcher (watches for topic assignment/unload events)
        let broker_service = Arc::clone(&self.broker);
        let meta_store = self.meta_store.clone();
        broker_watcher::watch_events_for_broker(meta_store, broker_service, self.broker_id).await;

        Ok(())
    }
}

// =============================================================================
// Free functions
// =============================================================================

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

/// Periodically publishes broker load reports to the metadata store.
///
/// The LoadManager uses these reports for load balancing decisions across
/// the cluster. Published at `/cluster/load/{broker_id}`.
async fn post_broker_load_report(
    broker_service: Arc<BrokerService>,
    meta_store: MetadataStorage,
    interval_seconds: Arc<std::sync::atomic::AtomicU64>,
) {
    let mut first_tick = true;
    loop {
        if !first_tick {
            let mut elapsed = 0u64;
            while elapsed
                < interval_seconds
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .max(1)
            {
                time::sleep(Duration::from_secs(1)).await;
                elapsed += 1;
            }
        }
        first_tick = false;
        let topics = broker_service.get_topics();
        let broker_id = broker_service.broker_id;
        let load_report: LoadReport = load_report::generate_load_report(
            broker_id,
            topics,
            broker_service.metrics_collector(),
        )
        .await;
        if let Ok(value) = serde_json::to_value(&load_report) {
            let path = join_path(&[BASE_BROKER_LOAD_PATH, &broker_id.to_string()]);
            match meta_store.put(&path, value, MetaOptions::None).await {
                Ok(_) => debug!(
                    broker_id = %broker_id,
                    "broker posted a new load report: {:?}",
                    &load_report
                ),
                Err(err) => debug!(
                    broker_id = %broker_id,
                    error = %err,
                    "unable to post load report"
                ),
            }
        }
    }
}

const DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS: u64 = 3600;
const MIN_QUORUM_VOTERS_FLOOR: usize = 3;

/// Returns `true` when an absent Raft node has exceeded the grace period and
/// removing it does not drop the cluster voter count below `MIN_QUORUM_VOTERS_FLOOR`.
pub(crate) fn should_reap_dead_node(
    missing_for_secs: u64,
    grace_period_secs: u64,
    is_voter: bool,
    current_voter_count: usize,
) -> bool {
    if missing_for_secs < grace_period_secs {
        return false;
    }
    if is_voter && current_voter_count <= MIN_QUORUM_VOTERS_FLOOR {
        return false;
    }
    true
}

/// Total time a shutdown may take before the process exits anyway. Below the 30s
/// Kubernetes gives a pod before `SIGKILL`, so the broker exits on its own terms.
const SHUTDOWN_TIME_LIMIT: Duration = Duration::from_secs(25);

/// Wait for SIGTERM or Ctrl-C.
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = sigterm.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
        let _ = tokio::signal::ctrl_c().await;
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Run `work` for at most `SHUTDOWN_TIME_LIMIT`, then exit. A second signal exits at once.
async fn run_shutdown<F: std::future::Future<Output = ()>>(broker_id: u64, work: F) -> ! {
    tokio::select! {
        res = tokio::time::timeout(SHUTDOWN_TIME_LIMIT, work) => {
            if res.is_err() {
                warn!(
                    broker_id,
                    limit_secs = SHUTDOWN_TIME_LIMIT.as_secs(),
                    "shutdown did not finish in time, exiting"
                );
            }
        }
        _ = wait_for_shutdown_signal() => {
            warn!(broker_id, "second shutdown signal, exiting now");
        }
    }
    info!(broker_id, "shutdown complete, exiting");
    std::process::exit(0);
}

/// Standalone and edge: on SIGTERM / SIGINT, keep every topic on this node, save
/// subscription progress, close local storage cleanly and exit.
fn spawn_shutdown_keep_topics(broker_id: u64, broker: Arc<BrokerService>) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(
            broker_id,
            "shutdown signal received: saving progress and keeping topics"
        );
        run_shutdown(broker_id, async move {
            broker.topic_manager.shutdown_keep_topics().await;
        })
        .await
    });
}

/// Time the edge gives MQTT sessions to send their last `PUBACK`s on
/// shutdown, within `SHUTDOWN_TIME_LIMIT`.
const EDGE_MQTT_DRAIN_LIMIT: Duration = Duration::from_secs(10);

/// Edge: on SIGTERM / SIGINT, stop the MQTT gateway first (flush buffered
/// messages to the WAL, send their `PUBACK`s), then keep topics like standalone.
fn spawn_shutdown_edge(broker_id: u64, broker: Arc<BrokerService>, edge: Arc<EdgeService>) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(
            broker_id,
            "shutdown signal received: stopping MQTT, saving progress and keeping topics"
        );
        run_shutdown(broker_id, async move {
            edge.shutdown(EDGE_MQTT_DRAIN_LIMIT).await;
            broker.topic_manager.shutdown_keep_topics().await;
        })
        .await
    });
}

/// Cluster mode: on SIGTERM / SIGINT, decide whether topics can move.
///
/// - **Another broker is registered and active**: drain (mark `"draining"`, hand topics
///   over with the unload process), WITHOUT removing the node from Raft membership.
/// - **No other active broker** (single-node cluster, or the last broker standing):
///   nobody could take the topics, so keep them. Save progress, close storage, exit.
///   Handing them over would leave them with no owner after the restart (#256).
///
/// Either way the process exits within `SHUTDOWN_TIME_LIMIT`: with the rest of the
/// cluster already gone, Raft writes can wait forever for a quorum.
fn spawn_graceful_sigterm_drain(broker_id: u64, resources: Resources, broker: Arc<BrokerService>) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(broker_id, "shutdown signal received");
        run_shutdown(broker_id, async move {
            let broker_key = broker_id.to_string();

            let mut other_active = 0usize;
            for b in resources.cluster.get_brokers().await {
                if b != broker_key && resources.cluster.is_broker_active(&b).await {
                    other_active += 1;
                }
            }
            if other_active == 0 {
                info!(broker_id, "no other active broker: keeping topics on this broker");
                broker.topic_manager.shutdown_keep_topics().await;
                return;
            }

            info!(
                broker_id,
                other_active,
                "draining broker topics to other brokers, without removing the Raft member"
            );
            if let Err(err) = resources
                .cluster
                .set_broker_state(&broker_key, "draining", Some("sigterm_drain"))
                .await
            {
                warn!(broker_id, error = %err, "failed to mark broker draining on SIGTERM");
            }
            let shared = broker.storage_factory().has_shared_storage();
            let topics = resources.cluster.get_topics_for_broker(&broker_key).await;
            for topic in topics {
                if !shared
                    && matches!(
                        resources.topic.get_dispatch_strategy(&topic).await,
                        Some(danube_core::dispatch_strategy::ConfigDispatchStrategy::Reliable)
                    )
                {
                    warn!(
                        broker_id,
                        topic = %topic,
                        "reliable topic moves without its stored messages: cluster storage is local"
                    );
                }
                if let Err(err) = resources.cluster.mark_topic_for_unload(&topic, broker_id).await {
                    warn!(broker_id, topic = %topic, error = %err, "failed to mark topic for unload on SIGTERM");
                    // Without our marker the owner would only release the topic: keep it.
                    continue;
                }
                if let Err(err) = resources.cluster.schedule_topic_deletion(&broker_key, &topic).await {
                    warn!(broker_id, topic = %topic, error = %err, "failed to schedule topic deletion on SIGTERM");
                }
            }
            // Wait for the broker watcher to unload the topics (seal, hand over).
            while !broker.get_topics().is_empty() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            let _ = resources
                .cluster
                .set_broker_state(&broker_key, "drained", Some("sigterm_drain"))
                .await;
            info!(broker_id, "graceful drain complete");
        })
        .await
    });
}

/// Leader background loop that tracks missing registrations and only reaps dead
/// nodes from Raft membership after `DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS` (3600s),
/// while never dropping below 3 voters.
fn spawn_dead_node_reaper(
    raft: Raft<danube_raft::typ::TypeConfig>,
    leadership: LeadershipHandle,
    meta_store: MetadataStorage,
) {
    tokio::spawn(async move {
        let mut missing_since: std::collections::HashMap<u64, std::time::Instant> =
            std::collections::HashMap::new();
        let mut interval = time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if !leadership.is_leader() {
                missing_since.clear();
                continue;
            }
            let registered: std::collections::HashSet<u64> = meta_store
                .get_childrens(crate::resources::BASE_REGISTER_PATH)
                .await
                .unwrap_or_default()
                .into_iter()
                .filter_map(|p| p.rsplit('/').next().and_then(|s| s.parse::<u64>().ok()))
                .collect();

            let metrics = raft.metrics().borrow().clone();
            let voters: std::collections::BTreeSet<u64> = metrics
                .membership_config
                .membership()
                .get_joint_config()
                .first()
                .cloned()
                .unwrap_or_default();
            let all_nodes: Vec<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .collect();

            missing_since.retain(|id, _| all_nodes.contains(id) && !registered.contains(id));

            let now = std::time::Instant::now();
            for node_id in all_nodes {
                if registered.contains(&node_id) {
                    continue;
                }
                let first_seen = *missing_since.entry(node_id).or_insert(now);
                let elapsed = now.duration_since(first_seen).as_secs();
                let is_voter = voters.contains(&node_id);
                if should_reap_dead_node(
                    elapsed,
                    DEFAULT_DEAD_NODE_GRACE_PERIOD_SECS,
                    is_voter,
                    voters.len(),
                ) {
                    let mut next_voters = voters.clone();
                    next_voters.remove(&node_id);
                    if !next_voters.is_empty() {
                        if let Err(err) = raft.change_membership(next_voters, false).await {
                            warn!(node_id, error = %err, "failed to reap dead Raft node");
                        } else {
                            warn!(
                                node_id,
                                missing_secs = elapsed,
                                "reaped dead Raft node after grace period"
                            );
                            storage_apply::forget_broker(&meta_store, node_id).await;
                            missing_since.remove(&node_id);
                        }
                    }
                }
            }
        }
    });
}

fn spawn_object_store_credential_refresher(
    storage_factory: danube_persistent_storage::StorageFactory,
) {
    tokio::spawn(async move {
        let mut interval = time::interval(Duration::from_secs(1800));
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(err) = storage_factory.refresh_object_store_credentials() {
                warn!(error = %err, "proactive object store credential refresh failed");
            }
        }
    });
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ClusterWriteBufferSpec {
    #[serde(default)]
    pub(crate) enabled: bool,
    #[serde(default)]
    pub(crate) endpoints: Vec<String>,
    #[serde(default)]
    pub(crate) profile: Option<String>,
    #[serde(default)]
    pub(crate) wait_replicas: Option<u32>,
    #[serde(default)]
    pub(crate) wait_timeout_ms: Option<u64>,
    #[serde(default)]
    pub(crate) on_wait_timeout: Option<String>,
    #[serde(default)]
    pub(crate) max_cached_closed_segments: Option<u32>,
}

impl ClusterWriteBufferSpec {
    pub(crate) fn apply_profile(&mut self, profile: &str) -> Result<(), String> {
        match profile.trim().to_ascii_lowercase().as_str() {
            "ha" => {
                self.profile = Some("ha".to_string());
                self.wait_replicas = Some(1);
                self.wait_timeout_ms = Some(100);
                self.on_wait_timeout = Some("fail".to_string());
                self.max_cached_closed_segments = Some(10);
                Ok(())
            }
            "dev" => {
                self.profile = Some("dev".to_string());
                self.wait_replicas = Some(0);
                self.wait_timeout_ms = Some(50);
                self.on_wait_timeout = Some("ack".to_string());
                self.max_cached_closed_segments = Some(2);
                Ok(())
            }
            other => Err(format!(
                "invalid write_buffer profile '{}'; expected 'ha' or 'dev'",
                other
            )),
        }
    }

    pub(crate) fn to_write_buffer_config(
        &self,
    ) -> Result<Option<danube_persistent_storage::valkey::config::WriteBufferConfig>, String> {
        if !self.enabled {
            return Ok(None);
        }
        if self.endpoints.is_empty() {
            return Err("write_buffer enabled requires at least one endpoint".to_string());
        }
        let defaults = danube_persistent_storage::valkey::config::WriteBufferConfig::default();
        let on_wait_timeout = match self.on_wait_timeout.as_deref() {
            Some(s) => match s.trim().to_ascii_lowercase().as_str() {
                "ack" | "fallback" | "fallback_local_only" => {
                    danube_persistent_storage::valkey::config::WaitTimeoutPolicy::Ack
                }
                "fail" | "reject" => {
                    danube_persistent_storage::valkey::config::WaitTimeoutPolicy::Fail
                }
                other => {
                    return Err(format!(
                        "invalid on_wait_timeout '{}'; expected 'fail' or 'ack'",
                        other
                    ));
                }
            },
            None => defaults.on_wait_timeout,
        };
        Ok(Some(
            danube_persistent_storage::valkey::config::WriteBufferConfig {
                endpoints: self.endpoints.clone(),
                wait_replicas: self.wait_replicas.unwrap_or(defaults.wait_replicas),
                wait_timeout_ms: self.wait_timeout_ms.unwrap_or(defaults.wait_timeout_ms),
                on_wait_timeout,
                max_cached_closed_segments: self
                    .max_cached_closed_segments
                    .unwrap_or(defaults.max_cached_closed_segments),
            },
        ))
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ClusterWalRetentionSpec {
    #[serde(default)]
    pub(crate) retention_time_minutes: Option<u64>,
    #[serde(default)]
    pub(crate) retention_size_mb: Option<u64>,
    #[serde(default)]
    pub(crate) check_interval_minutes: Option<u64>,
    #[serde(default)]
    pub(crate) rotate_max_bytes: Option<u64>,
    #[serde(default)]
    pub(crate) rotate_max_hours: Option<u64>,
    #[serde(default)]
    pub(crate) cache_capacity: Option<usize>,
    #[serde(default)]
    pub(crate) flush_interval_ms: Option<u64>,
    #[serde(default)]
    pub(crate) flush_max_batch_bytes: Option<usize>,
}

impl ClusterWalRetentionSpec {
    pub(crate) fn apply_to_factory(
        &self,
        storage_factory: &danube_persistent_storage::StorageFactory,
    ) {
        let mut wal = storage_factory.current_wal_config();
        if let Some(cap) = self.cache_capacity {
            wal.cache_capacity = Some(cap);
        }
        if let Some(ms) = self.flush_interval_ms {
            wal.flush_interval_ms = Some(ms);
        }
        if let Some(bytes) = self.flush_max_batch_bytes {
            wal.flush_max_batch_bytes = Some(bytes);
        }
        if let Some(bytes) = self.rotate_max_bytes {
            wal.rotate_max_bytes = Some(bytes);
        }
        if let Some(hours) = self.rotate_max_hours {
            wal.rotate_max_seconds = Some(hours.saturating_mul(3600));
        }

        let has_retention = self.retention_time_minutes.is_some()
            || self.retention_size_mb.is_some()
            || self.check_interval_minutes.is_some();
        let retention = if has_retention {
            Some(Some(danube_persistent_storage::RetentionConfig {
                check_interval_minutes: self.check_interval_minutes.unwrap_or(5),
                time_minutes: self.retention_time_minutes,
                size_mb: self.retention_size_mb,
            }))
        } else {
            Some(None)
        };

        storage_factory.configure_wal_and_retention(Some(wal), retention);
    }
}

pub(crate) async fn apply_stored_write_buffer_config(
    storage_factory: &danube_persistent_storage::StorageFactory,
    val: &serde_json::Value,
) {
    let spec: ClusterWriteBufferSpec = match serde_json::from_value(val.clone()) {
        Ok(s) => s,
        Err(err) => {
            warn!(error = %err, "failed to parse /cluster/config/write_buffer");
            return;
        }
    };
    let wb_cfg = match spec.to_write_buffer_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            warn!(error = %err, "invalid /cluster/config/write_buffer");
            return;
        }
    };
    if let Err(err) = storage_factory.configure_write_buffer(wb_cfg).await {
        warn!(error = %err, "failed to apply cluster write_buffer config");
    } else {
        info!(
            enabled = spec.enabled,
            "reconciled cluster write_buffer configuration"
        );
    }
}

pub(crate) fn apply_stored_wal_config(
    storage_factory: &danube_persistent_storage::StorageFactory,
    val: &serde_json::Value,
) {
    let spec: ClusterWalRetentionSpec = match serde_json::from_value(val.clone()) {
        Ok(s) => s,
        Err(err) => {
            warn!(error = %err, "failed to parse /cluster/config/wal");
            return;
        }
    };
    spec.apply_to_factory(storage_factory);
    info!("reconciled cluster WAL and retention configuration");
}

pub(crate) fn apply_stored_load_manager_config(
    load_manager: &load_manager::LoadManager,
    val: &serde_json::Value,
) {
    let cfg: load_manager::config::LoadManagerConfig = match serde_json::from_value(val.clone()) {
        Ok(c) => c,
        Err(err) => {
            warn!(error = %err, "failed to parse /cluster/config/load_manager");
            return;
        }
    };
    load_manager.update_config(cfg.clone());
    info!(
        strategy = ?cfg.assignment_strategy,
        rebalance_enabled = cfg.rebalancing.enabled,
        "reconciled cluster load_manager configuration"
    );
}

/// Standalone: applies `/cluster/config/storage` changes from `watch` (the other
/// settings are applied directly by the admin command on a single node).
fn spawn_storage_config_watcher(
    watch: std::result::Result<WatchStream, impl std::fmt::Display>,
    storage_applier: storage_apply::StorageConfigApplier,
) {
    let mut watch_stream = match watch {
        Ok(w) => w,
        Err(err) => {
            warn!(error = %err, "failed to watch /cluster/config/storage");
            return;
        }
    };
    tokio::spawn(async move {
        while let Some(result) = watch_stream.next().await {
            match result {
                Ok(WatchEvent::Put { key, value, .. }) => {
                    if key.as_slice() != b"/cluster/config/storage" {
                        continue;
                    }
                    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&value) {
                        storage_applier.submit(val);
                    }
                }
                Ok(WatchEvent::Delete { .. }) => {}
                Err(err) => warn!(error = %err, "cluster storage config watch error"),
            }
        }
    });
}

/// Applies `/cluster/config/*` changes from `watch`. The caller opens the watch before
/// its initial read of the config, so events written in between are buffered here and
/// applied in order after the read: none is missed, and the newest value wins.
fn spawn_cluster_config_watcher(
    watch: std::result::Result<WatchStream, impl std::fmt::Display>,
    storage_applier: storage_apply::StorageConfigApplier,
    storage_factory: danube_persistent_storage::StorageFactory,
    load_manager: load_manager::LoadManager,
) {
    match watch {
        Ok(mut watch_stream) => {
            tokio::spawn(async move {
                while let Some(result) = watch_stream.next().await {
                    match result {
                        Ok(WatchEvent::Put { key, value, .. }) => {
                            let Ok(key_str) = std::str::from_utf8(&key) else {
                                continue;
                            };
                            let Ok(val) = serde_json::from_slice::<serde_json::Value>(&value)
                            else {
                                continue;
                            };
                            match key_str {
                                "/cluster/config/storage" => {
                                    // Retried in the background; never blocks this loop.
                                    storage_applier.submit(val);
                                }
                                "/cluster/config/write_buffer" => {
                                    apply_stored_write_buffer_config(&storage_factory, &val).await;
                                }
                                "/cluster/config/wal" => {
                                    apply_stored_wal_config(&storage_factory, &val);
                                }
                                "/cluster/config/load_manager" => {
                                    apply_stored_load_manager_config(&load_manager, &val);
                                }
                                _ => {}
                            }
                        }
                        Ok(WatchEvent::Delete { .. }) => {}
                        Err(err) => {
                            warn!(error = %err, "cluster config watch error");
                        }
                    }
                }
            });
        }
        Err(err) => {
            warn!(error = %err, "failed to watch /cluster/config");
        }
    }
}

#[cfg(feature = "lakehouse")]
async fn start_lakehouse_runtime_if_enabled(
    node_role: NodeRole,
) -> Result<Option<danube_iceberg::LakehouseRuntime>> {
    start_lakehouse_runtime(node_role, std::env::var("DANUBE_LAKEHOUSE_CONFIG").ok()).await
}

/// Starts the lakehouse runtime when `config_path` is set. Without a config no
/// runtime (and no thread) is created, whatever the role.
#[cfg(feature = "lakehouse")]
async fn start_lakehouse_runtime(
    node_role: NodeRole,
    config_path: Option<String>,
) -> Result<Option<danube_iceberg::LakehouseRuntime>> {
    if node_role == NodeRole::Broker {
        debug!("skipping embedded lakehouse runtime (--role broker)");
        return Ok(None);
    }

    let Some(path) = config_path
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
    else {
        if node_role == NodeRole::Lakehouse {
            warn!("--role lakehouse without DANUBE_LAKEHOUSE_CONFIG: no lakehouse export will run");
        } else {
            debug!("lakehouse export not configured (DANUBE_LAKEHOUSE_CONFIG unset)");
        }
        return Ok(None);
    };

    let cfg = danube_iceberg::config::Config::load(&path)
        .with_context(|| format!("failed to load lakehouse config '{}'", path))?;
    let runtime = danube_iceberg::LakehouseRuntime::start(cfg)
        .await
        .context("failed to start embedded LakehouseRuntime")?;
    info!(config = %path, role = ?node_role, "embedded lakehouse runtime started");
    Ok(Some(runtime))
}

#[cfg(not(feature = "lakehouse"))]
async fn start_lakehouse_runtime_if_enabled(node_role: NodeRole) -> Result<Option<()>> {
    if node_role == NodeRole::Lakehouse {
        warn!(
            "--role lakehouse requested, but danube-broker was compiled without the 'lakehouse' feature"
        );
    }
    Ok(None)
}

/// Starts cluster-managed lakehouse export (settings in Raft, owned topics only).
/// Not on edge nodes, `--role broker` nodes, or when a YAML pipeline is running.
#[cfg(feature = "lakehouse")]
fn start_lakehouse_supervisor(
    mode: BrokerMode,
    node_role: NodeRole,
    yaml_runtime_running: bool,
    broker: Arc<BrokerService>,
    meta_store: MetadataStorage,
) -> Option<crate::lakehouse::supervisor::LakehouseSupervisor> {
    if mode == BrokerMode::Edge || node_role != NodeRole::All {
        return None;
    }
    if yaml_runtime_running {
        info!(
            "DANUBE_LAKEHOUSE_CONFIG is set: cluster lakehouse settings are ignored on this node"
        );
        return None;
    }
    Some(crate::lakehouse::supervisor::LakehouseSupervisor::spawn(
        broker, meta_store,
    ))
}

#[cfg(not(feature = "lakehouse"))]
fn start_lakehouse_supervisor(
    _mode: BrokerMode,
    _node_role: NodeRole,
    _yaml_runtime_running: bool,
    _broker: Arc<BrokerService>,
    _meta_store: MetadataStorage,
) -> Option<()> {
    None
}

#[cfg(feature = "lakehouse")]
async fn shutdown_lakehouse_supervisor(
    supervisor: Option<crate::lakehouse::supervisor::LakehouseSupervisor>,
) {
    if let Some(s) = supervisor {
        s.shutdown().await;
    }
}

#[cfg(not(feature = "lakehouse"))]
async fn shutdown_lakehouse_supervisor(_supervisor: Option<()>) {}

#[cfg(feature = "lakehouse")]
async fn shutdown_lakehouse_runtime(runtime: Option<danube_iceberg::LakehouseRuntime>) {
    if let Some(rt) = runtime {
        rt.shutdown().await;
    }
}

#[cfg(not(feature = "lakehouse"))]
async fn shutdown_lakehouse_runtime(_runtime: Option<()>) {}

#[cfg(test)]
mod dead_node_reap_tests {
    use super::should_reap_dead_node;

    #[test]
    fn dead_node_reap_respects_grace_period_and_quorum_floor() {
        assert!(!should_reap_dead_node(120, 3600, false, 5));
        assert!(should_reap_dead_node(3600, 3600, false, 3));
        assert!(!should_reap_dead_node(4000, 3600, true, 3));
        assert!(should_reap_dead_node(4000, 3600, true, 5));
    }
}

#[cfg(test)]
mod cluster_config_watch_tests {
    use super::{load_manager::LoadManager, spawn_cluster_config_watcher};
    use crate::metadata_storage::MetadataStorage;
    use danube_core::metadata::{MemoryStore, MetaOptions, MetadataStore};
    use danube_persistent_storage::wal::WalConfig;
    use danube_persistent_storage::{StorageFactory, StorageFactoryConfig};
    use std::sync::Arc;

    /// Regression: the broker read `/cluster/config/storage` at startup but only started
    /// watching it at the end of startup, after its ports were open. A storage change
    /// written in between (`danube cluster storage ...` right after the brokers came up)
    /// was never applied on that broker, which kept local storage and did not export.
    /// A change written after the watch is opened, but before the watcher task runs,
    /// must be applied.
    #[tokio::test]
    async fn change_written_before_the_watcher_runs_is_applied() {
        let tmp = tempfile::tempdir().unwrap();
        let mem = MemoryStore::new().await.unwrap();
        let factory = StorageFactory::new(
            StorageFactoryConfig::local(
                WalConfig {
                    dir: Some(tmp.path().join("wal")),
                    ..Default::default()
                },
                "/danube",
                None,
            ),
            Arc::new(mem.clone()),
        );
        assert!(!factory.has_shared_storage());

        let watch = mem.watch("/cluster/config").await;
        let shared_root = tmp.path().join("shared");
        mem.put(
            "/cluster/config/storage",
            serde_json::json!({ "mode": "shared_fs", "root": shared_root.to_string_lossy() }),
            MetaOptions::None,
        )
        .await
        .unwrap();

        let load_manager = LoadManager::new(1, MetadataStorage::InMemory(mem.clone()));
        let applier = super::storage_apply::StorageConfigApplier::spawn(
            factory.clone(),
            super::storage_apply::StatusReporter::new(MetadataStorage::InMemory(mem.clone()), 1),
            super::storage_apply::Backoff::default(),
        );
        spawn_cluster_config_watcher(watch, applier, factory.clone(), load_manager);

        for _ in 0..100 {
            if factory.has_shared_storage() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("storage change written before the watcher started was not applied");
    }

    /// Regression: a standalone node reported `applied (local)` at startup and had no
    /// watcher, so after `danube cluster storage shared-fs` its status kept saying
    /// local until restart while the configuration said shared_fs.
    #[tokio::test]
    async fn standalone_status_follows_a_storage_change() {
        let tmp = tempfile::tempdir().unwrap();
        let mem = MemoryStore::new().await.unwrap();
        let factory = StorageFactory::new(
            StorageFactoryConfig::local(
                WalConfig {
                    dir: Some(tmp.path().join("wal")),
                    ..Default::default()
                },
                "/danube",
                None,
            ),
            Arc::new(mem.clone()),
        );
        let watch = mem.watch("/cluster/config/storage").await;
        let applier = super::storage_apply::StorageConfigApplier::spawn(
            factory.clone(),
            super::storage_apply::StatusReporter::new(MetadataStorage::InMemory(mem.clone()), 9),
            super::storage_apply::Backoff::default(),
        );
        applier.report_default().await;
        super::spawn_storage_config_watcher(watch, applier);

        let shared_root = tmp.path().join("shared");
        mem.put(
            "/cluster/config/storage",
            serde_json::json!({ "mode": "shared_fs", "root": shared_root.to_string_lossy() }),
            MetaOptions::None,
        )
        .await
        .unwrap();

        for _ in 0..100 {
            let st = mem
                .get("/cluster/storage_status/9", MetaOptions::None)
                .await
                .unwrap()
                .unwrap();
            if st["applied"] == true && st["desired"].as_str().unwrap().starts_with("shared_fs") {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("standalone status did not follow the storage change");
    }
}

#[cfg(all(test, feature = "lakehouse"))]
mod lakehouse_startup_tests {
    use super::{start_lakehouse_runtime, NodeRole};

    #[tokio::test(flavor = "multi_thread")]
    async fn no_config_starts_no_runtime() {
        for role in [NodeRole::All, NodeRole::Lakehouse, NodeRole::Broker] {
            assert!(start_lakehouse_runtime(role, None).await.unwrap().is_none());
        }
    }

    /// Regression: the runtime used `block_on` inside the broker's async startup,
    /// which panics as soon as `DANUBE_LAKEHOUSE_CONFIG` is set.
    #[tokio::test(flavor = "multi_thread")]
    async fn config_starts_runtime_inside_async_startup() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("lakehouse.yaml");
        std::fs::write(
            &cfg_path,
            format!(
                "broker:\n  address: \"127.0.0.1:1\"\nstorage:\n  backend: fs\n  root: \"{}\"\ntopics:\n  - namespace: default\n    topic: events\n    table_name: events\n",
                dir.path().display()
            ),
        )
        .unwrap();

        let rt =
            start_lakehouse_runtime(NodeRole::All, Some(cfg_path.to_string_lossy().into_owned()))
                .await
                .unwrap()
                .expect("runtime started");
        rt.shutdown().await;
    }
}
