//! Node coordinator: starts a broker in cluster, standalone or edge mode.
//!
//! This file reads as the outline of startup. The steps live in submodules:
//! `node_setup` (every mode), `cluster_startup` and `orchestration` (cluster),
//! `cluster_config` (settings under `/cluster/config/`), `shutdown` and
//! `lakehouse_runtime`. Metadata watchers live in `crate::watchers`.

mod broker_register;
mod cluster_config;
mod cluster_startup;
mod lakehouse_runtime;
mod leader_election;
pub(crate) mod load_manager;
pub(crate) mod load_report;
pub(crate) mod metrics_collector;
mod node_setup;
mod orchestration;
mod reconcile;
mod resource_monitor;
mod shutdown;
pub(crate) mod storage_apply;
mod syncronizer;

pub(crate) use broker_register::register_broker;
pub(crate) use cluster_config::{
    apply_stored_load_manager_config, apply_stored_wal_config, apply_stored_write_buffer_config,
    ClusterWalRetentionSpec, ClusterWriteBufferSpec,
};
pub(crate) use leader_election::LeaderElection;
pub(crate) use load_manager::LoadManager;
pub(crate) use load_report::LoadReport;

use anyhow::Result;
use danube_core::metadata::MetadataStore;
use danube_edge::edge_service::EdgeService;
use danube_raft::leadership::LeadershipHandle;
use danube_raft::Raft;
use std::sync::Arc;
use tracing::{info, warn};

use lakehouse_runtime::{
    shutdown_lakehouse_runtime, shutdown_lakehouse_supervisor, start_lakehouse_runtime_if_enabled,
    start_lakehouse_supervisor,
};
use orchestration::{spawn_dead_node_reaper, spawn_object_store_credential_refresher};
use shutdown::{spawn_graceful_sigterm_drain, spawn_shutdown_edge, spawn_shutdown_keep_topics};

use crate::{
    admin::{ClusterAdmin, DanubeAdminImpl},
    broker_server::SchemaRegistryService,
    broker_service::BrokerService,
    cli::up::BrokerMode,
    edge_service::{EdgeReplicationStorage, EdgeReplicatorServiceImpl},
    metadata_storage::MetadataStorage,
    resources::Resources,
    service_configuration::ServiceConfiguration,
    watchers,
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
        watchers::spawn_cluster_config_watcher(
            config_watch,
            storage_applier.clone(),
            self.broker.storage_factory().clone(),
            cluster.load_manager.clone(),
        );

        // 4c. Topic schema bindings live in Raft. Watch before loading topics, so a
        //     binding changed on another broker while they load is applied here.
        watchers::start_schema_binding_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 4d. Subscription failure policies and dispatch configs live in Raft. Watch
        //     before loading topics so updates from any broker apply live on the owner.
        watchers::start_subscription_config_watcher(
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
        watchers::spawn_storage_config_watcher(storage_watch, storage_applier);

        // 4c. Topic schema bindings live in Raft; apply changes to topics owned here.
        watchers::start_schema_binding_watcher(
            self.meta_store.clone(),
            self.broker.topic_manager.clone(),
        )
        .await;

        // 4d. Subscription failure policies and dispatch configs live in Raft; apply
        //     changes to materialized subscriptions owned here.
        watchers::start_subscription_config_watcher(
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
}
