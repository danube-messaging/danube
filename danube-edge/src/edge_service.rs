//! Edge service orchestrator.
//!
//! Single entry point that owns and coordinates all edge-side functionality:
//! - **Registration**: registers with the cluster via `RegisterEdge` at startup
//! - **Heartbeat**: periodic health check + schema sync via `EdgeHeartbeat`
//! - **Replicator**: WAL tailing → cloud cluster (via `EdgeReplicator`)
//! - **MQTT gateway**: device ingestion → batched WAL writes (via `MqttIngester`)
//!
//! The broker creates an `EdgeService` once at startup and calls `start()`
//! to spin up all background tasks.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use danube_core::metadata::MetadataStore;
use danube_persistent_storage::StorageFactory;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::config::EdgeConfig;
use crate::disk::DiskGuard;
use crate::mqtt::bridge::TopicRouter;
use crate::mqtt::ingester::{MqttIngester, MqttIngesterConfig};
use crate::readiness::TopicReadiness;
use crate::registration::{ReadinessCache, Registrar, TopicPolicy};
use crate::replicator::checkpoint::CheckpointStore;
use crate::replicator::cluster_client::EdgeCloudClient;
use crate::replicator::drain;
use crate::replicator::replicator::{EdgeReplicator, EdgeReplicatorConfig};

/// Unified edge service orchestrator.
///
/// Encapsulates the WAL-to-cloud replicator, the optional MQTT ingestion
/// gateway, topic readiness tracking, and the cluster heartbeat loop.
/// The broker only needs to hold this single handle.
pub struct EdgeService {
    config: EdgeConfig,
    replicator: Arc<EdgeReplicator>,
    ingester: Option<Arc<MqttIngester>>,
    router: Option<Arc<TopicRouter>>,
    /// Per-topic readiness tracker (shared with ingester).
    readiness: TopicReadiness,
    /// Applies registration results and the local readiness cache.
    registrar: Arc<Registrar>,
    /// Current config version from the cluster (set by RegisterEdge, updated by heartbeat).
    config_version: Arc<AtomicU64>,
    /// Shutdown signal for MQTT tasks. The sender is kept alive here so
    /// the watch::Receivers in the server and flush loop don't fire.
    /// Send `true` to trigger graceful shutdown of all MQTT tasks.
    mqtt_shutdown: watch::Sender<bool>,
    /// The MQTT listener task; it returns once its sessions have finished.
    mqtt_listener: std::sync::Mutex<Option<JoinHandle<()>>>,
    /// Free-space guard of the WAL disk (MQTT only, and only with a WAL dir).
    disk_guard: Option<Arc<DiskGuard>>,
    /// TLS of the MQTT listener; built at boot so bad files stop the edge.
    mqtt_tls: Option<tokio_rustls::TlsAcceptor>,
    /// Device authentication and topic rule of the MQTT listener.
    device_auth: Option<crate::mqtt::auth::DeviceAuth>,
    /// Local storage and its WAL root: unmapped topics with a backlog are
    /// found there at boot and drained (`replicator::drain`).
    storage_factory: StorageFactory,
    wal_dir: Option<PathBuf>,
}

impl std::fmt::Debug for EdgeService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeService")
            .field("edge_name", &self.config.edge.edge_name)
            .finish_non_exhaustive()
    }
}

impl EdgeService {
    /// Build the edge service from a config and shared dependencies.
    ///
    /// This creates the `EdgeReplicator`, `TopicReadiness`, and (if the
    /// `mqtt` config section is present) the `MqttIngester` and `TopicRouter`.
    /// Nothing is started yet — call `start()` after the broker gRPC is up.
    ///
    /// `token_override` allows the `--cloud-token` CLI arg to take precedence
    /// over the config file's `edge.token` field.
    ///
    /// `wal_dir` is the local WAL root: MQTT ingest is refused while its disk
    /// is below `mqtt.min_free_disk`. `None` disables the check.
    pub async fn new(
        config: EdgeConfig,
        storage_factory: StorageFactory,
        metadata_store: Arc<dyn MetadataStore>,
        token_override: Option<danube_core::secret::Secret>,
        wal_dir: Option<PathBuf>,
    ) -> Result<Self> {
        // Resolve token: CLI override > config file
        let token = token_override.unwrap_or_else(|| config.edge.token.clone());

        // --- Replicator ---
        let cloud_client = Arc::new(
            EdgeCloudClient::new(
                &config.edge.cluster_url,
                &config.edge.edge_name,
                &token,
                &config.edge.tls,
            )
            .await
            .map_err(|e| anyhow::anyhow!("failed to create edge cloud client: {}", e))?,
        );

        let replicator_config = EdgeReplicatorConfig {
            batch_size: config.replicator.batch_size,
            batch_timeout: config.replicator.batch_timeout(),
            max_batch_bytes: config.replicator.max_batch_bytes,
        };

        let checkpoint = Arc::new(CheckpointStore::new(metadata_store.clone()));
        // An edge has no durable segments: WAL files are removed once
        // replicated, never before (ADR 0012).
        storage_factory.set_retention_floor(checkpoint.clone());

        let replicator = Arc::new(EdgeReplicator::new(
            cloud_client,
            storage_factory.clone(),
            checkpoint,
            replicator_config,
        ));

        // --- Readiness tracker ---
        let readiness = TopicReadiness::new();

        // --- MQTT (if configured) ---
        let disk_guard = match (&config.mqtt, &wal_dir) {
            (Some(mqtt), Some(dir)) => Some(DiskGuard::new(dir.clone(), mqtt.min_free_disk)),
            _ => None,
        };

        let (mqtt_tls, device_auth) = match &config.mqtt {
            Some(mqtt) => {
                mqtt.auth.validate(mqtt.tls.as_ref())?;
                let tls = mqtt
                    .tls
                    .as_ref()
                    .map(crate::mqtt::tls::build_acceptor)
                    .transpose()?;
                (tls, Some(crate::mqtt::auth::DeviceAuth::new(&mqtt.auth)))
            }
            None => (None, None),
        };

        let (ingester, router) = if let Some(ref mqtt) = config.mqtt {
            let ingester_config = MqttIngesterConfig {
                batch_size: mqtt.ingestion.batch_size,
                batch_timeout: mqtt.ingestion.batch_timeout(),
            };

            let mut ingester =
                MqttIngester::new(storage_factory.clone(), ingester_config, readiness.clone());
            if let Some(guard) = &disk_guard {
                ingester = ingester.with_disk_guard(guard.clone());
            }
            let ingester = Arc::new(ingester);

            let router = Arc::new(
                TopicRouter::new(&mqtt.topic_mappings).with_edge_node_id(&config.edge.edge_name),
            );

            (Some(ingester), Some(router))
        } else {
            (None, None)
        };

        // --- Registration (retry + local readiness cache) ---
        let mut policies = HashMap::new();
        if let Some(ref mqtt) = config.mqtt {
            for m in &mqtt.topic_mappings {
                policies
                    .entry(m.danube_topic.clone())
                    .or_insert(TopicPolicy {
                        schema_subject: m.schema_subject.clone(),
                        enforce: m
                            .validation_policy
                            .as_deref()
                            .is_some_and(|p| p.eq_ignore_ascii_case("enforce")),
                    });
            }
        }
        let registrar = Arc::new(Registrar::new(
            readiness.clone(),
            ReadinessCache::new(metadata_store),
            policies,
        ));

        let (shutdown_tx, _) = watch::channel(false);

        Ok(Self {
            config,
            replicator,
            ingester,
            router,
            readiness,
            registrar,
            config_version: Arc::new(AtomicU64::new(0)),
            mqtt_shutdown: shutdown_tx,
            mqtt_listener: std::sync::Mutex::new(None),
            disk_guard,
            mqtt_tls,
            device_auth,
            storage_factory,
            wal_dir,
        })
    }

    /// Graceful MQTT shutdown, before local storage is closed:
    ///
    /// 1. Stop accepting connections; sessions stop reading.
    /// 2. Flush every buffered message to the WAL and refuse new ones.
    /// 3. Wait (up to `timeout`) for sessions to send the `PUBACK`s of the
    ///    flushed messages and close.
    ///
    /// Messages that never got a `PUBACK` are retried by QoS 1 devices after
    /// the restart. No-op without MQTT.
    pub async fn shutdown(&self, timeout: Duration) {
        let _ = self.mqtt_shutdown.send(true);
        let Some(ingester) = &self.ingester else {
            return;
        };
        ingester.flush_all().await;
        let listener = self.mqtt_listener.lock().ok().and_then(|mut l| l.take());
        if let Some(handle) = listener {
            if tokio::time::timeout(timeout, handle).await.is_err() {
                warn!("MQTT sessions did not close in time");
            }
        }
        info!("MQTT gateway stopped");
    }

    /// Start all edge background tasks, after the broker gRPC server is up:
    ///
    /// 1. Restart replication of topics the broker already knows.
    /// 2. MQTT only: provision each mapped topic's WAL, register the topics
    ///    with the cloud (or use the local readiness cache without it), start
    ///    their replication, then the MQTT listener and the heartbeat loop.
    ///
    /// `existing_topics` are topics already in the broker's topic registry
    /// from a previous run.
    pub async fn start(&self, existing_topics: &[String]) -> Result<()> {
        self.warn_foreign_mappings();
        self.reconcile_existing(existing_topics).await;

        let (Some(ingester), Some(router), Some(mqtt)) =
            (&self.ingester, &self.router, &self.config.mqtt)
        else {
            return Ok(());
        };
        let topics = self.provision_mqtt_topics(ingester).await;
        let backlogs = self.unmapped_backlogs(&topics).await;
        let mut declarations = self.config.topic_declarations();
        // The cloud accepts replicated data only for registered topics.
        declarations.extend(backlogs.iter().map(|b| (b.topic.clone(), None)));
        let registered = self.register_at_boot(&declarations).await;
        self.log_readiness().await;
        for topic_name in &topics {
            self.replicator.add_topic(topic_name).await;
        }
        drain::spawn_drain(
            backlogs,
            self.replicator.clone(),
            self.mqtt_shutdown.subscribe(),
        );
        self.spawn_mqtt(ingester, router, mqtt);
        self.spawn_heartbeat(declarations, registered);
        Ok(())
    }

    fn edge_prefix(&self) -> String {
        format!("/{}/", self.config.edge.edge_name)
    }

    /// A topic must be under `/{edge_name}/`; others are skipped.
    fn warn_foreign_mappings(&self) {
        let edge_prefix = self.edge_prefix();
        let Some(ref mqtt) = self.config.mqtt else {
            return;
        };
        for mapping in &mqtt.topic_mappings {
            if !mapping.danube_topic.starts_with(&edge_prefix) {
                error!(
                    topic = %mapping.danube_topic,
                    expected_prefix = %edge_prefix,
                    "topic must be under the edge's namespace — skipping this mapping"
                );
            }
        }
    }

    /// Replication of topics already in the broker's registry (no MQTT).
    async fn reconcile_existing(&self, existing_topics: &[String]) {
        for topic_name in existing_topics {
            self.replicator.add_topic(topic_name).await;
        }
        info!(
            edge_name = %self.config.edge.edge_name,
            existing_topics = existing_topics.len(),
            "edge replicator: reconciled pre-existing topics"
        );
    }

    /// Tracks each mapped topic and opens its WAL. Returns the mapped topics.
    async fn provision_mqtt_topics(&self, ingester: &MqttIngester) -> Vec<String> {
        let edge_prefix = self.edge_prefix();
        let danube_topics = self.config.mqtt_danube_topics();
        for topic_name in &danube_topics {
            if !topic_name.starts_with(&edge_prefix) {
                error!(
                    topic = %topic_name,
                    expected_prefix = %edge_prefix,
                    "skipping topic not under edge namespace"
                );
                continue;
            }
            self.readiness.track_topic(topic_name).await;
            if let Err(e) = ingester.provision_topic(topic_name).await {
                warn!(
                    topic = %topic_name,
                    error = %e,
                    "failed to provision MQTT ingester topic"
                );
                continue;
            }
            self.readiness.mark_local_provisioned(topic_name).await;
        }
        info!(
            topics = danube_topics.len(),
            "MQTT ingester: local topics provisioned"
        );
        danube_topics
    }

    /// Topics on the disk that no mapping writes to anymore (a mapping was
    /// removed) but that still hold unreplicated messages.
    async fn unmapped_backlogs(&self, mapped: &[String]) -> Vec<drain::Backlog> {
        let Some(wal_dir) = &self.wal_dir else {
            return Vec::new();
        };
        let mapped: std::collections::HashSet<String> = mapped.iter().cloned().collect();
        drain::unmapped_backlogs(
            wal_dir,
            &self.config.edge.edge_name,
            &mapped,
            &self.storage_factory,
            self.replicator.checkpoint_store(),
        )
        .await
    }

    /// `RegisterEdge` at boot. Without the cloud, topics are made ready from
    /// the local cache and the heartbeat loop retries the registration.
    /// Returns whether every topic is registered.
    async fn register_at_boot(&self, declarations: &[(String, Option<String>)]) -> bool {
        let edge_name = &self.config.edge.edge_name;
        match self
            .replicator
            .cloud_client()
            .register_edge(edge_name, declarations.to_vec())
            .await
        {
            Ok(response) => {
                self.config_version
                    .store(response.config_version, Ordering::Relaxed);
                self.registrar.apply_registration(&response).await;
                let failed = response.failed_topics();
                if !failed.is_empty() {
                    warn!(
                        failed = ?failed,
                        "the cluster rejected some topics (does namespace '{}' exist?); retrying registration in the background",
                        edge_name
                    );
                }
                failed.is_empty()
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "cloud unreachable at boot: accepting MQTT from the local readiness cache, \
                     retrying registration in the background"
                );
                self.registrar.hydrate_offline().await;
                false
            }
        }
    }

    async fn log_readiness(&self) {
        let not_ready = self.readiness.not_ready_topics().await;
        if not_ready.is_empty() {
            info!("all MQTT topics are READY");
        } else {
            warn!(
                not_ready = ?not_ready,
                "some topics are NOT READY — MQTT messages for these will be dropped"
            );
        }
    }

    /// The disk sampler, the ingester's flush loop and the MQTT listener,
    /// all stopped by `mqtt_shutdown`.
    fn spawn_mqtt(
        &self,
        ingester: &Arc<MqttIngester>,
        router: &Arc<TopicRouter>,
        mqtt: &crate::config::MqttSection,
    ) {
        let shutdown_rx = self.mqtt_shutdown.subscribe();

        // Sample the WAL disk before the listener accepts a message.
        if let Some(guard) = &self.disk_guard {
            guard.clone().spawn_sampler(shutdown_rx.clone());
        }

        let ingester_flush = ingester.clone();
        let flush_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            ingester_flush.run_flush_loop(flush_shutdown).await;
        });

        let listener_addr = mqtt.listener.clone();
        let max_connections = mqtt.max_connections;
        let env = Arc::new(crate::mqtt::session::SessionEnv {
            router: router.clone(),
            ingester: ingester.clone(),
            max_payload_size: mqtt.max_payload_size,
            registry: Default::default(),
            auth: self
                .device_auth
                .clone()
                .unwrap_or_else(|| crate::mqtt::auth::DeviceAuth::new(&Default::default())),
        });
        let tls = self.mqtt_tls.clone();
        let listener = tokio::spawn(async move {
            crate::mqtt::server::start_listener(
                &listener_addr,
                env,
                tls,
                max_connections,
                shutdown_rx,
            )
            .await;
        });
        if let Ok(mut slot) = self.mqtt_listener.lock() {
            *slot = Some(listener);
        }

        info!(
            edge_name = %self.config.edge.edge_name,
            listener = %mqtt.listener,
            max_payload_size = mqtt.max_payload_size,
            max_connections,
            "MQTT gateway started"
        );
    }

    fn spawn_heartbeat(&self, declarations: Vec<(String, Option<String>)>, registered: bool) {
        let heartbeat_interval = self.config.edge.heartbeat_interval();
        let cloud_client = self.replicator.cloud_client().clone();
        let registrar = self.registrar.clone();
        let edge_name = self.config.edge.edge_name.clone();
        let config_version = self.config_version.clone();
        tokio::spawn(async move {
            Self::run_heartbeat_loop(
                &edge_name,
                heartbeat_interval,
                cloud_client,
                registrar,
                declarations,
                config_version,
                registered,
            )
            .await;
        });
    }

    /// Background heartbeat loop.
    ///
    /// While not registered (cloud unreachable at boot, or the cloud no longer
    /// knows this edge), retries `RegisterEdge` with backoff (1 s doubling up
    /// to `interval`). Once registered, pings the cluster every `interval`
    /// with our `config_version` and applies reported changes.
    async fn run_heartbeat_loop(
        edge_name: &str,
        interval: std::time::Duration,
        cloud_client: Arc<EdgeCloudClient>,
        registrar: Arc<Registrar>,
        declarations: Vec<(String, Option<String>)>,
        config_version: Arc<AtomicU64>,
        mut registered: bool,
    ) {
        info!(
            edge_name = %edge_name,
            interval_ms = interval.as_millis() as u64,
            registered,
            "starting edge heartbeat loop"
        );
        const FIRST_RETRY: Duration = Duration::from_secs(1);
        let mut backoff = FIRST_RETRY;

        loop {
            if !registered {
                tokio::time::sleep(backoff.min(interval)).await;
                match cloud_client
                    .register_edge(edge_name, declarations.clone())
                    .await
                {
                    Ok(response) => {
                        config_version.store(response.config_version, Ordering::Relaxed);
                        registrar.apply_registration(&response).await;
                        let failed = response.failed_topics();
                        if failed.is_empty() {
                            registered = true;
                            backoff = FIRST_RETRY;
                            info!(edge_name = %edge_name, "registered with the cloud, replication can start");
                        } else {
                            // Keep retrying: heartbeats never revisit a topic
                            // the cluster rejected.
                            backoff = (backoff * 2).min(interval);
                            warn!(
                                failed = ?failed,
                                retry_in_ms = backoff.as_millis() as u64,
                                "the cluster rejected some topics (does namespace '{}' exist?), retrying registration",
                                edge_name
                            );
                        }
                    }
                    Err(e) => {
                        backoff = (backoff * 2).min(interval);
                        warn!(
                            error = %e,
                            retry_in_ms = backoff.as_millis() as u64,
                            "edge registration failed, retrying"
                        );
                    }
                }
                continue;
            }

            tokio::time::sleep(interval).await;

            let current_version = config_version.load(Ordering::Relaxed);
            match cloud_client
                .edge_heartbeat(edge_name, current_version)
                .await
            {
                Ok(response) if !response.changed => {
                    // Fast path: nothing changed
                }
                Ok(response) => {
                    info!(
                        old_version = current_version,
                        new_version = response.config_version,
                        changes = response.changes.len(),
                        "heartbeat detected changes from cluster"
                    );
                    registrar.apply_heartbeat_changes(&response.changes).await;
                    config_version.store(response.config_version, Ordering::Relaxed);
                }
                Err(e) if is_not_found(&e) => {
                    warn!(
                        error = %e,
                        "the cloud no longer knows this edge, registering again"
                    );
                    registered = false;
                }
                Err(e) => {
                    warn!(
                        error = %e,
                        "heartbeat failed, will retry next interval"
                    );
                }
            }
        }
    }

    /// Access the replicator (needed by BrokerService for topic create/delete).
    pub fn replicator(&self) -> &Arc<EdgeReplicator> {
        &self.replicator
    }

    /// Get the edge name from config.
    pub fn edge_name(&self) -> &str {
        &self.config.edge.edge_name
    }

    /// The Danube topics of the MQTT mappings.
    pub fn mqtt_danube_topics(&self) -> Vec<String> {
        self.config.mqtt_danube_topics()
    }

    /// Get the readiness tracker (for testing or external queries).
    pub fn readiness(&self) -> &TopicReadiness {
        &self.readiness
    }
}

/// `true` if `err` is a gRPC `NotFound` (e.g. the cloud lost this edge's state).
fn is_not_found(err: &anyhow::Error) -> bool {
    err.downcast_ref::<tonic::Status>()
        .is_some_and(|s| s.code() == tonic::Code::NotFound)
}

/// Change types returned by the cluster heartbeat.
/// These mirror the proto `EdgeChangeType` enum but are used in the
/// edge service logic without proto dependency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeChangeType {
    SchemaUpdated,
    SchemaRemoved,
    TopicRemoved,
}

/// Parsed heartbeat response used by the edge service.
#[derive(Debug, Clone)]
pub struct HeartbeatResponse {
    pub changed: bool,
    pub config_version: u64,
    pub changes: Vec<HeartbeatChange>,
}

/// A single change from a heartbeat response.
#[derive(Debug, Clone)]
pub struct HeartbeatChange {
    pub topic_name: String,
    pub change_type: EdgeChangeType,
    pub schema: Option<ResolvedSchemaInfo>,
}

/// Resolved schema info from the cluster (used in both RegisterEdge and heartbeat).
#[derive(Debug, Clone)]
pub struct ResolvedSchemaInfo {
    pub subject: String,
    pub schema_id: u64,
    pub schema_version: u32,
    pub schema_type: String,
    pub schema_definition: Vec<u8>,
    pub fingerprint: String,
}

/// Registration response from the cluster.
#[derive(Debug, Clone)]
pub struct RegisterEdgeResult {
    pub config_version: u64,
    pub topics: Vec<TopicRegistrationInfo>,
}

impl RegisterEdgeResult {
    /// Topics the cluster could not register (for example its namespace did
    /// not exist yet). Heartbeats never retry them, so the edge keeps calling
    /// `RegisterEdge` until this is empty.
    pub fn failed_topics(&self) -> Vec<&str> {
        self.topics
            .iter()
            .filter(|t| !t.error.is_empty())
            .map(|t| t.topic_name.as_str())
            .collect()
    }
}

/// Per-topic result from RegisterEdge.
#[derive(Debug, Clone)]
pub struct TopicRegistrationInfo {
    pub topic_name: String,
    pub topic_created: bool,
    pub schema_resolved: bool,
    pub schema: Option<ResolvedSchemaInfo>,
    pub error: String,
}
