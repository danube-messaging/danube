mod admin;
mod audit;
mod broker_metrics;
mod broker_server;
mod broker_service;
mod cli;
mod consumer;
mod danube_service;
mod dispatcher;
mod edge_service;
mod lakehouse;
mod log_ring;
mod message;
mod metadata_storage;
mod policies;
mod producer;
mod rate_limiter;
mod replicator;
mod resources;
mod security;
mod service_configuration;
mod storage_configuration;
mod stream_intent;
mod subscription;
mod subscription_config_watcher;
mod telemetry_ring;
mod topic;
mod topic_cluster;
mod topic_control;
mod topic_registry;
mod topic_schema_binding;
mod utils;

use std::{path::Path, sync::Arc};

use crate::{
    broker_metrics::init_metrics,
    broker_service::BrokerService,
    cli::up::{BrokerMode, DataDirState, Membership, UpOptions},
    cli::Command,
    danube_service::{ClusterServices, DanubeService, LeaderElection, LoadManager},
    resources::{Resources, LEADER_ELECTION_PATH},
    service_configuration::ServiceConfiguration,
    storage_configuration::{
        LocalRetentionNode, ObjectStoreNode, SharedFsDurableNode, StorageConfig, WalNode,
        WriteBufferNode,
    },
};

use anyhow::{Context, Result};
use danube_edge::edge_service::EdgeService;
use danube_edge::replicator::replicator::EdgeReplicator;
use danube_persistent_storage::valkey::config::{WaitTimeoutPolicy, WriteBufferConfig};
use danube_persistent_storage::wal::WalConfig;
use danube_persistent_storage::{
    ObjectStoreBackend, ObjectStoreConfig, RetentionConfig, StorageFactory, StorageFactoryConfig,
};
use danube_raft::node::{RaftNode, RaftNodeConfig};
use danube_raft::BootstrapResult;
use std::collections::HashMap;
use std::{net::SocketAddr, path::PathBuf};

use crate::metadata_storage::MetadataStorage;

use tracing::info;
use tracing_subscriber;

/// Logging profile per command family.
enum LogProfile {
    /// `danube up`: broker logs + in-memory ring buffer (served to the admin API).
    Node,
    /// `danube mcp` / `danube console`: long-running tools, info level for the admin crate.
    Service,
    /// One-shot client commands: warnings only, so command output stays clean.
    Client,
}

fn init_logging(profile: LogProfile) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::Layer;

    let default_filter = match profile {
        LogProfile::Node => {
            "warn,danube_broker=info,danube_raft=info,danube_persistent_storage=info,danube_client=info"
        }
        LogProfile::Service => "warn,danube_admin=info",
        LogProfile::Client => "warn",
    };
    macro_rules! fmt_layer {
        () => {
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter)),
                )
        };
    }

    match profile {
        LogProfile::Node => {
            let log_ring = log_ring::LogRingHandle::global();
            tracing_subscriber::registry()
                .with(log_ring.layer())
                .with(fmt_layer!())
                .init();
        }
        LogProfile::Service | LogProfile::Client => {
            tracing_subscriber::registry().with(fmt_layer!()).init();
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cli = cli::parse();
    let Some(command) = cli.command else {
        cli::print_overview();
        return Ok(());
    };

    use danube_admin::cli as admin_cli;
    match command {
        Command::Up(up) => {
            init_logging(LogProfile::Node);
            run_node(up.into()).await
        }
        Command::Mcp(args) => {
            init_logging(LogProfile::Service);
            danube_admin::run_mcp(args).await
        }
        Command::Console(args) => {
            init_logging(LogProfile::Service);
            danube_admin::run_console(args).await
        }
        Command::Produce(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::produce::handle(cmd).await
        }
        Command::Consume(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::consume::handle(cmd).await
        }
        Command::Topic(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::topics::handle(cmd).await
        }
        Command::Namespace(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::namespaces::handle(cmd).await
        }
        Command::Schema(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::schemas::handle(cmd).await
        }
        Command::Cluster(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::cluster::handle(cmd).await
        }
        Command::Broker(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::brokers::handle(cmd).await
        }
        Command::Edge(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::edges::handle(cmd).await
        }
        Command::Auth(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::security::handle(cmd).await
        }
        Command::Apply(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::apply::handle(cmd).await
        }
        Command::Context(cmd) => {
            init_logging(LogProfile::Client);
            admin_cli::context::handle(cmd).await
        }
        Command::Completions(args) => {
            cli::print_completions(args.shell);
            Ok(())
        }
        Command::Version => {
            cli::print_version();
            Ok(())
        }
    }
}

/// `danube up <MODE>`: resolve configuration, run safety checks, boot the node.
async fn run_node(args: UpOptions) -> Result<()> {
    // Inspect the data directory before anything writes to it and refuse to
    // reuse a directory that was initialised by a different mode.
    let data_dir_state = cli::up::inspect_data_dir(Path::new(&args.data_dir), args.mode)?;

    // Build ServiceConfiguration based on mode (zero-YAML by default)
    let data_dir = args.data_dir.as_str();
    let mut service_config: ServiceConfiguration = match &args.mode {
        BrokerMode::Standalone => ServiceConfiguration::standalone(Path::new(data_dir))?,
        BrokerMode::Cluster => ServiceConfiguration::cluster_zero_yaml(Path::new(data_dir))?,
        BrokerMode::Edge => ServiceConfiguration::edge_zero_yaml(
            Path::new(data_dir),
            args.edge_name.clone(),
            args.cloud_endpoint
                .clone()
                .unwrap_or_else(|| "http://127.0.0.1:6650".to_string()),
            args.mqtt_addr.clone(),
            args.cloud_token.clone(),
        )?,
    };

    service_config.node_role = args.node_role;

    if let Some(ref recovery_path) = args.recovery_config {
        service_config.apply_recovery_config(Path::new(recovery_path))?;
        tracing::warn!(recovery_config = %recovery_path, "applied local break-glass recovery configuration override");
    }
    if let Some(ref mapping_path) = args.edge_config {
        service_config.apply_edge_mapping_file(Path::new(mapping_path))?;
    }

    if let Some(ref wal_dir) = args.wal_dir {
        service_config.storage.set_local_wal_root(wal_dir.clone());
    }

    if args.tls_cert.is_some() || args.tls_key.is_some() || args.ca_cert.is_some() {
        let cert_file = args.tls_cert.clone().ok_or_else(|| {
            anyhow::anyhow!("--tls-cert is required when configuring TLS via CLI flags")
        })?;
        let key_file = args.tls_key.clone().ok_or_else(|| {
            anyhow::anyhow!("--tls-key is required when configuring TLS via CLI flags")
        })?;
        let ca_file = args.ca_cert.clone().ok_or_else(|| {
            anyhow::anyhow!("--ca-cert is required when configuring TLS via CLI flags")
        })?;
        service_config.auth.tls = Some(crate::security::config::TlsConfig {
            cert_file,
            key_file,
            ca_file,
        });
    }

    if let Some(ref secret_key) = args.jwt_secret {
        service_config.auth.jwt = Some(crate::security::config::JwtConfig {
            secret_key: secret_key.clone(),
            issuer: "danube-auth".to_string(),
            expiration_time: 3600,
        });
    }

    if !args.super_admins.is_empty() {
        service_config.auth.super_admins = args.super_admins.clone();
    }

    let mut auto_tls_provisioned = None;
    if let Some(auth_mode) = args.auth {
        match auth_mode {
            cli::up::AuthMode::None => {
                service_config.auth.mode = crate::security::config::AuthMode::None;
                service_config.broker_url =
                    service_config.broker_url.replace("https://", "http://");
                service_config.connect_url =
                    service_config.connect_url.replace("https://", "http://");
            }
            cli::up::AuthMode::Tls => {
                service_config.auth.mode = crate::security::config::AuthMode::Tls;
                service_config.broker_url =
                    service_config.broker_url.replace("http://", "https://");
                service_config.connect_url =
                    service_config.connect_url.replace("http://", "https://");
            }
            cli::up::AuthMode::AutoTls if args.dry_run => {
                // Dry run: report TLS without generating certificates in the data dir.
                service_config.auth.mode = crate::security::config::AuthMode::Tls;
                service_config.broker_url =
                    service_config.broker_url.replace("http://", "https://");
                service_config.connect_url =
                    service_config.connect_url.replace("http://", "https://");
            }
            cli::up::AuthMode::AutoTls => {
                let mut san_hosts = Vec::new();
                for candidate in [
                    args.advertised_addr.as_deref(),
                    args.connect_url.as_deref(),
                    args.broker_addr.as_deref(),
                ]
                .into_iter()
                .flatten()
                {
                    let stripped = candidate
                        .trim_start_matches("http://")
                        .trim_start_matches("https://");
                    if let Some(host) = stripped.split(':').next() {
                        if !host.is_empty() {
                            san_hosts.push(host.to_string());
                        }
                    }
                }
                san_hosts.push(service_config.broker_addr.ip().to_string());

                crate::security::auto_tls::ensure_shared_ca_for_multi_node(
                    Path::new(data_dir),
                    args.join || !args.seed_nodes.is_empty(),
                )?;

                let provisioned = crate::security::auto_tls::provision_local_auto_tls(
                    Path::new(data_dir),
                    &san_hosts,
                )?;
                tracing::info!(
                    bootstrap_token = %provisioned.bootstrap_token_path.display(),
                    "provisioned auto-TLS Cluster CA, node cert, and bootstrap_admin.token"
                );
                service_config.auth.mode = crate::security::config::AuthMode::Tls;
                service_config.auth.tls = Some(provisioned.tls.clone());
                if service_config.auth.jwt.is_none() {
                    service_config.auth.jwt = Some(provisioned.jwt.clone());
                }
                if !service_config
                    .auth
                    .super_admins
                    .iter()
                    .any(|s| s == crate::security::auto_tls::BOOTSTRAP_ADMIN_SUBJECT)
                {
                    service_config
                        .auth
                        .super_admins
                        .push(crate::security::auto_tls::BOOTSTRAP_ADMIN_SUBJECT.to_string());
                }
                service_config.broker_url =
                    service_config.broker_url.replace("http://", "https://");
                service_config.connect_url =
                    service_config.connect_url.replace("http://", "https://");
                auto_tls_provisioned = Some((provisioned, san_hosts));
            }
        }
    }

    service_config.admin_tls = matches!(
        service_config.auth.mode,
        crate::security::config::AuthMode::Tls
    ) && service_config.auth.tls.is_some();

    // If `broker_addr` is provided via command-line args, override the value from the config file
    if let Some(broker_addr) = args.broker_addr.clone() {
        let broker_address: SocketAddr = broker_addr
            .parse()
            .context(format!("Failed to parse --listen address: {}", broker_addr))?;
        service_config.broker_addr = broker_address;
        // When no advertised_listeners configured, broker_url/connect_url must follow broker_addr
        if !service_config.proxy_enabled {
            // Preserve the scheme already set by TryFrom (based on auth mode)
            let scheme = if service_config.broker_url.starts_with("https://") {
                "https"
            } else {
                "http"
            };
            let url = format!("{}://{}", scheme, broker_address);
            service_config.broker_url = url.clone();
            service_config.connect_url = url;
        }
    }

    // If "advertised_addr" is provided via command-line args, override broker_url and connect_url
    // (simple K8s case: sets both to the same value, no proxy)
    if let Some(advertised_addr) = args.advertised_addr.clone() {
        let scheme = if service_config.broker_url.starts_with("https://") {
            "https"
        } else {
            "http"
        };
        let url = if advertised_addr.contains("://") {
            advertised_addr
        } else {
            format!("{}://{}", scheme, advertised_addr)
        };
        service_config.broker_url = url.clone();
        service_config.connect_url = url;
        service_config.proxy_enabled = false;
    }

    // If "connect_url" is provided, override connect_url only (proxy/ingress mode).
    // When connect_url differs from broker_url, proxy mode is enabled.
    if let Some(connect_url) = args.connect_url.clone() {
        let scheme = if service_config.broker_url.starts_with("https://") {
            "https"
        } else {
            "http"
        };
        let url = if connect_url.contains("://") {
            connect_url
        } else {
            format!("{}://{}", scheme, connect_url)
        };
        service_config.proxy_enabled = service_config.broker_url != url;
        service_config.connect_url = url;
    }

    // If `admin_addr` is provided via command-line args, override the value from the config file.
    // Otherwise in zero-YAML mode, keep admin_addr aligned with broker_addr for single-port multiplexing.
    if let Some(admin_addr) = args.admin_addr.clone() {
        let admin_address: SocketAddr = admin_addr.parse().context(format!(
            "Failed to parse --admin-listen address: {}",
            admin_addr
        ))?;
        service_config.admin_addr = admin_address;
    } else if args.recovery_config.is_none() {
        service_config.admin_addr = service_config.broker_addr;
    }

    // If `prom_exporter` is provided via command-line args, override the value from the config file
    if let Some(prom_exporter) = args.prom_exporter.clone() {
        let prom_address: SocketAddr = prom_exporter.parse().context(format!(
            "Failed to parse --metrics-listen address: {}",
            prom_exporter
        ))?;
        service_config.prom_exporter = Some(prom_address);
    }

    if !args.seed_nodes.is_empty() {
        service_config.meta_store.seed_nodes = args.seed_nodes.clone();
    }

    service_config.raft_port = args.raft_port as usize;

    // ── Startup summary, safety warnings and dry run ──
    {
        let view = cli::up::ResolvedView {
            listen: service_config.broker_addr.to_string(),
            admin: if service_config.admin_addr == service_config.broker_addr {
                format!("{} (shared with listen)", service_config.admin_addr)
            } else {
                service_config.admin_addr.to_string()
            },
            advertised: &service_config.broker_url,
            connect_url: &service_config.connect_url,
            metrics: service_config.prom_exporter.map(|a| a.to_string()),
            auth: format!("{:?}", service_config.auth.mode).to_ascii_lowercase(),
            wal_root: service_config
                .storage
                .local_wal_root()
                .map(str::to_string)
                .unwrap_or_else(|| "-".to_string()),
            edge_mappings: service_config.edge_mapping_lines(),
        };
        eprintln!("{}", cli::up::render_summary(&args, &data_dir_state, &view));
    }
    if args.dry_run {
        return Ok(());
    }
    if data_dir_state != DataDirState::Existing {
        cli::up::write_node_marker(Path::new(data_dir), args.mode)?;
    }
    if args.membership == Membership::Implicit && data_dir_state == DataDirState::Fresh {
        tracing::warn!(
            "bootstrapping a new single-node cluster (no --seed-nodes, --join or --single-node given)"
        );
    }

    // =========================================================================
    // Initialize the Raft metadata storage layer
    // =========================================================================
    // node_id is auto-generated on first boot and persisted in {data_dir}/node_id
    let meta_cfg = &service_config.meta_store;
    let raft_addr: SocketAddr = format!(
        "{}:{}",
        service_config.broker_addr.ip(),
        service_config.raft_port
    )
    .parse()
    .context("Failed to parse raft_addr")?;

    // Derive the advertised Raft address from the broker's advertised hostname.
    // In Docker, broker_url is e.g. "http://broker1:6650" → advertised raft addr = "broker1:7650".
    // On localhost (0.0.0.0), this stays None and falls back to raft_addr.
    let advertised_raft_addr = {
        let url = &service_config.broker_url;
        if let Some(rest) = url
            .strip_prefix("http://")
            .or_else(|| url.strip_prefix("https://"))
        {
            let host: &str = rest.split(':').next().unwrap_or("");
            if !host.is_empty() && host != "0.0.0.0" && host != "127.0.0.1" {
                Some(format!("{}:{}", host, service_config.raft_port))
            } else {
                None
            }
        } else {
            None
        }
    };

    // Build Raft TLS config from broker auth config
    let raft_tls = if service_config.auth.is_tls_enabled() {
        let tls = service_config.auth.tls.as_ref().unwrap();
        let cert_pem = std::fs::read(&tls.cert_file)
            .unwrap_or_else(|e| panic!("failed to read TLS cert {}: {}", tls.cert_file, e));
        let key_pem = std::fs::read(&tls.key_file)
            .unwrap_or_else(|e| panic!("failed to read TLS key {}: {}", tls.key_file, e));
        let ca_pem = std::fs::read(&tls.ca_file)
            .unwrap_or_else(|e| panic!("failed to read TLS CA {}: {}", tls.ca_file, e));
        Some(danube_raft::RaftTlsConfig {
            cert_pem,
            key_pem,
            ca_pem,
        })
    } else {
        None
    };

    let raft_node = RaftNode::start(RaftNodeConfig {
        data_dir: (&meta_cfg.data_dir).into(),
        raft_addr,
        advertised_addr: advertised_raft_addr,
        ttl_check_interval: std::time::Duration::from_secs(5),
        tls: raft_tls,
    })
    .await?;

    let node_id = raft_node.node_id;
    info!(node_id, %raft_addr, "Raft metadata store initialized");

    let (was_restart, join_cluster) = if args.join {
        // --join mode (manual override): skip bootstrap, node will be added to
        // an existing cluster via `danube cluster node add` + `danube cluster node promote`
        info!(
            node_id,
            "starting in --join mode (waiting to be added to cluster via admin CLI)"
        );
        (false, true)
    } else {
        // Bootstrap the cluster (config-driven, NATS-style):
        //   - seed_nodes empty  → single-node auto-init (zero config)
        //   - seed_nodes present → discovers peers, lowest node_id initializes
        //   - seed_nodes present + peers have leader → auto-join (scale-up)
        let result = raft_node
            .bootstrap_cluster(
                &raft_node.advertised_addr,
                &service_config.meta_store.seed_nodes,
            )
            .await?;
        match result {
            BootstrapResult::Restart => (true, false),
            BootstrapResult::Initialized => (false, false),
            BootstrapResult::JoinExisting => (false, true),
        }
    };

    let raft_handle = raft_node.raft.clone();
    let leadership_handle = raft_node.leadership_handle();
    let advertised_raft_addr_str = raft_node.advertised_addr.clone();
    let metadata_store = MetadataStorage::Raft(std::sync::Arc::new(raft_node.store));

    let store_arc: Arc<dyn danube_core::metadata::MetadataStore> = Arc::new(metadata_store.clone());
    if let Some((ref provisioned, ref san_hosts)) = auto_tls_provisioned {
        if let Some(cluster_jwt_secret) = crate::security::auto_tls::sync_cluster_ca_with_raft(
            store_arc.as_ref(),
            Path::new(data_dir),
            provisioned,
            san_hosts,
        )
        .await?
        {
            if let Some(ref mut jwt_cfg) = service_config.auth.jwt {
                jwt_cfg.secret_key = cluster_jwt_secret.into();
            }
        }
    }
    if args.mode == BrokerMode::Cluster && !was_restart && !join_cluster {
        let bootstrap_doc = serde_json::json!({
            "cluster_name": service_config.cluster_name,
            "bootstrap_namespaces": service_config.bootstrap_namespaces,
            "auto_create_topics": service_config.auto_create_topics,
            "policies": service_config.policies,
            "zero_yaml": true,
        });
        if let Err(err) = danube_core::metadata::MetadataStore::put(
            &metadata_store,
            "/cluster/config/bootstrap",
            bootstrap_doc,
            danube_core::metadata::MetaOptions::None,
        )
        .await
        {
            tracing::debug!(error = %err, "deferred /cluster/config/bootstrap write (not leader)");
        }
    }
    let mut storage_factory_config =
        build_storage_factory_config(&service_config.storage, &service_config.meta_store.data_dir);
    if args.mode == BrokerMode::Edge {
        // The edge holds the only copy until replicated, and QoS 1 PUBACK
        // waits for the WAL write: fsync by default (ADR 0012).
        let sync_mode = match args.mqtt_durability {
            cli::up::MqttDurability::Fsync => danube_persistent_storage::WalSyncMode::FsyncBatch,
            cli::up::MqttDurability::OsCache => {
                danube_persistent_storage::WalSyncMode::OsCacheFlush
            }
        };
        info!(mode = ?sync_mode, "edge WAL sync mode (QoS 1 PUBACK waits for it)");
        storage_factory_config = storage_factory_config.with_wal_sync_mode(sync_mode);
    }
    let storage_factory = StorageFactory::new(storage_factory_config, store_arc);
    // Recovery needs to know which broker it runs on to tell its own sealed topics apart.
    storage_factory.set_local_broker_id(node_id);

    // convenient functions to handle the metadata and configurations required
    // for managing the cluster, namespaces & topics
    let resources = Resources::new(
        metadata_store.clone(),
        match args.mode {
            BrokerMode::Cluster => Some(leadership_handle.clone()),
            _ => None,
        },
        service_config.auth.super_admins.clone(),
    );

    // The broker_id IS the Raft node_id — a single stable identity.
    let broker_id = node_id;

    // Edge mode: create the EdgeService (owns replicator + MQTT gateway)
    let edge_service = if args.mode == BrokerMode::Edge {
        let edge_config = service_config
            .edge_config
            .as_ref()
            .expect("edge_config required in edge mode");

        let mut inline = edge_config.inline.clone();
        ServiceConfiguration::override_min_free_disk(&mut inline, args.min_free_disk);
        ServiceConfiguration::override_cloud_tls(&mut inline, &args.cloud_tls);
        ServiceConfiguration::override_mqtt_security(
            &mut inline,
            &args.mqtt_security,
            args.mqtt_addr.as_deref(),
        );
        let wal_dir = service_config
            .storage
            .local_wal_root()
            .map(std::path::PathBuf::from);
        let edge_svc = EdgeService::new(
            inline,
            storage_factory.clone(),
            Arc::new(metadata_store.clone()),
            edge_config.token_override.clone(),
            wal_dir,
        )
        .await
        .context("failed to create EdgeService")?;

        Some(Arc::new(edge_svc))
    } else {
        None
    };

    // Extract edge replicator for BrokerService (topic create/delete coordination)
    let edge_replicator: Option<Arc<EdgeReplicator>> =
        edge_service.as_ref().map(|es| es.replicator().clone());

    // the broker service, is responsible to reliable deliver the messages from producers to consumers.
    let broker_service = BrokerService::new(
        broker_id,
        args.mode.clone(),
        resources.clone(),
        storage_factory,
        service_config.auto_create_topics,
        edge_replicator,
        service_config.default_max_unacked_messages,
    );

    // Init metrics with or without prometheus exporter
    if let Some(prometheus_exporter) = service_config.prom_exporter.clone() {
        init_metrics(Some(prometheus_exporter), broker_id);
    } else {
        init_metrics(None, broker_id);
    }

    // Periodically snapshot metrics every 10s into the 1-hour in-memory telemetry ring buffer
    let telemetry_store = telemetry_ring::BrokerTelemetryStore::global();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
        loop {
            interval.tick().await;
            telemetry_store.record_sample();
        }
    });

    let broker: Arc<BrokerService> = Arc::new(broker_service);

    let broker_addr = service_config.broker_addr;
    info!(
        broker_addr = %broker_addr,
        broker_id = %broker_id,
        mode = ?args.mode,
        "initializing Danube message broker service"
    );

    // =========================================================================
    // Mode dispatch: build ClusterServices only in cluster mode
    // =========================================================================

    let cluster_services = match args.mode {
        BrokerMode::Cluster => {
            // Raft-based leader election: the Raft leader is the cluster leader.
            let leader_election_service = LeaderElection::new(
                leadership_handle.clone(),
                metadata_store.clone(),
                LEADER_ELECTION_PATH,
                broker_id,
            );

            // Load Manager, monitor and distribute load across brokers.
            let (assignment_strategy, rebalancing_config) =
                if let Some(ref lm_config) = service_config.load_manager {
                    (
                        lm_config.assignment_strategy.clone(),
                        Some(lm_config.rebalancing.clone()),
                    )
                } else {
                    (Default::default(), None)
                };

            let load_manager = LoadManager::with_config(
                broker_id,
                metadata_store.clone(),
                assignment_strategy,
                rebalancing_config,
            );
            if let Some(ref lm_config) = service_config.load_manager {
                load_manager
                    .set_load_report_interval_seconds(lm_config.load_report_interval_seconds);
            }

            Some(ClusterServices {
                leader_election: leader_election_service,
                load_manager,
                raft: raft_handle,
                leadership: leadership_handle,
                raft_addr: advertised_raft_addr_str,
                join_cluster,
                was_restart,
            })
        }
        BrokerMode::Standalone => None,
        BrokerMode::Edge => None,
    };

    // DanubeService coordinate and start all the services
    let mut danube = DanubeService::new(
        broker_id,
        args.mode.clone(),
        Arc::clone(&broker),
        service_config,
        metadata_store,
        resources,
        edge_service,
    );

    danube
        .start(cluster_services)
        .await
        .expect("Danube Message Broker service unable to start");

    info!(
        broker_addr = %broker_addr,
        broker_id = %broker_id,
        "Danube message broker service started successfully"
    );

    Ok(())
}

fn build_storage_factory_config(
    storage: &StorageConfig,
    metadata_data_dir: &str,
) -> StorageFactoryConfig {
    let base = match storage {
        StorageConfig::Local {
            local_wal_root,
            metadata_prefix,
            local_retention,
            wal,
            ..
        } => StorageFactoryConfig::local(
            build_wal_config(Some(local_wal_root.clone()), wal),
            metadata_prefix
                .clone()
                .unwrap_or_else(|| "/danube".to_string()),
            build_local_retention_config(local_retention.as_ref()),
        ),
        StorageConfig::SharedFs {
            local_wal_root,
            metadata_prefix,
            durable,
            local_retention,
            wal,
            ..
        } => StorageFactoryConfig::shared_fs(
            build_wal_config(
                Some(resolve_local_wal_root(
                    local_wal_root.as_ref(),
                    metadata_data_dir,
                    "shared-fs-cache",
                )),
                wal,
            ),
            metadata_prefix
                .clone()
                .unwrap_or_else(|| "/danube".to_string()),
            resolve_shared_fs_durable_root(durable.as_ref()),
            build_local_retention_config(local_retention.as_ref()),
        ),
        StorageConfig::ObjectStore {
            local_wal_root,
            metadata_prefix,
            durable,
            local_retention,
            wal,
            ..
        } => StorageFactoryConfig::object_store(
            build_wal_config(
                Some(resolve_local_wal_root(
                    local_wal_root.as_ref(),
                    metadata_data_dir,
                    "object-store-cache",
                )),
                wal,
            ),
            metadata_prefix
                .clone()
                .unwrap_or_else(|| "/danube".to_string()),
            resolve_object_store_config(durable.as_ref()),
            build_local_retention_config(local_retention.as_ref()),
        ),
    };

    // Apply write_buffer config if present
    let write_buffer_node = match storage {
        StorageConfig::Local { write_buffer, .. } => write_buffer.as_ref(),
        StorageConfig::SharedFs { write_buffer, .. } => write_buffer.as_ref(),
        StorageConfig::ObjectStore { write_buffer, .. } => write_buffer.as_ref(),
    };

    if let Some(wb) = write_buffer_node {
        base.with_write_buffer(build_write_buffer_config(wb))
    } else {
        base
    }
}

fn build_wal_config(root: Option<String>, wal: &WalNode) -> WalConfig {
    WalConfig {
        dir: root.or_else(|| wal.dir.clone()).map(Into::into),
        file_name: wal.file_name.clone(),
        cache_capacity: wal.cache_capacity(),
        flush_interval_ms: wal.file_sync().and_then(|f| f.interval_ms),
        flush_max_batch_bytes: wal.file_sync().and_then(|f| f.max_batch_bytes),
        rotate_max_bytes: wal.rotate_max_bytes(),
        rotate_max_seconds: wal.rotate_max_hours().map(|h| h.saturating_mul(3600)),
        ..Default::default()
    }
}

fn build_local_retention_config(
    local_retention: Option<&LocalRetentionNode>,
) -> Option<RetentionConfig> {
    local_retention.map(|ret| RetentionConfig {
        check_interval_minutes: ret.check_interval_minutes.unwrap_or(5),
        time_minutes: ret.time_minutes,
        size_mb: ret.size_mb,
    })
}

fn resolve_local_wal_root(
    local_wal_root: Option<&String>,
    metadata_data_dir: &str,
    suffix: &str,
) -> String {
    if let Some(local_wal_root) = local_wal_root {
        return local_wal_root.clone();
    }
    let mut base = PathBuf::from(metadata_data_dir);
    if base.file_name().is_some() {
        base.pop();
    }
    base.push(suffix);
    base.to_string_lossy().into_owned()
}

fn resolve_shared_fs_durable_root(durable: Option<&SharedFsDurableNode>) -> String {
    durable
        .map(|cfg| cfg.root.clone())
        .expect("shared_fs storage requires durable.root")
}

fn resolve_object_store_config(durable: Option<&ObjectStoreNode>) -> ObjectStoreConfig {
    object_store_node_to_config(durable.expect("object_store storage requires durable backend"))
}

fn object_store_node_to_config(cfg: &ObjectStoreNode) -> ObjectStoreConfig {
    match cfg {
        ObjectStoreNode::S3 {
            root,
            region,
            endpoint,
            access_key,
            secret_key,
            profile,
            role_arn,
            session_token,
            anonymous,
            virtual_host_style,
        } => {
            let mut options = HashMap::new();
            if let Some(v) = region {
                options.insert("region".into(), v.clone());
            }
            if let Some(v) = endpoint {
                options.insert("endpoint".into(), v.clone());
            }
            if let Some(v) = access_key {
                options.insert("access_key".into(), v.clone());
            }
            if let Some(v) = secret_key {
                options.insert("secret_key".into(), v.clone());
            }
            if let Some(v) = profile {
                options.insert("profile".into(), v.clone());
            }
            if let Some(v) = role_arn {
                options.insert("role_arn".into(), v.clone());
            }
            if let Some(v) = session_token {
                options.insert("session_token".into(), v.clone());
            }
            if let Some(v) = anonymous {
                options.insert("anonymous".into(), v.to_string());
            }
            if let Some(v) = virtual_host_style {
                options.insert("virtual_host_style".into(), v.to_string());
            }
            ObjectStoreConfig::new(ObjectStoreBackend::S3, root.clone()).with_options(options)
        }
        ObjectStoreNode::Gcs {
            root,
            project,
            credentials_json,
            credentials_path,
        } => {
            let mut options = HashMap::new();
            if let Some(v) = project {
                options.insert("project".into(), v.clone());
            }
            if let Some(v) = credentials_json {
                options.insert("credentials_json".into(), v.clone());
            }
            if let Some(v) = credentials_path {
                options.insert("credentials_path".into(), v.clone());
            }
            ObjectStoreConfig::new(ObjectStoreBackend::Gcs, root.clone()).with_options(options)
        }
        ObjectStoreNode::Azblob {
            root,
            endpoint,
            account_name,
            account_key,
        } => {
            let mut options = HashMap::new();
            if let Some(v) = endpoint {
                options.insert("endpoint".into(), v.clone());
            }
            if let Some(v) = account_name {
                options.insert("account_name".into(), v.clone());
            }
            if let Some(v) = account_key {
                options.insert("account_key".into(), v.clone());
            }
            ObjectStoreConfig::new(ObjectStoreBackend::Azblob, root.clone()).with_options(options)
        }
    }
}

fn build_write_buffer_config(node: &WriteBufferNode) -> WriteBufferConfig {
    WriteBufferConfig {
        endpoints: node.endpoints.clone(),
        wait_replicas: node.wait_replicas.unwrap_or(1),
        wait_timeout_ms: node.wait_timeout_ms.unwrap_or(100),
        on_wait_timeout: node
            .on_wait_timeout
            .as_deref()
            .map(WaitTimeoutPolicy::from_str_lossy)
            .unwrap_or_default(),
        max_cached_closed_segments: node.max_cached_closed_segments.unwrap_or(5),
    }
}
