//! Resolved `danube up` options consumed by the boot sequence.

use super::*;

// ─── Resolved options consumed by the boot sequence ─────────────────────────

/// MQTT TLS and device-auth flags of `up edge`. `None`: keep the config's
/// value (a `--recovery-config` `mqtt` section, or the default).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct MqttSecurityFlags {
    pub(crate) tls: Option<danube_edge::config::MqttTls>,
    pub(crate) auth: Option<danube_edge::config::MqttAuthMode>,
    pub(crate) jwt_secret: Option<danube_core::secret::Secret>,
    pub(crate) allowed_topics: Option<String>,
}

impl MqttSecurityFlags {
    /// The MQTT listen address when --mqtt-listen is not given.
    pub(crate) fn default_listen(&self) -> &'static str {
        if self.tls.is_some() {
            "0.0.0.0:8883"
        } else {
            "0.0.0.0:1883"
        }
    }
}

/// How cluster membership was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Membership {
    /// Not a cluster node (standalone / edge).
    NotApplicable,
    /// Explicit `--single-node`.
    SingleNode,
    /// No membership flag given - falls back to single-node bootstrap.
    Implicit,
    /// `--seed-nodes`.
    Seeds,
    /// `--join`.
    Join,
}

/// Fully resolved `danube up` options.
#[derive(Debug)]
pub(crate) struct UpOptions {
    pub(crate) mode: BrokerMode,
    pub(crate) data_dir: String,
    pub(crate) data_dir_defaulted: bool,
    pub(crate) wal_dir: Option<String>,
    pub(crate) node_role: NodeRole,
    pub(crate) broker_addr: Option<String>,
    pub(crate) admin_addr: Option<String>,
    pub(crate) prom_exporter: Option<String>,
    pub(crate) advertised_addr: Option<String>,
    pub(crate) connect_url: Option<String>,
    pub(crate) raft_port: u16,
    pub(crate) membership: Membership,
    pub(crate) seed_nodes: Vec<String>,
    pub(crate) join: bool,
    pub(crate) edge_name: Option<String>,
    pub(crate) cloud_token: Option<danube_core::secret::Secret>,
    pub(crate) cloud_endpoint: Option<String>,
    /// Cloud TLS files from the flags; a set field wins over the config.
    pub(crate) cloud_tls: danube_edge::config::CloudTls,
    pub(crate) mqtt_addr: Option<String>,
    /// MQTT TLS and device auth from the flags; a set flag wins over the config.
    pub(crate) mqtt_security: MqttSecurityFlags,
    pub(crate) mqtt_durability: MqttDurability,
    /// `None`: keep the config's value (default 5%).
    pub(crate) min_free_disk: Option<danube_edge::disk::DiskReserve>,
    /// `--edge-config`: the MQTT mapping file.
    pub(crate) edge_config: Option<String>,
    pub(crate) auth: Option<AuthMode>,
    pub(crate) tls_cert: Option<String>,
    pub(crate) tls_key: Option<String>,
    pub(crate) ca_cert: Option<String>,
    pub(crate) jwt_secret: Option<danube_core::secret::Secret>,
    pub(crate) super_admins: Vec<String>,
    pub(crate) recovery_config: Option<String>,
    pub(crate) dry_run: bool,
}

impl UpOptions {
    fn base(
        mode: BrokerMode,
        data_dir: String,
        data_dir_defaulted: bool,
        raft_port: u16,
        node: NodeArgs,
        net: NetworkArgs,
        security: SecurityArgs,
        ops: OpsArgs,
    ) -> Self {
        Self {
            mode,
            data_dir,
            data_dir_defaulted,
            wal_dir: node.wal_dir,
            node_role: node.role,
            broker_addr: net.listen,
            admin_addr: net.admin_listen,
            prom_exporter: net.metrics_listen,
            advertised_addr: net.advertised_addr,
            connect_url: net.connect_url,
            raft_port,
            membership: Membership::NotApplicable,
            seed_nodes: Vec::new(),
            join: false,
            edge_name: None,
            cloud_token: None,
            cloud_endpoint: None,
            cloud_tls: Default::default(),
            mqtt_addr: None,
            mqtt_security: Default::default(),
            mqtt_durability: MqttDurability::default(),
            min_free_disk: None,
            edge_config: None,
            auth: security.auth,
            tls_cert: security.tls_cert,
            tls_key: security.tls_key,
            ca_cert: security.ca_cert,
            jwt_secret: security.jwt_secret,
            super_admins: security
                .super_admins
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            recovery_config: ops.recovery_config,
            dry_run: ops.dry_run,
        }
    }
}

impl From<UpArgs> for UpOptions {
    fn from(args: UpArgs) -> Self {
        match args.mode {
            UpMode::Standalone(a) => {
                let defaulted = a.data_dir.is_none();
                let data_dir = a.data_dir.unwrap_or_else(|| DEFAULT_DATA_DIR.to_string());
                UpOptions::base(
                    BrokerMode::Standalone,
                    data_dir,
                    defaulted,
                    a.raft_port,
                    a.node,
                    a.net,
                    a.security,
                    a.ops,
                )
            }
            UpMode::Cluster(a) => {
                let membership = if a.join {
                    Membership::Join
                } else if !a.seed_nodes.is_empty() {
                    Membership::Seeds
                } else if a.single_node {
                    Membership::SingleNode
                } else {
                    Membership::Implicit
                };
                let mut opts = UpOptions::base(
                    BrokerMode::Cluster,
                    a.data_dir,
                    false,
                    a.raft_port,
                    a.node,
                    a.net,
                    a.security,
                    a.ops,
                );
                opts.membership = membership;
                opts.seed_nodes = a
                    .seed_nodes
                    .into_iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                opts.join = a.join;
                opts
            }
            UpMode::Edge(a) => {
                let mut opts = UpOptions::base(
                    BrokerMode::Edge,
                    a.data_dir,
                    false,
                    a.raft_port,
                    a.node,
                    a.net,
                    a.security,
                    a.ops,
                );
                opts.edge_name = Some(a.name);
                opts.cloud_endpoint = a.cloud_endpoint;
                opts.cloud_token = a.cloud_token;
                opts.cloud_tls = danube_edge::config::CloudTls {
                    ca_cert: a.cloud_ca_cert,
                    cert: a.cloud_tls_cert,
                    key: a.cloud_tls_key,
                };
                opts.mqtt_addr = a.mqtt_listen;
                opts.mqtt_security = MqttSecurityFlags {
                    tls: a.mqtt_tls_cert.zip(a.mqtt_tls_key).map(|(cert, key)| {
                        danube_edge::config::MqttTls {
                            cert,
                            key,
                            client_ca: a.mqtt_tls_ca,
                        }
                    }),
                    auth: a.mqtt_auth,
                    jwt_secret: a.mqtt_jwt_secret,
                    allowed_topics: a.mqtt_allowed_topics,
                };
                opts.mqtt_durability = a.mqtt_durability;
                opts.min_free_disk = a.min_free_disk;
                opts.edge_config = a.edge_config;
                opts
            }
        }
    }
}
