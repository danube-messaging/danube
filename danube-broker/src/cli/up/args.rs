//! `danube up` argument sets: shared option groups and one set per mode.

use clap::{ArgGroup, Args, ValueHint};

use super::*;

// ─── Shared option groups ───────────────────────────────────────────────────

/// Network listeners and advertised addresses.
#[derive(Debug, Args, Clone, Default)]
pub(crate) struct NetworkArgs {
    /// Client + admin gRPC listen address [default: 127.0.0.1:6650]
    #[arg(
        long,
        value_name = "ADDR",
        env = "DANUBE_LISTEN",
        help_heading = "Network"
    )]
    pub(crate) listen: Option<String>,

    /// Serve the admin gRPC API on a separate address (default: shared with --listen)
    #[arg(long, value_name = "ADDR", help_heading = "Network")]
    pub(crate) admin_listen: Option<String>,

    /// Prometheus metrics exporter listen address
    #[arg(long, value_name = "ADDR", help_heading = "Network")]
    pub(crate) metrics_listen: Option<String>,

    /// Host[:port] clients and peers use to reach this node
    #[arg(
        long,
        value_name = "HOST:PORT",
        env = "DANUBE_ADVERTISED_ADDR",
        help_heading = "Network"
    )]
    pub(crate) advertised_addr: Option<String>,

    /// External proxy / ingress URL handed to clients
    #[arg(long, value_name = "URL", help_heading = "Network")]
    pub(crate) connect_url: Option<String>,
}

/// Startup security.
#[derive(Debug, Args, Clone, Default)]
pub(crate) struct SecurityArgs {
    /// Authentication mode [default: none]
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        env = "DANUBE_AUTH",
        help_heading = "Security"
    )]
    pub(crate) auth: Option<AuthMode>,

    /// Server TLS certificate (PEM)
    #[arg(long, value_name = "FILE", value_hint = ValueHint::FilePath,
          required_if_eq("auth", "tls"), help_heading = "Security")]
    pub(crate) tls_cert: Option<String>,

    /// Server TLS private key (PEM)
    #[arg(long, value_name = "FILE", value_hint = ValueHint::FilePath,
          required_if_eq("auth", "tls"), help_heading = "Security")]
    pub(crate) tls_key: Option<String>,

    /// CA certificate (PEM) used to verify peers and clients
    #[arg(long, value_name = "FILE", value_hint = ValueHint::FilePath,
          required_if_eq("auth", "tls"), help_heading = "Security")]
    pub(crate) ca_cert: Option<String>,

    /// JWT HMAC signing secret
    #[arg(
        long,
        value_name = "SECRET",
        env = "DANUBE_JWT_SECRET",
        hide_env_values = true,
        help_heading = "Security"
    )]
    pub(crate) jwt_secret: Option<danube_core::secret::Secret>,

    /// JWT subject granted super-admin rights (repeatable or comma-separated)
    #[arg(
        long = "super-admin",
        value_name = "SUBJECT",
        value_delimiter = ',',
        help_heading = "Security"
    )]
    pub(crate) super_admins: Vec<String>,
}

/// Node-local settings.
#[derive(Debug, Args, Clone, Default)]
pub(crate) struct NodeArgs {
    /// Put the write-ahead log on a different disk than --data-dir
    #[arg(long, value_name = "DIR", value_hint = ValueHint::DirPath, help_heading = "Node")]
    pub(crate) wal_dir: Option<String>,

    /// Workloads this node runs
    #[arg(long, value_enum, default_value_t = NodeRole::All, help_heading = "Node")]
    pub(crate) role: NodeRole,
}

/// Break-glass recovery + dry run.
#[derive(Debug, Args, Clone, Default)]
pub(crate) struct OpsArgs {
    /// Local recovery override (JSON/YAML) used when Raft quorum is lost
    #[arg(long, value_name = "FILE", value_hint = ValueHint::FilePath,
          help_heading = "Recovery (break-glass)")]
    pub(crate) recovery_config: Option<String>,

    /// Print the resolved node configuration and exit without starting
    #[arg(long)]
    pub(crate) dry_run: bool,
}

// ─── Mode-specific argument sets ────────────────────────────────────────────

#[derive(Debug, Args)]
pub(crate) struct StandaloneArgs {
    /// Data directory (Raft log, node identity, WAL) [default: ./danube-data]
    #[arg(long, value_name = "DIR", env = "DANUBE_DATA_DIR", value_hint = ValueHint::DirPath,
          help_heading = "Node")]
    pub(crate) data_dir: Option<String>,

    /// Raft transport port of the local metadata log
    #[arg(
        long,
        value_name = "PORT",
        default_value_t = 7650,
        help_heading = "Network"
    )]
    pub(crate) raft_port: u16,

    #[command(flatten)]
    pub(crate) node: NodeArgs,
    #[command(flatten)]
    pub(crate) net: NetworkArgs,
    #[command(flatten)]
    pub(crate) security: SecurityArgs,
    #[command(flatten)]
    pub(crate) ops: OpsArgs,
}

#[derive(Debug, Args)]
#[command(group(
    ArgGroup::new("membership")
        .args(["single_node", "seed_nodes", "join"])
        .multiple(false)
))]
pub(crate) struct ClusterArgs {
    /// Data directory (Raft log, node identity, WAL). Required: reusing a
    /// directory resumes that node; a new directory creates a new node
    #[arg(long, value_name = "DIR", env = "DANUBE_DATA_DIR", value_hint = ValueHint::DirPath,
          help_heading = "Node")]
    pub(crate) data_dir: String,

    /// Bootstrap a brand-new single-node cluster
    #[arg(long, help_heading = "Membership")]
    pub(crate) single_node: bool,

    /// Raft addresses of the initial members; the lowest node id bootstraps
    #[arg(
        long,
        value_name = "HOST:PORT,...",
        value_delimiter = ',',
        env = "DANUBE_SEED_NODES",
        help_heading = "Membership"
    )]
    pub(crate) seed_nodes: Vec<String>,

    /// Wait to be added via `danube cluster node add` (pair with --admin-listen)
    #[arg(long, help_heading = "Membership")]
    pub(crate) join: bool,

    /// Raft transport port
    #[arg(
        long,
        value_name = "PORT",
        default_value_t = 7650,
        help_heading = "Network"
    )]
    pub(crate) raft_port: u16,

    #[command(flatten)]
    pub(crate) node: NodeArgs,
    #[command(flatten)]
    pub(crate) net: NetworkArgs,
    #[command(flatten)]
    pub(crate) security: SecurityArgs,
    #[command(flatten)]
    pub(crate) ops: OpsArgs,
}

#[derive(Debug, Args)]
pub(crate) struct EdgeArgs {
    /// Data directory (local buffer, node identity, WAL). Required
    #[arg(long, value_name = "DIR", env = "DANUBE_DATA_DIR", value_hint = ValueHint::DirPath,
          help_heading = "Node")]
    pub(crate) data_dir: String,

    /// Unique name of this edge node
    #[arg(
        long,
        value_name = "NAME",
        env = "DANUBE_EDGE_NAME",
        help_heading = "Edge"
    )]
    pub(crate) name: String,

    /// Cloud Danube cluster endpoint, e.g. https://danube.example.com:6650
    #[arg(
        long,
        value_name = "URL",
        env = "DANUBE_CLOUD_ENDPOINT",
        required_unless_present = "recovery_config",
        help_heading = "Edge"
    )]
    pub(crate) cloud_endpoint: Option<String>,

    /// Token used to authenticate to the cloud cluster
    #[arg(
        long,
        value_name = "TOKEN",
        env = "DANUBE_CLOUD_TOKEN",
        hide_env_values = true,
        help_heading = "Edge"
    )]
    pub(crate) cloud_token: Option<danube_core::secret::Secret>,

    /// CA certificate (PEM) that signed the cloud cluster's certificate.
    /// Needed to reach a TLS cluster (--auth tls or auto-tls); for a public
    /// CA, pass the system bundle, e.g. /etc/ssl/certs/ca-certificates.crt
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_CLOUD_CA_CERT",
        value_hint = ValueHint::FilePath,
        help_heading = "Edge"
    )]
    pub(crate) cloud_ca_cert: Option<String>,

    /// Client certificate (PEM) sent to the cloud cluster (mTLS). Needs
    /// --cloud-tls-key and a cluster CA
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_CLOUD_TLS_CERT",
        value_hint = ValueHint::FilePath,
        requires = "cloud_tls_key",
        help_heading = "Edge"
    )]
    pub(crate) cloud_tls_cert: Option<String>,

    /// Private key (PEM) of --cloud-tls-cert
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_CLOUD_TLS_KEY",
        value_hint = ValueHint::FilePath,
        requires = "cloud_tls_cert",
        help_heading = "Edge"
    )]
    pub(crate) cloud_tls_key: Option<String>,

    /// MQTT listen address [default: 0.0.0.0:1883, or 0.0.0.0:8883 with --mqtt-tls-cert]
    #[arg(long, value_name = "ADDR", help_heading = "Edge")]
    pub(crate) mqtt_listen: Option<String>,

    /// Server certificate (PEM) for MQTT over TLS. Needs --mqtt-tls-key
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_MQTT_TLS_CERT",
        value_hint = ValueHint::FilePath,
        requires = "mqtt_tls_key",
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_tls_cert: Option<String>,

    /// Private key (PEM) of --mqtt-tls-cert
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_MQTT_TLS_KEY",
        value_hint = ValueHint::FilePath,
        requires = "mqtt_tls_cert",
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_tls_key: Option<String>,

    /// CA (PEM) that signs device certificates: every device must present
    /// one (mTLS). Needs --mqtt-tls-cert
    #[arg(
        long,
        value_name = "FILE",
        env = "DANUBE_MQTT_TLS_CA",
        value_hint = ValueHint::FilePath,
        requires = "mqtt_tls_cert",
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_tls_ca: Option<String>,

    /// How devices authenticate: none, jwt (a token in the CONNECT
    /// password, see --mqtt-jwt-secret) or mtls (a certificate signed by
    /// --mqtt-tls-ca) [default: none]
    #[arg(
        long,
        value_name = "MODE",
        env = "DANUBE_MQTT_AUTH",
        value_parser = {
            use clap::builder::TypedValueParser;
            clap::builder::PossibleValuesParser::new(["none", "jwt", "mtls"])
                .map(|s| s.parse::<danube_edge::config::MqttAuthMode>().expect("possible value"))
        },
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_auth: Option<danube_edge::config::MqttAuthMode>,

    /// Secret that signs device tokens (--mqtt-auth jwt). Use one of its
    /// own, never the cluster's: create tokens with
    /// `danube auth token create --subject <device> --jwt-secret <this>`
    #[arg(
        long,
        value_name = "SECRET",
        env = "DANUBE_MQTT_JWT_SECRET",
        hide_env_values = true,
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_jwt_secret: Option<danube_core::secret::Secret>,

    /// MQTT topic filter devices may publish to; {id} is the device
    /// identity (token subject or certificate CN), e.g. 'devices/{id}/#'
    /// [default: any mapped topic]
    #[arg(
        long,
        value_name = "FILTER",
        env = "DANUBE_MQTT_ALLOWED_TOPICS",
        value_parser = |s: &str| {
            danube_edge::config::validate_topic_filter(s).map(|()| s.to_string())
        },
        help_heading = "Edge MQTT security"
    )]
    pub(crate) mqtt_allowed_topics: Option<String>,

    /// When a QoS 1 publish is acknowledged: after fsync (default), or after
    /// the OS page cache write (os-cache: crash-safe, not power-loss-safe)
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value_t = MqttDurability::Fsync,
        env = "DANUBE_MQTT_DURABILITY",
        help_heading = "Edge"
    )]
    pub(crate) mqtt_durability: MqttDurability,

    /// Free space to keep on the WAL disk, as a percentage or a size (5%,
    /// 2GiB, 500MB). Below it, MQTT messages are refused (QoS 1 gets no
    /// PUBACK, QoS 0 is dropped); unreplicated data is never deleted
    /// [default: 5%, or mqtt.min_free_disk of --recovery-config]
    #[arg(
        long,
        value_name = "SIZE",
        env = "DANUBE_EDGE_MIN_FREE_DISK",
        help_heading = "Edge"
    )]
    pub(crate) min_free_disk: Option<danube_edge::disk::DiskReserve>,

    /// MQTT-to-Danube topic mappings, read once at startup (YAML with a
    /// `topic_mappings:` list). Change: edit the file and restart. Wins over
    /// mappings in --recovery-config [default: all MQTT to /{name}/ingest]
    #[arg(
        long,
        value_name = "FILE",
        value_hint = ValueHint::FilePath,
        env = "DANUBE_EDGE_CONFIG",
        help_heading = "Edge"
    )]
    pub(crate) edge_config: Option<String>,

    /// Raft transport port of the local metadata log
    #[arg(
        long,
        value_name = "PORT",
        default_value_t = 7650,
        help_heading = "Network"
    )]
    pub(crate) raft_port: u16,

    #[command(flatten)]
    pub(crate) node: NodeArgs,
    #[command(flatten)]
    pub(crate) net: NetworkArgs,
    #[command(flatten)]
    pub(crate) security: SecurityArgs,
    #[command(flatten)]
    pub(crate) ops: OpsArgs,
}
