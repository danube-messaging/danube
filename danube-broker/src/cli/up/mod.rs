//! `danube up` - start a Danube node in one of three modes.

//!
//! - `args.rs`: the clap argument sets (shared groups and one per mode).
//! - `options.rs`: [`UpOptions`], the resolved options the boot sequence uses.
//! - `data_dir.rs`: data-directory safety (the mode marker).
//! - `summary.rs`: the startup / `--dry-run` summary and its warnings.

use clap::{Args, Subcommand, ValueEnum};

mod args;
mod data_dir;
mod options;
mod summary;

pub(crate) use args::*;
pub(crate) use data_dir::*;
pub(crate) use options::*;
pub(crate) use summary::*;

/// Broker deployment mode.
///
/// - `Cluster`    - Raft-replicated metadata, LoadManager, leader election.
/// - `Standalone` - Single node: direct topic loading, no cluster orchestration.
/// - `Edge`       - Edge node: MQTT ingest + replication to a cloud cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BrokerMode {
    Cluster,
    Standalone,
    Edge,
}

impl BrokerMode {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            BrokerMode::Cluster => "cluster",
            BrokerMode::Standalone => "standalone",
            BrokerMode::Edge => "edge",
        }
    }
}

/// Broker node workload role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub(crate) enum NodeRole {
    /// Serve producers and consumers only
    Broker,
    /// Run lakehouse (Iceberg) conversion only
    Lakehouse,
    /// Both broker and lakehouse workloads
    #[default]
    All,
}

impl NodeRole {
    fn as_str(&self) -> &'static str {
        match self {
            NodeRole::Broker => "broker",
            NodeRole::Lakehouse => "lakehouse",
            NodeRole::All => "all",
        }
    }
}

/// When an edge node acknowledges a QoS 1 MQTT publish (`PUBACK`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub(crate) enum MqttDurability {
    /// After the WAL batch is synced to disk (fdatasync): survives power loss
    #[default]
    Fsync,
    /// After the WAL batch is written to the OS page cache: survives a process
    /// crash, not a power loss. For disks where fsync is too slow
    OsCache,
}

impl MqttDurability {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            MqttDurability::Fsync => "fsync",
            MqttDurability::OsCache => "os-cache",
        }
    }
}

/// Startup authentication mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum AuthMode {
    /// Plaintext, no authentication
    None,
    /// TLS with your own certificates (requires --tls-cert, --tls-key, --ca-cert)
    Tls,
    /// Generate a cluster CA, node certificate and bootstrap admin token in --data-dir
    AutoTls,
}

pub(crate) const DEFAULT_DATA_DIR: &str = "./danube-data";

const UP_ABOUT: &str = "Start a Danube node (standalone | cluster | edge)";

const UP_LONG_ABOUT: &str = "\
Start a Danube node.

Pick the mode that matches where the node runs:

  standalone   One node, no consensus traffic.     Dev, CI, single box
  cluster      Raft-replicated metadata.           Production, HA
  edge         MQTT ingest + replicate to cloud.   Factories, gateways, IoT

Cluster-wide settings (storage, WAL, load manager, namespaces, topics) are not
startup flags: once the node is up, manage them with `danube cluster ...`,
`danube topic ...` or `danube apply -f desired_state.yaml`.";

const UP_EXAMPLES: &str = "\
Examples:
  danube up standalone
  danube up cluster --data-dir /var/lib/danube --single-node
  danube up cluster --data-dir /var/lib/danube --seed-nodes n1:7650,n2:7650
  danube up edge --data-dir /var/lib/edge --name plant-7 \\
                 --cloud-endpoint https://danube.example.com:6650

Run 'danube up <MODE> --help' to see every option of a mode.";

#[derive(Debug, Args)]
#[command(
    about = UP_ABOUT,
    long_about = UP_LONG_ABOUT,
    after_help = UP_EXAMPLES,
    subcommand_value_name = "MODE",
    subcommand_help_heading = "Modes",
    subcommand_required = true,
    arg_required_else_help = true
)]
pub(crate) struct UpArgs {
    #[command(subcommand)]
    pub(crate) mode: UpMode,
}

#[derive(Debug, Subcommand)]
pub(crate) enum UpMode {
    /// Single node, no consensus. Best for dev, CI and single-box deployments
    #[command(
        long_about = "Start a single standalone node.\n\n\
Metadata is kept in a local single-member Raft log; there is no cluster \
membership, leader election or load balancing. The data directory defaults to \
./danube-data relative to the current working directory.",
        after_help = "Examples:
  danube up standalone
  danube up standalone --data-dir ~/danube --listen 0.0.0.0:6650
  danube up standalone --auth auto-tls"
    )]
    Standalone(StandaloneArgs),

    /// Raft-replicated multi-node broker. Best for production and HA
    #[command(
        long_about = "Start a node of a Raft-replicated Danube cluster.\n\n\
Choose how the node joins (at most one):\n  \
--single-node  bootstrap a brand-new one-node cluster\n  \
--seed-nodes   discover peers; the lowest node id bootstraps\n  \
--join         wait to be added with `danube cluster node add`\n\n\
With none of them, a fresh data directory bootstraps a single-node cluster and \
a warning is printed. A data directory that already holds Raft state always \
resumes its existing identity and membership.",
        after_help = "Examples:
  danube up cluster --data-dir /var/lib/danube --single-node
  danube up cluster --data-dir /var/lib/danube --advertised-addr broker1:6650 \\
                    --seed-nodes broker1:7650,broker2:7650,broker3:7650
  danube up cluster --data-dir /var/lib/danube --join --admin-listen 0.0.0.0:50051"
    )]
    Cluster(ClusterArgs),

    /// Edge node: MQTT ingest and replication to a cloud cluster
    #[command(
        long_about = "Start an edge node.\n\n\
The node accepts MQTT publishes on --mqtt-listen, stores them locally and \
replicates them to the cloud Danube cluster at --cloud-endpoint.",
        after_help = "Examples:
  danube up edge --data-dir /var/lib/danube-edge --name plant-7 \\
                 --cloud-endpoint https://danube.example.com:6650 \\
                 --cloud-ca-cert /etc/danube/ca.pem --cloud-token \"$EDGE_TOKEN\"
  danube up edge --data-dir ./edge --name dev-edge --cloud-endpoint http://127.0.0.1:6650 \\
                 --mqtt-listen 0.0.0.0:1884
  danube up edge --data-dir /var/lib/danube-edge --name plant-7 \\
                 --cloud-endpoint https://danube.example.com:6650 --min-free-disk 2GiB
  danube up edge --data-dir /var/lib/danube-edge --name plant-7 \\
                 --cloud-endpoint https://danube.example.com:6650 --cloud-ca-cert ca.pem \\
                 --mqtt-tls-cert mqtt.pem --mqtt-tls-key mqtt-key.pem --mqtt-tls-ca devices-ca.pem \\
                 --mqtt-auth mtls --mqtt-allowed-topics 'devices/{id}/#'
  danube up edge --data-dir /var/lib/danube-edge --name plant-7 \\
                 --cloud-endpoint https://danube.example.com:6650 --edge-config /etc/danube/plant-7.yaml
  danube up edge ... --edge-config new.yaml --dry-run   # check a changed file before the restart"
    )]
    Edge(EdgeArgs),
}

#[cfg(test)]
#[path = "up_test.rs"]
mod tests;
