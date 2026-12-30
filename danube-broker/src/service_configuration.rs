use crate::cli::up::NodeRole;
use crate::danube_service::load_manager::config::LoadManagerConfig;
use crate::policies::Policies;
use crate::security::config::{AuthConfig, AuthMode};
use crate::storage_configuration::StorageConfig;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::Path;

/// configuration settings for the Danube broker service
/// includes various parameters that control the behavior and performance of the broker
#[derive(Debug)]
pub(crate) struct ServiceConfiguration {
    /// Danube cluster name
    pub(crate) cluster_name: String,
    /// Broker Service address for serving gRPC requests (bind address).
    pub(crate) broker_addr: std::net::SocketAddr,
    /// Internal broker identity (how other brokers find this broker)
    pub(crate) broker_url: String,
    /// External connect address (how clients reach this broker, may go through proxy)
    pub(crate) connect_url: String,
    /// Whether proxy mode is enabled (connect_url != broker_url)
    pub(crate) proxy_enabled: bool,
    /// Admin API address
    pub(crate) admin_addr: std::net::SocketAddr,
    /// Prometheus exporter address
    pub(crate) prom_exporter: Option<std::net::SocketAddr>,
    /// Raft inter-node gRPC transport port.
    pub(crate) raft_port: usize,
    /// Metadata store configuration (Raft data directory).
    pub(crate) meta_store: MetaStoreConfig,
    /// User Namespaces to be created on boot
    pub(crate) bootstrap_namespaces: Vec<String>,
    /// Allow producers to auto-create topics when missing
    pub(crate) auto_create_topics: bool,
    /// Broker policies, that can be overwritten by namespace / topic policies
    pub(crate) policies: Policies,
    pub(crate) storage: StorageConfig,
    /// Authentication configuration
    pub(crate) auth: AuthConfig,
    /// Enable TLS on admin API (default: false, for remote management set to true)
    pub(crate) admin_tls: bool,
    /// Load Manager configuration
    pub(crate) load_manager: Option<LoadManagerConfig>,
    /// Default maximum unacknowledged messages per subscription
    pub(crate) default_max_unacked_messages: usize,
    /// Edge replication configuration (edge mode only)
    pub(crate) edge_config: Option<EdgeConfig>,
    /// Workload role assigned to this node (broker, lakehouse, all)
    pub(crate) node_role: NodeRole,
}

/// Edge mode configuration (broker-side).
///
/// Edge settings (identity, replicator, MQTT) are constructed from CLI args (`edge_zero_yaml`),
/// dynamic cloud Raft heartbeat sync, or a local `--recovery-config` override.
#[derive(Debug, Clone)]
pub(crate) struct EdgeConfig {
    /// Inline edge config
    pub(crate) inline: danube_edge::config::EdgeConfig,
    /// Authentication token override (from the `--cloud-token` CLI arg)
    pub(crate) token_override: Option<danube_core::secret::Secret>,
}

/// Local break-glass recovery override configuration (`--recovery-config`).
///
/// Used when Raft quorum is lost or locked out so an operator can force seed nodes,
/// super admins, storage settings, load manager, auth, edge config, or bind addresses
/// from a local JSON/YAML file.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct RecoveryConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) seed_nodes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) super_admins: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auto_create_topics: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) policies: Option<Policies>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) storage: Option<StorageConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) load_manager: Option<LoadManagerConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth: Option<AuthConfig>,
    #[serde(default, skip_serializing)]
    pub(crate) edge: Option<danube_edge::config::EdgeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) broker_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) admin_addr: Option<String>,
}

/// Metadata store configuration (Raft-only, ETCD removed).
#[derive(Debug, Deserialize, Clone)]
pub(crate) struct MetaStoreConfig {
    /// Directory for Raft log store, snapshots, and auto-generated node_id.
    pub(crate) data_dir: String,
    /// Seed node Raft transport addresses for cluster formation.
    /// Empty (default) = single-node auto-init.
    /// Non-empty = multi-node: peers discover each other and auto-bootstrap.
    #[serde(default)]
    pub(crate) seed_nodes: Vec<String>,
}

impl ServiceConfiguration {
    /// Creates a standalone configuration with sensible defaults.
    ///
    /// Standalone mode uses single-node Raft (auto-bootstraps), no LoadManager,
    /// and no rebalancing. Topics are loaded directly without cluster orchestration.
    pub(crate) fn standalone(base_dir: &Path) -> Result<Self> {
        let broker_addr: SocketAddr = "127.0.0.1:6650"
            .parse()
            .context("Failed to create standalone broker_addr")?;
        let admin_addr = broker_addr;

        Ok(Self {
            cluster_name: "STANDALONE".to_string(),
            broker_addr,
            broker_url: format!("http://{}", broker_addr),
            connect_url: format!("http://{}", broker_addr),
            proxy_enabled: false,
            admin_addr,
            prom_exporter: None,
            raft_port: 7650,
            meta_store: MetaStoreConfig {
                data_dir: base_dir.join("raft").to_string_lossy().into_owned(),
                seed_nodes: Vec::new(),
            },
            bootstrap_namespaces: vec!["default".to_string()],
            auto_create_topics: true,
            policies: Policies::new(),
            storage: StorageConfig::single_node(base_dir),
            auth: AuthConfig {
                mode: AuthMode::None,
                tls: None,
                jwt: None,
                super_admins: Vec::new(),
            },
            admin_tls: false,
            load_manager: None,
            default_max_unacked_messages: 10,
            edge_config: None,
            node_role: NodeRole::All,
        })
    }

    /// Creates a zero-YAML cluster configuration with sensible defaults rooted at `base_dir`.
    pub(crate) fn cluster_zero_yaml(base_dir: &Path) -> Result<Self> {
        let broker_addr: SocketAddr = "127.0.0.1:6650"
            .parse()
            .context("Failed to create zero-YAML cluster broker_addr")?;
        let admin_addr = broker_addr;

        Ok(Self {
            cluster_name: "DANUBE".to_string(),
            broker_addr,
            broker_url: format!("http://{}", broker_addr),
            connect_url: format!("http://{}", broker_addr),
            proxy_enabled: false,
            admin_addr,
            prom_exporter: None,
            raft_port: 7650,
            meta_store: MetaStoreConfig {
                data_dir: base_dir.join("raft").to_string_lossy().into_owned(),
                seed_nodes: Vec::new(),
            },
            bootstrap_namespaces: vec!["default".to_string()],
            auto_create_topics: true,
            policies: Policies::new(),
            storage: StorageConfig::single_node(base_dir),
            auth: AuthConfig {
                mode: AuthMode::None,
                tls: None,
                jwt: None,
                super_admins: Vec::new(),
            },
            admin_tls: false,
            load_manager: Some(LoadManagerConfig::default()),
            default_max_unacked_messages: 10,
            edge_config: None,
            node_role: NodeRole::All,
        })
    }

    /// Creates a zero-YAML edge configuration using `--cloud-endpoint` and optional `--name` / `--mqtt-listen`.
    pub(crate) fn edge_zero_yaml(
        base_dir: &Path,
        edge_name: Option<String>,
        cloud_endpoint: String,
        mqtt_addr: Option<String>,
        token_override: Option<danube_core::secret::Secret>,
    ) -> Result<Self> {
        let resolved_edge_name = edge_name
            .filter(|n| !n.trim().is_empty())
            .or_else(|| {
                std::env::var("HOSTNAME")
                    .ok()
                    .filter(|h| !h.trim().is_empty())
            })
            .unwrap_or_else(|| "edge-node".to_string());
        let edge_cfg = danube_edge::config::EdgeConfig::zero_yaml(
            resolved_edge_name,
            cloud_endpoint,
            mqtt_addr.unwrap_or_else(|| "0.0.0.0:1883".to_string()),
            token_override.clone().unwrap_or_default(),
        );
        Self::edge_from_loaded(base_dir, edge_cfg, token_override)
    }

    fn edge_from_loaded(
        base_dir: &Path,
        edge_cfg: danube_edge::config::EdgeConfig,
        token_override: Option<danube_core::secret::Secret>,
    ) -> Result<Self> {
        let edge_name = edge_cfg.edge.edge_name.clone();

        let broker_addr: SocketAddr = "127.0.0.1:6650"
            .parse()
            .context("Failed to create edge broker_addr")?;
        let admin_addr = broker_addr;

        Ok(Self {
            cluster_name: format!("EDGE-{}", edge_name),
            broker_addr,
            broker_url: format!("http://{}", broker_addr),
            connect_url: format!("http://{}", broker_addr),
            proxy_enabled: false,
            admin_addr,
            prom_exporter: None,
            raft_port: 7650,
            meta_store: MetaStoreConfig {
                data_dir: base_dir.join("raft").to_string_lossy().into_owned(),
                seed_nodes: Vec::new(),
            },
            bootstrap_namespaces: vec!["default".to_string(), edge_name],
            auto_create_topics: true,
            policies: Policies::new(),
            storage: StorageConfig::edge(base_dir),
            auth: AuthConfig {
                mode: AuthMode::None,
                tls: None,
                jwt: None,
                super_admins: Vec::new(),
            },
            admin_tls: false,
            load_manager: None,
            default_max_unacked_messages: 10,
            edge_config: Some(EdgeConfig {
                inline: edge_cfg,
                token_override,
            }),
            node_role: NodeRole::All,
        })
    }

    /// `--min-free-disk` wins when given; otherwise the config's value stays
    /// (a `--recovery-config` `mqtt.min_free_disk`, or the 5% default).
    pub(crate) fn override_min_free_disk(
        edge: &mut danube_edge::config::EdgeConfig,
        flag: Option<danube_edge::disk::DiskReserve>,
    ) {
        if let (Some(mqtt), Some(reserve)) = (edge.mqtt.as_mut(), flag) {
            mqtt.min_free_disk = reserve;
        }
    }

    /// Each cloud TLS flag that is set wins over the config's value (a
    /// `--recovery-config` `edge.tls`).
    pub(crate) fn override_cloud_tls(
        edge: &mut danube_edge::config::EdgeConfig,
        flags: &danube_edge::config::CloudTls,
    ) {
        let tls = &mut edge.edge.tls;
        if flags.ca_cert.is_some() {
            tls.ca_cert = flags.ca_cert.clone();
        }
        if flags.cert.is_some() {
            tls.cert = flags.cert.clone();
            tls.key = flags.key.clone();
        }
    }

    /// MQTT TLS and device-auth flags: each one that is set wins over the
    /// config. With TLS from the flags and no --mqtt-listen, MQTT moves to
    /// 8883.
    pub(crate) fn override_mqtt_security(
        edge: &mut danube_edge::config::EdgeConfig,
        flags: &crate::cli::up::MqttSecurityFlags,
        listen_flag: Option<&str>,
    ) {
        let Some(mqtt) = edge.mqtt.as_mut() else {
            return;
        };
        if let Some(tls) = &flags.tls {
            mqtt.tls = Some(tls.clone());
            if listen_flag.is_none() && mqtt.listener == "0.0.0.0:1883" {
                mqtt.listener = flags.default_listen().to_string();
            }
        }
        if let Some(mode) = flags.auth {
            mqtt.auth.mode = mode;
        }
        if flags.jwt_secret.is_some() {
            mqtt.auth.jwt_secret = flags.jwt_secret.clone();
        }
        if flags.allowed_topics.is_some() {
            mqtt.auth.allowed_topics = flags.allowed_topics.clone();
        }
    }

    /// Apply a local break-glass `--recovery-config` JSON or YAML file.
    /// `--edge-config`: the file's mappings replace the configured ones (a
    /// `--recovery-config`'s, or the default `#` -> `/{edge}/ingest`). The
    /// file is checked strictly; a bad one stops the node.
    pub(crate) fn apply_edge_mapping_file(&mut self, path: &Path) -> Result<()> {
        let Some(edge) = self.edge_config.as_mut() else {
            return Ok(());
        };
        let mappings = danube_edge::mapping_file::load(path, &edge.inline.edge.edge_name)?;
        let Some(mqtt) = edge.inline.mqtt.as_mut() else {
            anyhow::bail!(
                "--edge-config needs MQTT, but the --recovery-config has no mqtt section"
            );
        };
        mqtt.topic_mappings = mappings;
        Ok(())
    }

    /// The edge's MQTT mappings, one summary line each (empty off edge mode).
    pub(crate) fn edge_mapping_lines(&self) -> Vec<String> {
        self.edge_config
            .as_ref()
            .and_then(|edge| edge.inline.mqtt.as_ref())
            .map(|mqtt| mqtt.topic_mappings.iter().map(|m| m.describe()).collect())
            .unwrap_or_default()
    }

    pub(crate) fn apply_recovery_config(&mut self, path: &Path) -> Result<()> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read recovery config {}", path.display()))?;
        if raw.contains("<redacted>") {
            anyhow::bail!(
                "recovery config {} contains redacted secrets. Re-export it with \
                 `danube cluster export-config --include-secrets`, or replace every \
                 \"<redacted>\" value with the real secret",
                path.display()
            );
        }
        let recovery: RecoveryConfig = serde_json::from_str(&raw)
            .or_else(|_| serde_yaml::from_str(&raw))
            .with_context(|| {
                format!(
                    "failed to parse recovery config {} as JSON or YAML",
                    path.display()
                )
            })?;

        if let Some(seed_nodes) = recovery.seed_nodes {
            self.meta_store.seed_nodes = seed_nodes;
        }
        if let Some(super_admins) = recovery.super_admins {
            self.auth.super_admins = super_admins;
        }
        if let Some(auto_create) = recovery.auto_create_topics {
            self.auto_create_topics = auto_create;
        }
        if let Some(policies) = recovery.policies {
            self.policies = policies;
        }
        if let Some(storage) = recovery.storage {
            self.storage = storage;
        }
        if let Some(load_manager) = recovery.load_manager {
            load_manager
                .validate()
                .map_err(|e| anyhow::anyhow!("invalid load_manager section: {e}"))?;
            self.load_manager = Some(load_manager);
        }
        if let Some(auth) = recovery.auth {
            let is_tls = auth.mode == AuthMode::Tls && auth.tls.is_some();
            self.auth = auth;
            self.admin_tls = is_tls;
            if is_tls {
                self.broker_url = self.broker_url.replace("http://", "https://");
                self.connect_url = self.connect_url.replace("http://", "https://");
            }
        }
        if let Some(edge_cfg) = recovery.edge {
            let edge_name = edge_cfg.edge.edge_name.clone();
            self.cluster_name = format!("EDGE-{}", edge_name);
            if !self.bootstrap_namespaces.iter().any(|n| n == &edge_name) {
                self.bootstrap_namespaces.push(edge_name);
            }
            let existing_override = self
                .edge_config
                .as_ref()
                .and_then(|existing| existing.token_override.clone());
            self.edge_config = Some(EdgeConfig {
                inline: edge_cfg,
                token_override: existing_override,
            });
        }
        if let Some(broker_addr) = recovery.broker_addr {
            let addr: SocketAddr = broker_addr
                .parse()
                .with_context(|| format!("invalid recovery broker_addr: {}", broker_addr))?;
            self.broker_addr = addr;
            if !self.proxy_enabled {
                let scheme = if self.broker_url.starts_with("https://") {
                    "https"
                } else {
                    "http"
                };
                let url = format!("{}://{}", scheme, addr);
                self.broker_url = url.clone();
                self.connect_url = url;
            }
        }
        if let Some(admin_addr) = recovery.admin_addr {
            self.admin_addr = admin_addr
                .parse()
                .with_context(|| format!("invalid recovery admin_addr: {}", admin_addr))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ServiceConfiguration;
    use crate::security::config::AuthMode;
    use crate::storage_configuration::StorageConfig;
    use std::path::Path;

    #[test]
    fn builds_standalone_service_configuration() {
        let config =
            ServiceConfiguration::standalone(Path::new("local-data")).expect("standalone config");

        assert_eq!(config.cluster_name, "STANDALONE");
        assert_eq!(config.broker_addr.to_string(), "127.0.0.1:6650");
        assert_eq!(config.admin_addr.to_string(), "127.0.0.1:6650");
        assert_eq!(config.raft_port, 7650);
        assert_eq!(config.meta_store.seed_nodes, Vec::<String>::new());
        assert_eq!(
            config.meta_store.data_dir,
            Path::new("local-data").join("raft").to_string_lossy()
        );
        assert_eq!(config.bootstrap_namespaces, vec!["default".to_string()]);
        assert!(config.auto_create_topics);
        assert_eq!(config.auth.mode, AuthMode::None);
        assert!(!config.admin_tls);
        assert!(config.prom_exporter.is_none());

        // Standalone mode has no load manager
        assert!(config.load_manager.is_none());

        match config.storage {
            StorageConfig::Local { local_wal_root, .. } => {
                assert_eq!(
                    local_wal_root,
                    Path::new("local-data").join("wal").to_string_lossy()
                );
            }
            _ => panic!("standalone storage must be local"),
        }
    }

    #[test]
    fn builds_cluster_zero_yaml_and_recovery_override() {
        let mut config = ServiceConfiguration::cluster_zero_yaml(Path::new("/tmp/danube-cluster"))
            .expect("zero-YAML cluster config");
        assert_eq!(config.cluster_name, "DANUBE");
        assert!(config.load_manager.is_some());
        assert_eq!(
            config.meta_store.data_dir,
            Path::new("/tmp/danube-cluster")
                .join("raft")
                .to_string_lossy()
        );

        let rec_path =
            std::env::temp_dir().join(format!("danube_recovery_{}.json", std::process::id()));
        std::fs::write(
            &rec_path,
            r#"{"seed_nodes": ["node1:7650"], "super_admins": ["break-glass-admin"]}"#,
        )
        .unwrap();
        config
            .apply_recovery_config(&rec_path)
            .expect("apply recovery config");
        let _ = std::fs::remove_file(&rec_path);
        assert_eq!(config.meta_store.seed_nodes, vec!["node1:7650".to_string()]);
        assert_eq!(
            config.auth.super_admins,
            vec!["break-glass-admin".to_string()]
        );
    }

    #[test]
    fn min_free_disk_from_recovery_config_survives_an_unset_flag() {
        use danube_edge::disk::DiskReserve;
        let mut config = ServiceConfiguration::edge_zero_yaml(
            Path::new("/tmp/danube-edge"),
            Some("e1".to_string()),
            "http://cloud:6650".to_string(),
            None,
            None,
        )
        .unwrap();
        let rec_path =
            std::env::temp_dir().join(format!("danube_recovery_disk_{}.yaml", std::process::id()));
        std::fs::write(
            &rec_path,
            "edge:\n  edge:\n    edge_name: e1\n    cluster_url: http://cloud:6650\n  mqtt:\n    topic_mappings: []\n    min_free_disk: 2GiB\n",
        )
        .unwrap();
        config
            .apply_recovery_config(&rec_path)
            .expect("apply recovery config");
        let _ = std::fs::remove_file(&rec_path);
        let edge = &config.edge_config.as_ref().unwrap().inline;
        let reserve = |e: &danube_edge::config::EdgeConfig| e.mqtt.as_ref().unwrap().min_free_disk;
        assert_eq!(
            reserve(edge),
            DiskReserve::Bytes(2 << 30),
            "parsed from YAML"
        );

        let mut unset = edge.clone();
        ServiceConfiguration::override_min_free_disk(&mut unset, None);
        assert_eq!(
            reserve(&unset),
            DiskReserve::Bytes(2 << 30),
            "no flag: YAML value kept"
        );

        let mut flagged = edge.clone();
        ServiceConfiguration::override_min_free_disk(
            &mut flagged,
            Some(DiskReserve::Percent(10.0)),
        );
        assert_eq!(reserve(&flagged), DiskReserve::Percent(10.0), "flag wins");
    }

    #[test]
    fn mqtt_security_flags_win_and_tls_moves_mqtt_to_8883() {
        use crate::cli::up::MqttSecurityFlags;
        use danube_edge::config::{MqttAuthMode, MqttTls};
        let edge = || {
            ServiceConfiguration::edge_zero_yaml(
                Path::new("/tmp/danube-edge"),
                Some("e1".to_string()),
                "http://cloud:6650".to_string(),
                None,
                None,
            )
            .unwrap()
            .edge_config
            .unwrap()
            .inline
        };
        let mqtt = |e: &danube_edge::config::EdgeConfig| e.mqtt.clone().unwrap();
        let tls = MqttTls {
            cert: "c".into(),
            key: "k".into(),
            client_ca: None,
        };

        // No flags: nothing changes.
        let mut e = edge();
        ServiceConfiguration::override_mqtt_security(&mut e, &MqttSecurityFlags::default(), None);
        assert_eq!(mqtt(&e).listener, "0.0.0.0:1883");
        assert_eq!(mqtt(&e).tls, None);

        // TLS without --mqtt-listen: 8883. With it: the given address.
        let flags = MqttSecurityFlags {
            tls: Some(tls.clone()),
            auth: Some(MqttAuthMode::Jwt),
            jwt_secret: Some("s".into()),
            allowed_topics: Some("d/{id}/#".into()),
        };
        let mut e = edge();
        ServiceConfiguration::override_mqtt_security(&mut e, &flags, None);
        assert_eq!(mqtt(&e).listener, "0.0.0.0:8883");
        assert_eq!(mqtt(&e).tls, Some(tls.clone()));
        assert_eq!(mqtt(&e).auth.mode, MqttAuthMode::Jwt);
        assert_eq!(mqtt(&e).auth.jwt_secret.as_deref(), Some("s"));
        assert_eq!(mqtt(&e).auth.allowed_topics.as_deref(), Some("d/{id}/#"));

        let mut e = edge();
        e.mqtt.as_mut().unwrap().listener = "0.0.0.0:1884".into();
        ServiceConfiguration::override_mqtt_security(&mut e, &flags, Some("0.0.0.0:1884"));
        assert_eq!(mqtt(&e).listener, "0.0.0.0:1884");
    }

    #[test]
    fn cloud_tls_flags_win_over_recovery_config_field_by_field() {
        use danube_edge::config::{CloudTls, EdgeConfig};
        let mut edge = EdgeConfig::from_str(
            "edge:\n  edge_name: e1\n  cluster_url: https://cloud:6650\n  tls:\n    ca_cert: /etc/yaml-ca.pem\n    cert: /etc/yaml.pem\n    key: /etc/yaml-key.pem\n",
        )
        .unwrap();
        ServiceConfiguration::override_cloud_tls(&mut edge, &CloudTls::default());
        assert_eq!(
            edge.edge.tls.ca_cert.as_deref(),
            Some("/etc/yaml-ca.pem"),
            "no flag: YAML kept"
        );

        let flags = CloudTls {
            ca_cert: Some("/flag-ca.pem".into()),
            cert: None,
            key: None,
        };
        ServiceConfiguration::override_cloud_tls(&mut edge, &flags);
        assert_eq!(edge.edge.tls.ca_cert.as_deref(), Some("/flag-ca.pem"));
        assert_eq!(
            edge.edge.tls.cert.as_deref(),
            Some("/etc/yaml.pem"),
            "unset flag: YAML kept"
        );
        assert_eq!(edge.edge.tls.key.as_deref(), Some("/etc/yaml-key.pem"));
    }

    #[test]
    fn edge_config_file_replaces_the_default_mappings() {
        let mut config = ServiceConfiguration::edge_zero_yaml(
            Path::new("/tmp/danube-edge"),
            Some("plant-7".to_string()),
            "http://cloud:6650".to_string(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(config.edge_mapping_lines(), vec!["# -> /plant-7/ingest"]);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("plant-7.yaml");
        std::fs::write(
            &file,
            "topic_mappings:\n  - mqtt_pattern: sensors/+/t\n    danube_topic: /plant-7/t\n    schema_subject: t-events\n    validation_policy: enforce\n",
        )
        .unwrap();
        config.apply_edge_mapping_file(&file).unwrap();
        assert_eq!(
            config.edge_mapping_lines(),
            vec!["sensors/+/t -> /plant-7/t (schema t-events, enforce)"]
        );

        std::fs::write(
            &file,
            "topic_mappings:\n  - mqtt_pattern: a\n    danube_topic: /other/a\n",
        )
        .unwrap();
        let err = config
            .apply_edge_mapping_file(&file)
            .unwrap_err()
            .to_string();
        assert!(err.contains("must be under /plant-7/"), "{err}");
        assert_eq!(
            config.edge_mapping_lines().len(),
            1,
            "a bad file changes nothing"
        );
    }

    #[test]
    fn builds_edge_zero_yaml_configuration() {
        let config = ServiceConfiguration::edge_zero_yaml(
            Path::new("/tmp/danube-edge"),
            Some("edge-custom".to_string()),
            "https://cloud.example:6650".to_string(),
            Some("0.0.0.0:1884".to_string()),
            Some("tok".into()),
        )
        .expect("edge zero-YAML config");

        assert!(config.load_manager.is_none());
        let edge_cfg = config.edge_config.expect("edge_config");
        assert_eq!(edge_cfg.token_override.as_deref(), Some("tok"));
        assert_eq!(edge_cfg.inline.edge.edge_name, "edge-custom");
        assert_eq!(
            edge_cfg.inline.edge.cluster_url,
            "https://cloud.example:6650"
        );
        assert_eq!(
            edge_cfg.inline.mqtt.as_ref().map(|m| m.listener.as_str()),
            Some("0.0.0.0:1884")
        );
    }

    #[test]
    fn recovery_config_yaml_round_trip() {
        let yaml_in = super::RecoveryConfig {
            auto_create_topics: Some(true),
            storage: Some(StorageConfig::SharedFs {
                local_wal_root: Some("/mnt/nvme/wal".to_string()),
                metadata_prefix: Some("/danube".to_string()),
                durable: Some(crate::storage_configuration::SharedFsDurableNode {
                    root: "/mnt/shared".to_string(),
                }),
                local_retention: None,
                wal: Default::default(),
                write_buffer: None,
            }),
            load_manager: Some(
                crate::danube_service::load_manager::config::LoadManagerConfig::default(),
            ),
            broker_addr: Some("127.0.0.1:6650".to_string()),
            admin_addr: Some("127.0.0.1:50051".to_string()),
            ..Default::default()
        };

        let serialized = serde_yaml::to_string(&yaml_in).expect("serialize recovery config YAML");
        let tmp_dir = std::env::temp_dir().join(format!("danube_rt_{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).expect("create temp dir");
        let rec_path = tmp_dir.join("recovery.yml");
        std::fs::write(&rec_path, &serialized).expect("write recovery.yml");

        let mut cfg =
            ServiceConfiguration::cluster_zero_yaml(&tmp_dir).expect("cluster zero-YAML config");
        cfg.apply_recovery_config(&rec_path)
            .expect("apply exported YAML recovery config");
        let _ = std::fs::remove_dir_all(&tmp_dir);

        assert!(matches!(cfg.storage, StorageConfig::SharedFs { .. }));
        assert_eq!(cfg.storage.local_wal_root(), Some("/mnt/nvme/wal"));
        assert_eq!(cfg.broker_addr.to_string(), "127.0.0.1:6650");
        assert_eq!(cfg.admin_addr.to_string(), "127.0.0.1:50051");
    }
}
