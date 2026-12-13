use super::*;
use crate::cli::Cli;
use clap::error::ErrorKind;
use clap::Parser;

fn up(args: &[&str]) -> std::result::Result<UpOptions, clap::Error> {
    let mut argv = vec!["danube", "up"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv)?;
    match cli.command {
        Some(crate::cli::Command::Up(up)) => Ok(up.into()),
        other => panic!("expected up command, got {:?}", other.is_some()),
    }
}

#[test]
fn standalone_defaults_data_dir() {
    let opts = up(&["standalone"]).unwrap();
    assert_eq!(opts.mode, BrokerMode::Standalone);
    assert_eq!(opts.data_dir, DEFAULT_DATA_DIR);
    assert!(opts.data_dir_defaulted);
    assert_eq!(opts.raft_port, 7650);
    assert_eq!(opts.node_role, NodeRole::All);
}

#[test]
fn standalone_rejects_cluster_flags() {
    let err = up(&["standalone", "--seed-nodes", "a:7650"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::UnknownArgument);
    let err = up(&["standalone", "--join"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::UnknownArgument);
}

#[test]
fn cluster_requires_data_dir() {
    let err = up(&["cluster", "--single-node"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    assert!(err.to_string().contains("--data-dir"));
}

#[test]
fn cluster_membership_variants() {
    let o = up(&["cluster", "--data-dir", "/d"]).unwrap();
    assert_eq!(o.membership, Membership::Implicit);
    let o = up(&["cluster", "--data-dir", "/d", "--single-node"]).unwrap();
    assert_eq!(o.membership, Membership::SingleNode);
    let o = up(&[
        "cluster",
        "--data-dir",
        "/d",
        "--seed-nodes",
        "n1:7650, n2:7650",
    ])
    .unwrap();
    assert_eq!(o.membership, Membership::Seeds);
    assert_eq!(o.seed_nodes, vec!["n1:7650", "n2:7650"]);
    let o = up(&["cluster", "--data-dir", "/d", "--join"]).unwrap();
    assert_eq!(o.membership, Membership::Join);
    assert!(o.join);
}

#[test]
fn cluster_membership_flags_conflict() {
    let err = up(&[
        "cluster",
        "--data-dir",
        "/d",
        "--join",
        "--seed-nodes",
        "a:1",
    ])
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
    let err = up(&["cluster", "--data-dir", "/d", "--single-node", "--join"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
}

#[test]
fn edge_requires_name_and_cloud_endpoint() {
    let err = up(&["edge", "--data-dir", "/d", "--name", "e1"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    assert!(err.to_string().contains("--cloud-endpoint"));
    let err = up(&[
        "edge",
        "--data-dir",
        "/d",
        "--cloud-endpoint",
        "http://c:6650",
    ])
    .unwrap_err();
    assert!(err.to_string().contains("--name"));
    let o = up(&[
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
        "--mqtt-listen",
        "0.0.0.0:1884",
        "--cloud-token",
        "t",
    ])
    .unwrap();
    assert_eq!(o.mode, BrokerMode::Edge);
    assert_eq!(o.edge_name.as_deref(), Some("e1"));
    assert_eq!(o.mqtt_addr.as_deref(), Some("0.0.0.0:1884"));
    assert_eq!(o.cloud_token.as_deref(), Some("t"));
    assert_eq!(o.mqtt_durability, MqttDurability::Fsync);
}

#[test]
fn edge_min_free_disk() {
    let base = [
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
        "--min-free-disk",
    ];
    let o = up(&[&base[..], &["2GiB"]].concat()).unwrap();
    assert_eq!(
        o.min_free_disk,
        Some(danube_edge::disk::DiskReserve::Bytes(2 << 30))
    );
    let o = up(&[&base[..], &["10%"]].concat()).unwrap();
    assert_eq!(
        o.min_free_disk,
        Some(danube_edge::disk::DiskReserve::Percent(10.0))
    );
    assert!(up(&[&base[..], &["lots"]].concat()).is_err());
}

#[test]
fn edge_config_flag() {
    let base = [
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "http://c:6650",
    ];
    assert_eq!(up(&base).unwrap().edge_config, None);
    let o = up(&[&base[..], &["--edge-config", "/etc/danube/e1.yaml"]].concat()).unwrap();
    assert_eq!(o.edge_config.as_deref(), Some("/etc/danube/e1.yaml"));
    assert!(
        up(&["standalone", "--edge-config", "x.yaml"]).is_err(),
        "edge only"
    );
}

#[test]
fn edge_cloud_tls_flags() {
    let base = [
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
    ];
    let o = up(&base).unwrap();
    assert_eq!(o.cloud_tls, Default::default());
    let o = up(&[&base[..], &["--cloud-ca-cert", "ca.pem"]].concat()).unwrap();
    assert_eq!(o.cloud_tls.ca_cert.as_deref(), Some("ca.pem"));
    assert!(o.cloud_tls.cert.is_none());
    let mtls = [
        "--cloud-ca-cert",
        "ca.pem",
        "--cloud-tls-cert",
        "edge.pem",
        "--cloud-tls-key",
        "edge-key.pem",
    ];
    let o = up(&[&base[..], &mtls[..]].concat()).unwrap();
    assert_eq!(o.cloud_tls.cert.as_deref(), Some("edge.pem"));
    assert_eq!(o.cloud_tls.key.as_deref(), Some("edge-key.pem"));
    assert!(o.cloud_tls.validate().is_ok());
    // A certificate needs its key and the other way round.
    let err = up(&[&base[..], &["--cloud-tls-cert", "edge.pem"]].concat()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    let err = up(&[&base[..], &["--cloud-tls-key", "k.pem"]].concat()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
}

#[test]
fn edge_mqtt_security_flags() {
    use danube_edge::config::{MqttAuthMode, MqttTls};
    let base = [
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
    ];
    let o = up(&base).unwrap();
    assert_eq!(o.mqtt_security, MqttSecurityFlags::default());
    assert_eq!(o.mqtt_security.default_listen(), "0.0.0.0:1883");

    let flags = [
        "--mqtt-tls-cert",
        "s.pem",
        "--mqtt-tls-key",
        "s-key.pem",
        "--mqtt-tls-ca",
        "devices-ca.pem",
        "--mqtt-auth",
        "mtls",
        "--mqtt-allowed-topics",
        "devices/{id}/#",
    ];
    let o = up(&[&base[..], &flags[..]].concat()).unwrap();
    let sec = &o.mqtt_security;
    assert_eq!(
        sec.tls,
        Some(MqttTls {
            cert: "s.pem".into(),
            key: "s-key.pem".into(),
            client_ca: Some("devices-ca.pem".into()),
        })
    );
    assert_eq!(sec.auth, Some(MqttAuthMode::Mtls));
    assert_eq!(sec.allowed_topics.as_deref(), Some("devices/{id}/#"));
    assert_eq!(sec.default_listen(), "0.0.0.0:8883");

    let o = up(&[&base[..], &["--mqtt-auth", "jwt", "--mqtt-jwt-secret", "s"]].concat()).unwrap();
    assert_eq!(o.mqtt_security.auth, Some(MqttAuthMode::Jwt));
    assert_eq!(o.mqtt_security.jwt_secret.as_deref(), Some("s"));

    assert!(up(&[&base[..], &["--mqtt-auth", "password"]].concat()).is_err());
    let err = up(&[&base[..], &["--mqtt-allowed-topics", "devices/#/temp"]].concat()).unwrap_err();
    assert!(
        err.to_string().contains("'#' must be the last level"),
        "{err}"
    );
    let err = up(&[&base[..], &["--mqtt-tls-cert", "s.pem"]].concat()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    let err = up(&[&base[..], &["--mqtt-tls-ca", "ca.pem"]].concat()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
}

#[test]
fn debug_output_never_shows_secrets() {
    let o = up(&[
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
        "--cloud-token",
        "cloud-token-value",
        "--jwt-secret",
        "cluster-secret-value",
        "--mqtt-auth",
        "jwt",
        "--mqtt-jwt-secret",
        "device-secret-value",
    ])
    .unwrap();
    let out = format!("{o:?}");
    for secret in [
        "cloud-token-value",
        "cluster-secret-value",
        "device-secret-value",
    ] {
        assert!(!out.contains(secret), "{secret} in {out}");
    }
    assert_eq!(
        o.cloud_token.as_deref(),
        Some("cloud-token-value"),
        "value kept"
    );
}

#[test]
fn edge_open_mqtt_warnings() {
    let base = [
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
    ];
    let warned = |extra: &[&str]| {
        let o = up(&[&base[..], extra].concat()).unwrap();
        warnings(&o, &DataDirState::Fresh).join("\n")
    };
    assert!(warned(&[]).contains("accepts any device"));
    assert!(warned(&[]).contains("without --cloud-ca-cert"));
    assert!(!warned(&["--cloud-ca-cert", "ca.pem"]).contains("without --cloud-ca-cert"));
    assert!(!warned(&["--mqtt-listen", "127.0.0.1:1883"]).contains("accepts any device"));
    let jwt = ["--mqtt-auth", "jwt", "--mqtt-jwt-secret", "s"];
    assert!(warned(&jwt).contains("clear text"));
    let tls = ["--mqtt-tls-cert", "c", "--mqtt-tls-key", "k"];
    let w = warned(&[&jwt[..], &tls[..]].concat());
    assert!(
        !w.contains("clear text") && !w.contains("accepts any device"),
        "{w}"
    );
}

#[test]
fn edge_mqtt_durability_os_cache() {
    let o = up(&[
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
        "--mqtt-durability",
        "os-cache",
    ])
    .unwrap();
    assert_eq!(o.mqtt_durability, MqttDurability::OsCache);
    assert_eq!(
        o.min_free_disk, None,
        "unset: the config's value (default 5%) stays"
    );
    assert!(up(&[
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--cloud-endpoint",
        "https://c:6650",
        "--mqtt-durability",
        "none",
    ])
    .is_err());
}

#[test]
fn edge_cloud_endpoint_optional_with_recovery_config() {
    let o = up(&[
        "edge",
        "--data-dir",
        "/d",
        "--name",
        "e1",
        "--recovery-config",
        "r.yaml",
    ])
    .unwrap();
    assert!(o.cloud_endpoint.is_none());
}

#[test]
fn tls_auth_requires_cert_files() {
    let err = up(&["standalone", "--auth", "tls"]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    let o = up(&[
        "cluster",
        "--data-dir",
        "/d",
        "--single-node",
        "--auth",
        "tls",
        "--tls-cert",
        "c.pem",
        "--tls-key",
        "k.pem",
        "--ca-cert",
        "ca.pem",
        "--jwt-secret",
        "s",
        "--super-admin",
        "admin,ops",
        "--super-admin",
        "root",
        "--role",
        "lakehouse",
    ])
    .unwrap();
    assert_eq!(o.auth, Some(AuthMode::Tls));
    assert_eq!(o.super_admins, vec!["admin", "ops", "root"]);
    assert_eq!(o.node_role, NodeRole::Lakehouse);
}

#[test]
fn network_and_node_flags() {
    let o = up(&[
        "standalone",
        "--listen",
        "0.0.0.0:6650",
        "--admin-listen",
        "0.0.0.0:6651",
        "--metrics-listen",
        "0.0.0.0:9040",
        "--advertised-addr",
        "broker1:6650",
        "--connect-url",
        "https://proxy:443",
        "--wal-dir",
        "/mnt/nvme",
        "--raft-port",
        "7700",
        "--dry-run",
    ])
    .unwrap();
    assert_eq!(o.broker_addr.as_deref(), Some("0.0.0.0:6650"));
    assert_eq!(o.admin_addr.as_deref(), Some("0.0.0.0:6651"));
    assert_eq!(o.prom_exporter.as_deref(), Some("0.0.0.0:9040"));
    assert_eq!(o.advertised_addr.as_deref(), Some("broker1:6650"));
    assert_eq!(o.connect_url.as_deref(), Some("https://proxy:443"));
    assert_eq!(o.wal_dir.as_deref(), Some("/mnt/nvme"));
    assert_eq!(o.raft_port, 7700);
    assert!(o.dry_run);
}

#[test]
fn bare_up_shows_modes() {
    let err = Cli::try_parse_from(["danube", "up"]).unwrap_err();
    assert_eq!(
        err.kind(),
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    );
    let rendered = err.to_string();
    assert!(rendered.contains("standalone"));
    assert!(rendered.contains("cluster"));
    assert!(rendered.contains("edge"));
}

#[test]
fn data_dir_marker_guards_mode() {
    let tmp = std::env::temp_dir().join(format!("danube-marker-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    assert_eq!(
        inspect_data_dir(&tmp, BrokerMode::Cluster).unwrap(),
        DataDirState::Fresh
    );
    write_node_marker(&tmp, BrokerMode::Cluster).unwrap();
    assert_eq!(
        inspect_data_dir(&tmp, BrokerMode::Cluster).unwrap(),
        DataDirState::Existing
    );
    let err = inspect_data_dir(&tmp, BrokerMode::Standalone).unwrap_err();
    assert!(err.to_string().contains("refusing to start"));
    let _ = std::fs::remove_dir_all(&tmp);

    // Legacy directory with Raft state but no marker
    std::fs::create_dir_all(tmp.join("raft")).unwrap();
    std::fs::write(tmp.join("raft").join("node_id"), "1").unwrap();
    assert_eq!(
        inspect_data_dir(&tmp, BrokerMode::Standalone).unwrap(),
        DataDirState::LegacyUnmarked
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn implicit_single_node_warns_only_when_fresh() {
    let o = up(&["cluster", "--data-dir", "/d"]).unwrap();
    assert_eq!(warnings(&o, &DataDirState::Fresh).len(), 1);
    assert!(warnings(&o, &DataDirState::Existing).is_empty());
    let o = up(&["cluster", "--data-dir", "/d", "--single-node"]).unwrap();
    assert!(warnings(&o, &DataDirState::Fresh).is_empty());
}
