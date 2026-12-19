use super::*;
use crate::security::config::{AuthConfig, AuthMode, JwtConfig};

fn s3_recovery() -> RecoveryConfig {
    RecoveryConfig {
        auth: Some(AuthConfig {
            mode: AuthMode::Tls,
            tls: None,
            jwt: Some(JwtConfig {
                secret_key: "super-secret".into(),
                issuer: "danube".into(),
                expiration_time: 3600,
            }),
            super_admins: vec!["admin".into()],
        }),
        storage: Some(StorageConfig::ObjectStore {
            local_wal_root: None,
            metadata_prefix: None,
            durable: Some(ObjectStoreNode::S3 {
                root: "s3://bucket".into(),
                region: Some("eu-west-1".into()),
                endpoint: None,
                access_key: Some("AKIA123".into()),
                secret_key: Some("s3-secret".into()),
                profile: None,
                role_arn: None,
                session_token: Some("sess-tok-999".into()),
                anonymous: None,
                virtual_host_style: None,
            }),
            local_retention: None,
            wal: WalNode::default(),
            write_buffer: Some(WriteBufferNode {
                backend: "valkey".into(),
                endpoints: vec![
                    "redis://default:vk-pass@valkey:6379".into(),
                    "redis://valkey-2:6379".into(),
                ],
                wait_replicas: None,
                wait_timeout_ms: None,
                on_wait_timeout: None,
                max_cached_closed_segments: None,
            }),
        }),
        ..Default::default()
    }
}

#[test]
fn redacts_jwt_object_store_and_valkey_secrets() {
    let mut recovery = s3_recovery();
    redact_recovery_secrets(&mut recovery);
    let yaml = serde_yaml::to_string(&recovery).unwrap();

    for secret in [
        "super-secret",
        "AKIA123",
        "s3-secret",
        "sess-tok-999",
        "vk-pass",
    ] {
        assert!(!yaml.contains(secret), "secret {secret} leaked:\n{yaml}");
    }
    // Non-secret values are kept so the export stays useful.
    for kept in [
        "s3://bucket",
        "eu-west-1",
        "admin",
        "redis://valkey-2:6379",
        "default:",
    ] {
        assert!(yaml.contains(kept), "expected {kept} in:\n{yaml}");
    }
}

#[test]
fn redacts_url_passwords() {
    assert_eq!(
        redact_url_password("redis://user:pw@host:6379"),
        "redis://user:<redacted>@host:6379"
    );
    assert_eq!(
        redact_url_password("redis://pw@host:6379"),
        "redis://<redacted>@host:6379"
    );
    assert_eq!(
        redact_url_password("redis://host:6379"),
        "redis://host:6379"
    );
}

#[test]
fn redacts_object_store_options() {
    let mut opts = std::collections::HashMap::from([
        ("region".to_string(), "us-east-1".to_string()),
        ("secret_key".to_string(), "x".to_string()),
        ("account_key".to_string(), "y".to_string()),
    ]);
    redact_object_store_options(&mut opts);
    assert_eq!(opts["region"], "us-east-1");
    assert_eq!(opts["secret_key"], REDACTED);
    assert_eq!(opts["account_key"], REDACTED);
}
