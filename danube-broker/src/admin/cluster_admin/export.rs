//! `cluster export-config`: export the running configuration as a recovery file,
//! with secrets redacted unless asked for.

use crate::admin::DanubeAdminImpl;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use crate::service_configuration::RecoveryConfig;
use crate::storage_configuration::{
    LocalRetentionNode, ObjectStoreNode, SharedFsDurableNode, StorageConfig, WalFlushNode, WalNode,
    WalRotationNode, WriteBufferNode,
};
use danube_core::admin_proto::{ExportClusterConfigRequest, ExportClusterConfigResponse};
use danube_persistent_storage::valkey::config::WaitTimeoutPolicy;
use danube_persistent_storage::{
    ObjectStoreBackend, ObjectStoreConfig, StorageFactory, StorageMode,
};
use tonic::{Request, Response, Status};

pub(super) async fn export_cluster_config(
    admin: &DanubeAdminImpl,
    request: Request<ExportClusterConfigRequest>,
) -> Result<Response<ExportClusterConfigResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let factory = admin.broker_service.storage_factory();
    let mut recovery = RecoveryConfig {
        super_admins: if admin.auth.super_admins.is_empty() {
            None
        } else {
            Some(admin.auth.super_admins.clone())
        },
        auto_create_topics: Some(admin.broker_service.auto_create_topics),
        storage: Some(build_export_storage_config(&factory)),
        load_manager: admin
            .cluster
            .as_ref()
            .map(|c| c.load_manager.current_config()),
        auth: Some(admin.auth.clone()),
        ..Default::default()
    };

    if let Some(broker_id) = req.broker_id.filter(|&id| id > 0) {
        if let Some(info) = admin
            .resources
            .cluster
            .get_broker_register_info(&broker_id.to_string())
            .await
        {
            if let Some(broker_url) = info.get("broker_url").and_then(|v| v.as_str()) {
                let stripped = strip_uri_scheme(broker_url);
                if !stripped.is_empty() {
                    recovery.broker_addr = Some(stripped);
                }
            }
            if let Some(admin_addr) = info.get("admin_addr").and_then(|v| v.as_str()) {
                let stripped = strip_uri_scheme(admin_addr);
                if !stripped.is_empty() {
                    recovery.admin_addr = Some(stripped);
                }
            }
        }
    }

    if !req.include_secrets {
        redact_recovery_secrets(&mut recovery);
    }

    let format_norm = req.format.trim().to_ascii_lowercase();
    let (fmt, content) = match format_norm.as_str() {
        "json" => (
            "json".to_string(),
            serde_json::to_string_pretty(&recovery).map_err(|e| {
                Status::internal(format!(
                    "failed to serialize recovery config to JSON: {}",
                    e
                ))
            })?,
        ),
        "" | "yaml" | "yml" => (
            "yaml".to_string(),
            serde_yaml::to_string(&recovery).map_err(|e| {
                Status::internal(format!(
                    "failed to serialize recovery config to YAML: {}",
                    e
                ))
            })?,
        ),
        other => {
            return Err(Status::invalid_argument(format!(
                "unsupported export format '{}'; expected 'yaml' or 'json'",
                other
            )));
        }
    };

    Ok(Response::new(ExportClusterConfigResponse {
        success: true,
        format: fmt,
        content,
    }))
}

pub(super) fn strip_uri_scheme(raw: &str) -> String {
    raw.trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_string()
}

/// Placeholder written in place of secrets in exported configuration.
pub(crate) const REDACTED: &str = "<redacted>";

/// Object store option keys that hold credentials.
const SECRET_OPTION_KEYS: &[&str] = &[
    "access_key",
    "secret_key",
    "session_token",
    "credentials_json",
    "account_key",
];

pub(super) fn redact_opt(value: &mut Option<String>) {
    if value.is_some() {
        *value = Some(REDACTED.to_string());
    }
}

/// Replace the password in a `scheme://user:password@host` URL, if any.
pub(super) fn redact_url_password(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let Some((userinfo, host)) = rest.rsplit_once('@') else {
        return url.to_string();
    };
    match userinfo.split_once(':') {
        Some((user, _password)) => format!("{scheme}://{user}:{REDACTED}@{host}"),
        // `redis://password@host` style: the whole userinfo is the secret
        None => format!("{scheme}://{REDACTED}@{host}"),
    }
}

/// Redact object store credential options in place.
pub(crate) fn redact_object_store_options(options: &mut std::collections::HashMap<String, String>) {
    for key in SECRET_OPTION_KEYS {
        if let Some(v) = options.get_mut(*key) {
            *v = REDACTED.to_string();
        }
    }
}

/// Remove secrets from an exported recovery config: the JWT signing secret,
/// object store credentials and passwords embedded in Valkey endpoint URLs.
pub(crate) fn redact_recovery_secrets(recovery: &mut RecoveryConfig) {
    if let Some(jwt) = recovery.auth.as_mut().and_then(|a| a.jwt.as_mut()) {
        jwt.secret_key = REDACTED.into();
    }

    let Some(storage) = recovery.storage.as_mut() else {
        return;
    };
    let write_buffer = match storage {
        StorageConfig::Local { write_buffer, .. } => write_buffer,
        StorageConfig::SharedFs { write_buffer, .. } => write_buffer,
        StorageConfig::ObjectStore {
            durable,
            write_buffer,
            ..
        } => {
            match durable {
                Some(ObjectStoreNode::S3 {
                    access_key,
                    secret_key,
                    session_token,
                    ..
                }) => {
                    redact_opt(access_key);
                    redact_opt(secret_key);
                    redact_opt(session_token);
                }
                Some(ObjectStoreNode::Gcs {
                    credentials_json, ..
                }) => redact_opt(credentials_json),
                Some(ObjectStoreNode::Azblob { account_key, .. }) => redact_opt(account_key),
                None => {}
            }
            write_buffer
        }
    };
    if let Some(wb) = write_buffer.as_mut() {
        wb.endpoints = wb
            .endpoints
            .iter()
            .map(|e| redact_url_password(e))
            .collect();
    }
}

pub(super) fn build_export_storage_config(factory: &StorageFactory) -> StorageConfig {
    let wal_cfg = factory.current_wal_config();
    let deleter_cfg = factory.current_deleter_config();
    let wb_cfg = factory.current_write_buffer_config();

    let wal_node = WalNode {
        dir: wal_cfg
            .dir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        file_name: wal_cfg.file_name,
        rotation: if wal_cfg.rotate_max_bytes.is_some() || wal_cfg.rotate_max_seconds.is_some() {
            Some(WalRotationNode {
                max_bytes: wal_cfg.rotate_max_bytes,
                max_hours: wal_cfg.rotate_max_seconds.map(|s| s / 3600),
            })
        } else {
            None
        },
        advanced: None,
        cache_capacity: wal_cfg.cache_capacity,
        file_sync: if wal_cfg.flush_interval_ms.is_some() || wal_cfg.flush_max_batch_bytes.is_some()
        {
            Some(WalFlushNode {
                interval_ms: wal_cfg.flush_interval_ms,
                max_batch_bytes: wal_cfg.flush_max_batch_bytes,
            })
        } else {
            None
        },
    };

    let local_retention = deleter_cfg.map(|d| LocalRetentionNode {
        time_minutes: d.retention_time_minutes,
        size_mb: d.retention_size_mb,
        check_interval_minutes: Some(d.check_interval_minutes),
    });

    let write_buffer = wb_cfg.map(|wb| WriteBufferNode {
        backend: "valkey".to_string(),
        endpoints: wb.endpoints,
        wait_replicas: Some(wb.wait_replicas),
        wait_timeout_ms: Some(wb.wait_timeout_ms),
        on_wait_timeout: Some(match wb.on_wait_timeout {
            WaitTimeoutPolicy::Ack => "ack".to_string(),
            WaitTimeoutPolicy::Fail => "fail".to_string(),
        }),
        max_cached_closed_segments: Some(wb.max_cached_closed_segments),
    });

    let metadata_prefix = Some("/danube".to_string());
    let opt_wal_root = wal_cfg
        .dir
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned());

    match factory.current_mode() {
        StorageMode::Local => StorageConfig::Local {
            local_wal_root: opt_wal_root.unwrap_or_else(|| "./danube-data/wal".to_string()),
            metadata_prefix,
            local_retention,
            wal: wal_node,
            write_buffer,
        },
        StorageMode::SharedFs(sfs) => StorageConfig::SharedFs {
            local_wal_root: opt_wal_root,
            metadata_prefix,
            durable: Some(SharedFsDurableNode { root: sfs.root }),
            local_retention,
            wal: wal_node,
            write_buffer,
        },
        StorageMode::ObjectStore(ObjectStoreConfig::ObjectStore {
            backend,
            root,
            options,
        }) => {
            let durable = match backend {
                ObjectStoreBackend::S3 => ObjectStoreNode::S3 {
                    root,
                    region: options.get("region").cloned(),
                    endpoint: options.get("endpoint").cloned(),
                    access_key: options.get("access_key").cloned(),
                    secret_key: options.get("secret_key").cloned(),
                    profile: options.get("profile").cloned(),
                    role_arn: options.get("role_arn").cloned(),
                    session_token: options.get("session_token").cloned(),
                    anonymous: options.get("anonymous").and_then(|v| v.parse().ok()),
                    virtual_host_style: options
                        .get("virtual_host_style")
                        .and_then(|v| v.parse().ok()),
                },
                ObjectStoreBackend::Gcs => ObjectStoreNode::Gcs {
                    root,
                    project: options.get("project").cloned(),
                    credentials_json: options.get("credentials_json").cloned(),
                    credentials_path: options.get("credentials_path").cloned(),
                },
                ObjectStoreBackend::Azblob => ObjectStoreNode::Azblob {
                    root,
                    endpoint: options.get("endpoint").cloned(),
                    account_name: options.get("account_name").cloned(),
                    account_key: options.get("account_key").cloned(),
                },
            };
            StorageConfig::ObjectStore {
                local_wal_root: opt_wal_root,
                metadata_prefix,
                durable: Some(durable),
                local_retention,
                wal: wal_node,
                write_buffer,
            }
        }
        StorageMode::ObjectStore(ObjectStoreConfig::TestFilesystem { root }) => {
            StorageConfig::SharedFs {
                local_wal_root: opt_wal_root,
                metadata_prefix,
                durable: Some(SharedFsDurableNode { root }),
                local_retention,
                wal: wal_node,
                write_buffer,
            }
        }
    }
}

#[cfg(test)]
#[path = "export_test.rs"]
mod tests;
