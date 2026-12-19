//! Cluster storage handlers: shared filesystem or object store, write buffer and
//! WAL retention, with the per-broker status of each change.

use crate::admin::desired_state::{
    build_object_store_config, DesiredObjectStoreSpec, DesiredSharedFsSpec,
};
use crate::admin::DanubeAdminImpl;
use crate::danube_service::{ClusterWalRetentionSpec, ClusterWriteBufferSpec};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{
    BrokerStorageStatus, ClusterStorageStatusResponse, ConfigureClusterStorageRequest,
    ConfigureClusterStorageResponse, ConfigureObjectStoreRequest, ConfigureObjectStoreResponse,
    ConfigureWalRetentionRequest, ConfigureWalRetentionResponse, ConfigureWriteBufferRequest,
    ConfigureWriteBufferResponse, Empty, ObjectStoreConfigResponse,
};
use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_persistent_storage::{ObjectStoreBackend, ObjectStoreConfig, SharedFsConfig};
use tonic::{Request, Response, Status};

use super::export::{redact_object_store_options, redact_url_password};

pub(super) async fn configure_object_store(
    admin: &DanubeAdminImpl,
    request: Request<ConfigureObjectStoreRequest>,
) -> Result<Response<ConfigureObjectStoreResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    admin
        .apply_object_store_spec(&DesiredObjectStoreSpec {
            backend: req.backend.clone(),
            root: req.root.clone(),
            options: req.options.clone(),
            force: req.force,
        })
        .await?;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "configure_object_store",
        &req.root,
        serde_json::json!({ "backend": req.backend, "force": req.force }),
    )
    .await;

    Ok(Response::new(ConfigureObjectStoreResponse {
        success: true,
        message: format!("Configured {} object store at {}", req.backend, req.root),
    }))
}

pub(super) async fn get_object_store_config(
    admin: &DanubeAdminImpl,
    request: Request<Empty>,
) -> Result<Response<ObjectStoreConfigResponse>, Status> {
    let security_context = get_security_context(&request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let factory = admin.broker_service.storage_factory();
    let cloud_tiered_topics = factory.cloud_tiered_topic_count() as u32;
    match factory.current_object_store_config() {
        Some(ObjectStoreConfig::ObjectStore {
            backend,
            root,
            mut options,
        }) => {
            redact_object_store_options(&mut options);
            let backend_str = match backend {
                ObjectStoreBackend::S3 => "s3",
                ObjectStoreBackend::Gcs => "gcs",
                ObjectStoreBackend::Azblob => "azblob",
            }
            .to_string();
            Ok(Response::new(ObjectStoreConfigResponse {
                configured: true,
                backend: backend_str,
                root,
                options,
                cloud_tiered_topics,
            }))
        }
        Some(ObjectStoreConfig::TestFilesystem { root }) => {
            Ok(Response::new(ObjectStoreConfigResponse {
                configured: true,
                backend: "filesystem".to_string(),
                root,
                options: Default::default(),
                cloud_tiered_topics,
            }))
        }
        None => Ok(Response::new(ObjectStoreConfigResponse {
            configured: false,
            backend: String::new(),
            root: String::new(),
            options: Default::default(),
            cloud_tiered_topics,
        })),
    }
}

pub(super) async fn configure_cluster_storage(
    admin: &DanubeAdminImpl,
    request: Request<ConfigureClusterStorageRequest>,
) -> Result<Response<ConfigureClusterStorageResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let mode_norm = req.mode.trim().to_ascii_lowercase();
    let (active_mode, message) = match mode_norm.as_str() {
        "local" => {
            admin
                .broker_service
                .storage_factory()
                .configure_local_storage(req.force)
                .map_err(|e| {
                    Status::failed_precondition(format!("local storage config failed: {}", e))
                })?;
            let stored_doc = serde_json::json!({ "mode": "local" });
            admin
                .resources
                .cluster
                .create("/cluster/config/storage", stored_doc)
                .await
                .map_err(|e| {
                    Status::internal(format!("failed to persist /cluster/config/storage: {}", e))
                })?;
            (
                "local".to_string(),
                "Configured cluster storage mode: local".to_string(),
            )
        }
        "shared_fs" | "shared-fs" => {
            let spec = DesiredSharedFsSpec {
                root: req.root.clone(),
                force: req.force,
            };
            admin.apply_shared_fs_spec(&spec).await?;
            (
                "shared_fs".to_string(),
                format!("Configured shared_fs storage at {}", req.root),
            )
        }
        "object_store" | "object-store" => {
            let spec = DesiredObjectStoreSpec {
                backend: req.backend.clone(),
                root: req.root.clone(),
                options: req.options.clone(),
                force: req.force,
            };
            admin.apply_object_store_spec(&spec).await?;
            (
                "object_store".to_string(),
                format!("Configured {} object store at {}", req.backend, req.root),
            )
        }
        other => {
            return Err(Status::invalid_argument(format!(
                "unsupported storage mode '{}'; expected 'local', 'shared_fs', or 'object_store'",
                other
            )));
        }
    };

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "configure_cluster_storage",
        &active_mode,
        serde_json::json!({ "mode": active_mode, "backend": req.backend, "root": req.root, "force": req.force }),
    )
    .await;

    Ok(Response::new(ConfigureClusterStorageResponse {
        success: true,
        message,
        active_mode,
    }))
}

pub(super) async fn get_cluster_storage_status(
    admin: &DanubeAdminImpl,
    request: Request<Empty>,
) -> Result<Response<ClusterStorageStatusResponse>, Status> {
    let security_context = get_security_context(&request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let mut brokers = Vec::new();
    for broker_id in admin.resources.cluster.get_brokers().await {
        let key = format!(
            "{}/{}",
            crate::danube_service::storage_apply::STORAGE_STATUS_PREFIX,
            broker_id
        );
        let doc = MetadataStore::get(&admin.resources.store, &key, MetaOptions::None)
            .await
            .ok()
            .flatten();
        let status = match doc {
            Some(d) => BrokerStorageStatus {
                broker_id,
                desired: d["desired"].as_str().unwrap_or_default().to_string(),
                applied: d["applied"].as_bool().unwrap_or(false),
                error: d["error"].as_str().unwrap_or_default().to_string(),
                attempts: d["attempts"].as_u64().unwrap_or(0) as u32,
                updated_at_ms: d["updated_at_ms"].as_u64().unwrap_or(0),
                reported: true,
            },
            None => BrokerStorageStatus {
                broker_id,
                reported: false,
                ..Default::default()
            },
        };
        brokers.push(status);
    }
    brokers.sort_by(|a, b| a.broker_id.cmp(&b.broker_id));
    Ok(Response::new(ClusterStorageStatusResponse { brokers }))
}

pub(super) async fn configure_write_buffer(
    admin: &DanubeAdminImpl,
    request: Request<ConfigureWriteBufferRequest>,
) -> Result<Response<ConfigureWriteBufferResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;

    let mut spec = if req.enabled {
        let mut base = if let Ok(Some(val)) = admin
            .resources
            .store
            .get("/cluster/config/write_buffer", MetaOptions::None)
            .await
        {
            serde_json::from_value::<ClusterWriteBufferSpec>(val).unwrap_or_default()
        } else {
            ClusterWriteBufferSpec::default()
        };
        base.enabled = true;
        if !req.endpoints.is_empty() {
            base.endpoints = req.endpoints.clone();
        } else if base.endpoints.is_empty() {
            if let Some(cur) = admin
                .broker_service
                .storage_factory()
                .current_write_buffer_config()
            {
                base.endpoints = cur.endpoints;
            }
        }
        if let Some(ref profile) = req.profile {
            base.apply_profile(profile)
                .map_err(Status::invalid_argument)?;
        }
        if let Some(wait_replicas) = req.wait_replicas {
            base.wait_replicas = Some(wait_replicas);
        }
        if let Some(wait_timeout_ms) = req.wait_timeout_ms {
            base.wait_timeout_ms = Some(wait_timeout_ms);
        }
        if let Some(on_wait_timeout) = req.on_wait_timeout {
            base.on_wait_timeout = Some(on_wait_timeout);
        }
        if let Some(max_cached) = req.max_cached_closed_segments {
            base.max_cached_closed_segments = Some(max_cached);
        }
        base
    } else {
        ClusterWriteBufferSpec {
            enabled: false,
            ..Default::default()
        }
    };

    admin.apply_write_buffer_spec(&spec).await?;

    let effective_profile = spec.profile.take().unwrap_or_else(|| {
        if spec.enabled {
            "custom".to_string()
        } else {
            "disabled".to_string()
        }
    });

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "configure_write_buffer",
        "cluster",
        serde_json::json!({
            "enabled": req.enabled,
            "profile": effective_profile,
            "endpoints": spec.endpoints.iter().map(|e| redact_url_password(e)).collect::<Vec<_>>(),
        }),
    )
    .await;

    Ok(Response::new(ConfigureWriteBufferResponse {
        success: true,
        message: if req.enabled {
            format!("Write buffer enabled (profile={})", effective_profile)
        } else {
            "Write buffer disabled".to_string()
        },
        enabled: req.enabled,
        effective_profile,
    }))
}

pub(super) async fn configure_wal_retention(
    admin: &DanubeAdminImpl,
    request: Request<ConfigureWalRetentionRequest>,
) -> Result<Response<ConfigureWalRetentionResponse>, Status> {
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
    let mut spec = if let Ok(Some(val)) = admin
        .resources
        .store
        .get("/cluster/config/wal", MetaOptions::None)
        .await
    {
        serde_json::from_value::<ClusterWalRetentionSpec>(val).unwrap_or_default()
    } else {
        let wal = factory.current_wal_config();
        let del = factory.current_deleter_config();
        ClusterWalRetentionSpec {
            retention_time_minutes: del.as_ref().and_then(|d| d.retention_time_minutes),
            retention_size_mb: del.as_ref().and_then(|d| d.retention_size_mb),
            check_interval_minutes: del.as_ref().map(|d| d.check_interval_minutes),
            rotate_max_bytes: wal.rotate_max_bytes,
            rotate_max_hours: wal.rotate_max_seconds.map(|s| s / 3600),
            cache_capacity: wal.cache_capacity,
            flush_interval_ms: wal.flush_interval_ms,
            flush_max_batch_bytes: wal.flush_max_batch_bytes,
        }
    };

    if req.clear_retention {
        spec.retention_time_minutes = None;
        spec.retention_size_mb = None;
        spec.check_interval_minutes = None;
    } else {
        if req.retention_time_minutes.is_some() {
            spec.retention_time_minutes = req.retention_time_minutes;
        }
        if req.retention_size_mb.is_some() {
            spec.retention_size_mb = req.retention_size_mb;
        }
        if req.check_interval_minutes.is_some() {
            spec.check_interval_minutes = req.check_interval_minutes;
        }
    }
    if req.rotate_max_bytes.is_some() {
        spec.rotate_max_bytes = req.rotate_max_bytes;
    }
    if req.rotate_max_hours.is_some() {
        spec.rotate_max_hours = req.rotate_max_hours;
    }
    if let Some(cap) = req.cache_capacity {
        spec.cache_capacity = Some(cap as usize);
    }
    if req.flush_interval_ms.is_some() {
        spec.flush_interval_ms = req.flush_interval_ms;
    }
    if let Some(batch) = req.flush_max_batch_bytes {
        spec.flush_max_batch_bytes = Some(batch as usize);
    }

    let stored_doc = serde_json::to_value(&spec)
        .map_err(|e| Status::internal(format!("failed to serialize WAL config: {}", e)))?;
    admin
        .resources
        .cluster
        .create("/cluster/config/wal", stored_doc.clone())
        .await
        .map_err(|e| Status::internal(format!("failed to persist /cluster/config/wal: {}", e)))?;

    spec.apply_to_factory(&factory);

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "configure_wal_retention",
        "cluster",
        stored_doc,
    )
    .await;

    Ok(Response::new(ConfigureWalRetentionResponse {
        success: true,
        message: "Updated cluster WAL and retention configuration".to_string(),
    }))
}

impl DanubeAdminImpl {
    pub(super) async fn apply_shared_fs_spec(
        &self,
        spec: &DesiredSharedFsSpec,
    ) -> Result<(), Status> {
        let cfg = SharedFsConfig {
            root: spec.root.clone(),
        };
        self.broker_service
            .storage_factory()
            .configure_shared_fs(cfg, spec.force)
            .map_err(|e| Status::failed_precondition(format!("shared_fs config failed: {}", e)))?;

        let stored_doc = serde_json::json!({
            "mode": "shared_fs",
            "root": spec.root,
        });
        self.resources
            .cluster
            .create("/cluster/config/storage", stored_doc)
            .await
            .map_err(|e| {
                Status::internal(format!("failed to persist /cluster/config/storage: {}", e))
            })?;
        Ok(())
    }

    pub(super) async fn apply_write_buffer_spec(
        &self,
        spec: &ClusterWriteBufferSpec,
    ) -> Result<(), Status> {
        let mut effective = spec.clone();
        if effective.enabled {
            if let Some(ref profile) = effective.profile.clone() {
                // Only apply profile defaults for unspecified fields if coming from declarative manifest
                let mut profiled = ClusterWriteBufferSpec::default();
                profiled
                    .apply_profile(profile)
                    .map_err(Status::invalid_argument)?;
                if effective.wait_replicas.is_none() {
                    effective.wait_replicas = profiled.wait_replicas;
                }
                if effective.wait_timeout_ms.is_none() {
                    effective.wait_timeout_ms = profiled.wait_timeout_ms;
                }
                if effective.on_wait_timeout.is_none() {
                    effective.on_wait_timeout = profiled.on_wait_timeout;
                }
                if effective.max_cached_closed_segments.is_none() {
                    effective.max_cached_closed_segments = profiled.max_cached_closed_segments;
                }
            }
        }

        let wb_cfg = effective
            .to_write_buffer_config()
            .map_err(Status::invalid_argument)?;
        self.broker_service
            .storage_factory()
            .configure_write_buffer(wb_cfg)
            .await
            .map_err(|e| {
                Status::failed_precondition(format!("write_buffer config failed: {}", e))
            })?;

        let stored_doc = serde_json::to_value(&effective).map_err(|e| {
            Status::internal(format!("failed to serialize write_buffer config: {}", e))
        })?;
        self.resources
            .cluster
            .create("/cluster/config/write_buffer", stored_doc)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "failed to persist /cluster/config/write_buffer: {}",
                    e
                ))
            })?;
        Ok(())
    }

    pub(super) async fn apply_object_store_spec(
        &self,
        spec: &DesiredObjectStoreSpec,
    ) -> Result<(), Status> {
        let cfg =
            build_object_store_config(&spec.backend, spec.root.clone(), spec.options.clone())?;
        self.broker_service
            .storage_factory()
            .configure_object_store(cfg, spec.force)
            .await
            .map_err(|e| {
                Status::failed_precondition(format!("object store config failed: {}", e))
            })?;

        let stored_doc = serde_json::json!({
            "mode": "object_store",
            "backend": spec.backend,
            "root": spec.root,
            "options": spec.options,
        });
        self.resources
            .cluster
            .create("/cluster/config/storage", stored_doc)
            .await
            .map_err(|e| {
                Status::internal(format!("failed to persist /cluster/config/storage: {}", e))
            })?;
        Ok(())
    }
}
