//! Cluster-managed lakehouse export (ADR 0013): the handlers and their helpers.
//!
//! Settings are one JSON document in Raft at `/cluster/config/lakehouse`. Every
//! broker's lakehouse supervisor reads it and exports the topics it owns.

use crate::admin::DanubeAdminImpl;
use crate::lakehouse::{export_storage, normalize_topic, LakehouseSpec, LAKEHOUSE_CONFIG_PATH};
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{
    Empty, LakehouseConfigResponse, LakehouseStatusRequest, LakehouseStatusResponse,
    LakehouseTopicStatus, UpdateLakehouseConfigRequest,
};
use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_persistent_storage::StorageMode;
use tonic::{Request, Response, Status};
use tracing::info;

impl DanubeAdminImpl {
    /// The stored lakehouse settings, `None` when export was never configured.
    pub(crate) async fn load_lakehouse_spec(&self) -> Result<Option<LakehouseSpec>, Status> {
        match self
            .resources
            .store
            .get(LAKEHOUSE_CONFIG_PATH, MetaOptions::None)
            .await
        {
            Ok(Some(v)) => LakehouseSpec::from_value(&v)
                .map(Some)
                .map_err(Status::internal),
            Ok(None) => Ok(None),
            Err(e) => Err(Status::internal(format!(
                "failed to read {}: {}",
                LAKEHOUSE_CONFIG_PATH, e
            ))),
        }
    }

    /// Validates and stores `spec` (the whole document).
    pub(crate) async fn store_lakehouse_spec(&self, spec: &LakehouseSpec) -> Result<(), Status> {
        spec.validate().map_err(Status::invalid_argument)?;
        let doc = serde_json::to_value(spec).map_err(|e| {
            Status::internal(format!("failed to serialize lakehouse config: {}", e))
        })?;
        self.resources
            .cluster
            .create(LAKEHOUSE_CONFIG_PATH, doc)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "failed to persist {}: {}",
                    LAKEHOUSE_CONFIG_PATH, e
                ))
            })
    }

    pub(crate) async fn lakehouse_config_response(
        &self,
        spec: Option<&LakehouseSpec>,
    ) -> LakehouseConfigResponse {
        let Some(spec) = spec else {
            return LakehouseConfigResponse {
                configured: false,
                config_json: String::new(),
                notes: self.lakehouse_notes(),
            };
        };
        LakehouseConfigResponse {
            configured: true,
            config_json: serde_json::to_string_pretty(&spec.redacted()).unwrap_or_default(),
            notes: self.lakehouse_notes(),
        }
    }

    /// Warnings that apply whatever the settings are.
    fn lakehouse_notes(&self) -> Vec<String> {
        let mut notes = Vec::new();
        if matches!(
            self.broker_service.storage_factory().current_mode(),
            StorageMode::Local
        ) {
            notes.push(
                "cluster storage is local-only: nothing is exported until shared-fs or \
                 object-store storage is configured"
                    .to_string(),
            );
        }
        if !cfg!(feature = "lakehouse") {
            notes.push(
                "this broker was built without the `lakehouse` feature: it stores the settings \
                 but does not export"
                    .to_string(),
            );
        }
        notes
    }

    pub(crate) async fn update_lakehouse(
        &self,
        req: &UpdateLakehouseConfigRequest,
    ) -> Result<Option<LakehouseSpec>, Status> {
        if req.reset {
            self.resources
                .cluster
                .delete(LAKEHOUSE_CONFIG_PATH)
                .await
                .map_err(|e| {
                    Status::internal(format!("failed to delete {}: {}", LAKEHOUSE_CONFIG_PATH, e))
                })?;
            return Ok(None);
        }
        let current = self.load_lakehouse_spec().await?.unwrap_or_default();
        for t in &req.enable_topics {
            self.ensure_exportable_topic_exists(&t.topic).await?;
        }
        let updated = current
            .apply_update(req)
            .map_err(Status::invalid_argument)?;
        self.store_lakehouse_spec(&updated).await?;
        Ok(Some(updated))
    }

    async fn ensure_exportable_topic_exists(&self, topic: &str) -> Result<(), Status> {
        let topic = normalize_topic(topic);
        if crate::lakehouse::expand_exported_topic(&self.resources, &topic)
            .await
            .is_empty()
        {
            return Err(Status::not_found(format!(
                "topic '{}' does not exist",
                topic
            )));
        }
        Ok(())
    }

    pub(crate) async fn lakehouse_status(
        &self,
        filter: &str,
    ) -> Result<LakehouseStatusResponse, Status> {
        let Some(spec) = self.load_lakehouse_spec().await? else {
            return Ok(LakehouseStatusResponse {
                topics: Vec::new(),
                notes: vec!["lakehouse export is not configured".to_string()],
            });
        };
        // A filter is an exported topic or one of its partitions.
        let filter = (!filter.trim().is_empty()).then(|| normalize_topic(filter));
        if let Some(f) = &filter {
            if spec.spec_for_topic(f).is_none() {
                return Err(Status::not_found(format!("topic '{}' is not exported", f)));
            }
        }

        let factory = self.broker_service.storage_factory();
        let storage = export_storage(&factory.current_mode());
        let offsets = OffsetReader::new(&spec, storage.as_ref());
        let mut topics = Vec::new();
        for (base, topic_spec) in &spec.topics {
            let mut members = crate::lakehouse::expand_exported_topic(&self.resources, base).await;
            if members.is_empty() {
                members.push(base.clone());
            }
            if let Some(f) = &filter {
                if f != base {
                    members.retain(|m| m == f);
                }
            }
            for topic in members {
                let service = self.broker_service.as_ref();
                let broker_id = match service.get_topic_broker_id(&topic).await {
                    Some(id) => id,
                    // Standalone and edge nodes own every local topic.
                    None if service.mode != crate::cli::up::BrokerMode::Cluster => {
                        service.broker_id.to_string()
                    }
                    None => String::new(),
                };
                let durable_offset = factory.max_durable_offset(&topic).await.ok().flatten();
                let (exported_offset, mut note) = offsets.get(&topic).await;
                if broker_id.is_empty() && note.is_empty() {
                    note = "unassigned: no broker exports it".to_string();
                }
                topics.push(LakehouseTopicStatus {
                    topic,
                    table: topic_spec.table.clone(),
                    broker_id,
                    exported_offset,
                    durable_offset,
                    note,
                });
            }
        }
        Ok(LakehouseStatusResponse {
            topics,
            notes: self.lakehouse_notes(),
        })
    }
}

/// Reads exported offsets for one status call: one storage client for all topics.
#[cfg(feature = "lakehouse")]
struct OffsetReader(Result<Option<danube_iceberg::ExportedOffsetReader>, String>);

#[cfg(feature = "lakehouse")]
impl OffsetReader {
    fn new(spec: &LakehouseSpec, storage: Option<&crate::lakehouse::ExportStorage>) -> Self {
        let Some(storage) = storage else {
            return Self(Ok(None));
        };
        let cfg = danube_iceberg::config::StorageConfig {
            backend: storage.backend.clone(),
            root: storage.root.clone(),
            output_prefix: spec.output_prefix().to_string(),
            options: storage.options.clone().into_iter().collect(),
        };
        Self(
            danube_iceberg::ExportedOffsetReader::new(&cfg)
                .map(Some)
                .map_err(|e| format!("cannot open export storage: {}", e)),
        )
    }

    async fn get(&self, topic: &str) -> (Option<u64>, String) {
        match &self.0 {
            Ok(None) => (None, String::new()),
            Err(e) => (None, e.clone()),
            Ok(Some(reader)) => match reader.exported_offset(topic).await {
                Ok(offset) => (offset, String::new()),
                Err(e) => (None, format!("cannot read checkpoint: {}", e)),
            },
        }
    }
}

#[cfg(not(feature = "lakehouse"))]
struct OffsetReader;

#[cfg(not(feature = "lakehouse"))]
impl OffsetReader {
    fn new(_spec: &LakehouseSpec, _storage: Option<&crate::lakehouse::ExportStorage>) -> Self {
        Self
    }

    async fn get(&self, _topic: &str) -> (Option<u64>, String) {
        (
            None,
            "exported offset unknown: broker built without lakehouse support".to_string(),
        )
    }
}

pub(super) async fn get_lakehouse_config(
    admin: &DanubeAdminImpl,
    request: Request<Empty>,
) -> Result<Response<LakehouseConfigResponse>, Status> {
    let security_context = get_security_context(&request)?;
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    let spec = admin.load_lakehouse_spec().await?;
    Ok(Response::new(
        admin.lakehouse_config_response(spec.as_ref()).await,
    ))
}

pub(super) async fn update_lakehouse_config(
    admin: &DanubeAdminImpl,
    request: Request<UpdateLakehouseConfigRequest>,
) -> Result<Response<LakehouseConfigResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    let spec = admin.update_lakehouse(&req).await?;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "update_lakehouse_config",
        "cluster",
        serde_json::json!({
            "reset": req.reset,
            "catalog_type": req.catalog.as_ref().map(|c| c.r#type.clone()),
            "enable_topics": req.enable_topics.iter().map(|t| t.topic.clone()).collect::<Vec<_>>(),
            "disable_topics": req.disable_topics,
        }),
    )
    .await;
    info!(reset = req.reset, "lakehouse configuration updated");

    Ok(Response::new(
        admin.lakehouse_config_response(spec.as_ref()).await,
    ))
}

pub(super) async fn get_lakehouse_status(
    admin: &DanubeAdminImpl,
    request: Request<LakehouseStatusRequest>,
) -> Result<Response<LakehouseStatusResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    enforce_authorization(
        &security_context,
        &Resource::Cluster,
        Permission::ManageCluster,
        &admin.resources.security,
    )
    .await?;
    Ok(Response::new(admin.lakehouse_status(&req.topic).await?))
}
