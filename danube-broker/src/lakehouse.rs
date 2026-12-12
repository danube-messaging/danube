//! Cluster-managed lakehouse export (ADR 0013).
//!
//! Export settings live in Raft at [`LAKEHOUSE_CONFIG_PATH`] and change through
//! `danube cluster lakehouse ...`, `danube topic lakehouse ...` or `danube apply`.
//! Each broker exports only the topics (and partitions) it owns: a supervisor
//! compares the stored settings with the local topic registry every few seconds
//! and starts or stops export workers. Moving a topic moves its export.
//!
//! Segments are read through the broker's own storage, so export works with
//! shared filesystem or object store cluster storage, and does nothing with
//! local-only storage. Exported offsets never go to Raft (ADR 0001): they live
//! in the Iceberg snapshots and the checkpoint files.
//!
//! `DANUBE_LAKEHOUSE_CONFIG` (a YAML file) still works and takes precedence: when
//! it is set, this node runs the YAML pipelines and ignores the Raft settings.

// Without the `lakehouse` feature only the settings and status helpers are used.
#![cfg_attr(not(feature = "lakehouse"), allow(dead_code))]

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Raft path of the cluster lakehouse settings.
pub(crate) const LAKEHOUSE_CONFIG_PATH: &str = "/cluster/config/lakehouse";

/// Catalog property keys whose values are secrets (redacted on read-back).
const SECRET_PROPERTY_HINTS: &[&str] = &["secret", "token", "credential", "password", "key"];

const REDACTED_VALUE: &str = "<redacted>";

/// Iceberg catalog settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LakehouseCatalogSpec {
    /// `rest`, `glue`, `s3tables` or `none` (Parquet files only).
    #[serde(rename = "type", default = "default_catalog_type")]
    pub(crate) type_: String,
    #[serde(default = "default_catalog_name")]
    pub(crate) name: String,
    /// Passed to the catalog builder: `uri`, `warehouse`, `credential`, ...
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, String>,
}

impl Default for LakehouseCatalogSpec {
    fn default() -> Self {
        Self {
            type_: default_catalog_type(),
            name: default_catalog_name(),
            properties: BTreeMap::new(),
        }
    }
}

/// Export settings for one topic (partitioned topics export every partition).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LakehouseTopicSpec {
    /// Iceberg table, in the Iceberg namespace named after the Danube namespace.
    /// Empty: derived from the topic name (`orders-v2` → `orders_v2`).
    #[serde(default)]
    pub(crate) table: String,
    /// Partitioning of a new table: `day`, `hour` or `none` (default: cluster setting).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) partition: Option<String>,
}

/// The document stored at [`LAKEHOUSE_CONFIG_PATH`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct LakehouseSpec {
    #[serde(default)]
    pub(crate) catalog: LakehouseCatalogSpec,
    /// Prefix under the cluster storage root for checkpoints (and Parquet files
    /// without a catalog). Default `iceberg`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) output_prefix: Option<String>,
    /// Buffered payload size that triggers a flush, in MB (default 64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_file_mb: Option<u64>,
    /// Longest time between flushes, in seconds (default 300).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) flush_interval_seconds: Option<u64>,
    /// How often workers look for new sealed segments, in seconds (default 30).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) poll_interval_seconds: Option<u64>,
    /// Default partitioning of new tables: `day` (default), `hour` or `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) partition: Option<String>,
    /// Exported topics, keyed by topic path (`/default/orders`).
    #[serde(default)]
    pub(crate) topics: BTreeMap<String, LakehouseTopicSpec>,
}

fn default_catalog_type() -> String {
    "none".to_string()
}

fn default_catalog_name() -> String {
    "danube_catalog".to_string()
}

pub(crate) const DEFAULT_OUTPUT_PREFIX: &str = "iceberg";

impl LakehouseSpec {
    /// Parses the stored JSON document.
    pub(crate) fn from_value(value: &serde_json::Value) -> Result<Self, String> {
        serde_json::from_value(value.clone())
            .map_err(|e| format!("invalid {}: {}", LAKEHOUSE_CONFIG_PATH, e))
    }

    pub(crate) fn output_prefix(&self) -> &str {
        self.output_prefix
            .as_deref()
            .unwrap_or(DEFAULT_OUTPUT_PREFIX)
    }

    /// Normalizes topic keys to `/ns/topic` and fills empty table names.
    pub(crate) fn normalized(mut self) -> Self {
        self.topics = std::mem::take(&mut self.topics)
            .into_iter()
            .map(|(topic, mut spec)| {
                let topic = normalize_topic(&topic);
                if spec.table.trim().is_empty() {
                    spec.table = default_table_name(&topic);
                }
                (topic, spec)
            })
            .collect();
        self
    }

    /// Applies an `UpdateLakehouseConfig` request to this spec.
    pub(crate) fn apply_update(
        mut self,
        req: &danube_core::admin_proto::UpdateLakehouseConfigRequest,
    ) -> Result<Self, String> {
        if let Some(c) = &req.catalog {
            self.catalog = LakehouseCatalogSpec {
                type_: if c.r#type.is_empty() {
                    default_catalog_type()
                } else {
                    c.r#type.clone()
                },
                name: if c.name.is_empty() {
                    default_catalog_name()
                } else {
                    c.name.clone()
                },
                properties: c.properties.clone().into_iter().collect(),
            };
        }
        if let Some(p) = &req.partition {
            self.partition = Some(p.clone());
        }
        if let Some(v) = req.target_file_mb {
            self.target_file_mb = Some(v);
        }
        if let Some(v) = req.flush_interval_seconds {
            self.flush_interval_seconds = Some(v);
        }
        if let Some(v) = req.poll_interval_seconds {
            self.poll_interval_seconds = Some(v);
        }
        if let Some(v) = &req.output_prefix {
            self.output_prefix = Some(v.trim_matches('/').to_string());
        }
        for t in &req.enable_topics {
            self.topics.insert(
                normalize_topic(&t.topic),
                LakehouseTopicSpec {
                    table: t.table.clone(),
                    partition: t.partition.clone(),
                },
            );
        }
        for t in &req.disable_topics {
            let key = normalize_topic(t);
            if self.topics.remove(&key).is_none() {
                return Err(format!("topic '{}' is not exported", key));
            }
        }
        let spec = self.normalized();
        spec.validate()?;
        Ok(spec)
    }

    /// Checks values the CLI and `danube apply` can get wrong.
    pub(crate) fn validate(&self) -> Result<(), String> {
        validate_catalog_type(&self.catalog.type_)?;
        validate_catalog_properties(&self.catalog)?;
        if let Some(p) = &self.partition {
            validate_partition(p)?;
        }
        for (topic, spec) in &self.topics {
            validate_topic_path(topic)?;
            validate_table_name(&spec.table)?;
            if let Some(p) = &spec.partition {
                validate_partition(p)?;
            }
        }
        if self
            .catalog
            .properties
            .values()
            .any(|v| v == REDACTED_VALUE)
        {
            return Err(format!(
                "catalog properties contain '{}': give the real values",
                REDACTED_VALUE
            ));
        }
        if self.target_file_mb == Some(0) {
            return Err("target_file_mb must be greater than 0".to_string());
        }
        if self.poll_interval_seconds == Some(0) || self.flush_interval_seconds == Some(0) {
            return Err("intervals must be greater than 0".to_string());
        }
        Ok(())
    }

    /// A copy with secret-looking catalog properties replaced by `<redacted>`.
    pub(crate) fn redacted(&self) -> Self {
        let mut copy = self.clone();
        for (k, v) in copy.catalog.properties.iter_mut() {
            let lower = k.to_ascii_lowercase();
            if SECRET_PROPERTY_HINTS.iter().any(|h| lower.contains(h)) {
                *v = REDACTED_VALUE.to_string();
            }
        }
        copy
    }

    /// The export spec that covers `topic`: its own entry, or the entry of the
    /// partitioned topic it belongs to (`/ns/orders-part-3` → `/ns/orders`).
    pub(crate) fn spec_for_topic(&self, topic: &str) -> Option<&LakehouseTopicSpec> {
        let topic = normalize_topic(topic);
        if let Some(spec) = self.topics.get(&topic) {
            return Some(spec);
        }
        let (base, suffix) = topic.rsplit_once("-part-")?;
        suffix.parse::<u32>().ok()?;
        self.topics.get(base)
    }
}

/// `/ns/topic` with exactly one leading slash.
pub(crate) fn normalize_topic(topic: &str) -> String {
    format!("/{}", topic.trim().trim_start_matches('/'))
}

pub(crate) fn validate_catalog_type(t: &str) -> Result<(), String> {
    match t {
        "rest" | "glue" | "s3tables" | "none" => Ok(()),
        other => Err(format!(
            "invalid catalog type '{}': expected rest, glue, s3tables or none",
            other
        )),
    }
}

/// Properties each catalog builder refuses to start without, checked here so a
/// bad setting is rejected by the CLI instead of failing on every broker.
fn validate_catalog_properties(catalog: &LakehouseCatalogSpec) -> Result<(), String> {
    let required: &[&str] = match catalog.type_.as_str() {
        "rest" => &["uri"],
        "glue" => &["warehouse"],
        "s3tables" => &["table_bucket_arn"],
        _ => &[],
    };
    for key in required {
        let present = catalog
            .properties
            .get(*key)
            .is_some_and(|v| !v.trim().is_empty());
        if !present {
            return Err(format!(
                "catalog type '{}' needs the '{}' property (--property {}=...)",
                catalog.type_, key, key
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_partition(p: &str) -> Result<(), String> {
    match p {
        "day" | "hour" | "none" => Ok(()),
        other => Err(format!(
            "invalid partition '{}': expected day, hour or none",
            other
        )),
    }
}

fn validate_topic_path(topic: &str) -> Result<(), String> {
    let trimmed = topic.trim_start_matches('/');
    match trimmed.split_once('/') {
        Some((ns, name)) if !ns.is_empty() && !name.is_empty() && !name.contains('/') => Ok(()),
        _ => Err(format!(
            "invalid topic '{}': expected /namespace/topic",
            topic
        )),
    }
}

/// Default table name for a topic: `orders-v2` → `orders_v2`.
pub(crate) fn default_table_name(topic: &str) -> String {
    normalize_topic(topic)
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn validate_table_name(table: &str) -> Result<(), String> {
    if table.is_empty()
        || !table
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!(
            "invalid table name '{}': use letters, digits, '_' or '-'",
            table
        ));
    }
    Ok(())
}

/// Where the export writes checkpoints, derived from the cluster storage mode.
/// `None` for local-only storage: there are no sealed segments to export.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ExportStorage {
    /// `fs`, `s3`, `gcs` or `azure`.
    pub(crate) backend: String,
    pub(crate) root: String,
    pub(crate) options: BTreeMap<String, String>,
}

pub(crate) fn export_storage(
    mode: &danube_persistent_storage::StorageMode,
) -> Option<ExportStorage> {
    use danube_persistent_storage::{ObjectStoreBackend, ObjectStoreConfig, StorageMode};
    match mode {
        StorageMode::Local => None,
        StorageMode::SharedFs(cfg) => Some(ExportStorage {
            backend: "fs".to_string(),
            root: cfg.root.clone(),
            options: BTreeMap::new(),
        }),
        StorageMode::ObjectStore(ObjectStoreConfig::TestFilesystem { root }) => {
            Some(ExportStorage {
                backend: "fs".to_string(),
                root: root.clone(),
                options: BTreeMap::new(),
            })
        }
        StorageMode::ObjectStore(ObjectStoreConfig::ObjectStore {
            backend,
            root,
            options,
        }) => {
            let backend = match backend {
                ObjectStoreBackend::S3 => "s3",
                ObjectStoreBackend::Gcs => "gcs",
                ObjectStoreBackend::Azblob => "azure",
            };
            let mut options: BTreeMap<String, String> = options
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            // The export storage builder names the GCS key file `credential_file`.
            if let Some(path) = options
                .get("credentials_path")
                .or_else(|| options.get("credential_path"))
                .cloned()
            {
                options.entry("credential_file".to_string()).or_insert(path);
            }
            Some(ExportStorage {
                backend: backend.to_string(),
                root: root.clone(),
                options,
            })
        }
    }
}

/// The existing topics behind an exported topic: its partitions, or the topic
/// itself when it is not partitioned. Empty when it does not exist (yet).
pub(crate) async fn expand_exported_topic(
    resources: &crate::resources::Resources,
    topic: &str,
) -> Vec<String> {
    let topic = normalize_topic(topic);
    let Some((ns, _)) = topic.trim_start_matches('/').split_once('/') else {
        return Vec::new();
    };
    let mut members = resources.namespace.get_topic_partitions(ns, &topic).await;
    // Takes the full `/ns/topic` path.
    if members.is_empty() && resources.namespace.check_if_topic_exist(ns, &topic).await {
        members.push(topic.clone());
    }
    members.sort();
    members
}

/// One locally owned topic (or partition) to export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LocalTarget {
    pub(crate) topic: String,
    pub(crate) table: String,
    pub(crate) partition: Option<String>,
}

/// The locally owned topics covered by `spec`, sorted by topic.
pub(crate) fn local_targets(spec: &LakehouseSpec, local_topics: &[String]) -> Vec<LocalTarget> {
    let mut out: Vec<LocalTarget> = local_topics
        .iter()
        .filter_map(|t| {
            let topic = normalize_topic(t);
            spec.spec_for_topic(&topic).map(|s| LocalTarget {
                topic,
                table: s.table.clone(),
                partition: s.partition.clone(),
            })
        })
        .collect();
    out.sort_by(|a, b| a.topic.cmp(&b.topic));
    out.dedup();
    out
}

#[cfg(feature = "lakehouse")]
pub(crate) mod supervisor {
    //! Runs on every broker with `--role all`: keeps one export worker per
    //! locally owned, export-enabled topic.

    use super::*;
    use crate::broker_service::BrokerService;
    use crate::metadata_storage::MetadataStorage;
    use danube_core::metadata::{MetaOptions, MetadataStore};
    use danube_iceberg::config::{CatalogConfig, CompactionConfig, Partitioning, StorageConfig};
    use danube_iceberg::{ExportSettings, ExportTarget, LakehouseRuntime};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{watch, Mutex};
    use tracing::{info, warn};

    /// How often the supervisor compares settings and topic ownership.
    const RECONCILE_INTERVAL: Duration = Duration::from_secs(5);

    /// Handle to stop the supervisor and its runtime at broker shutdown.
    pub(crate) struct LakehouseSupervisor {
        stop: watch::Sender<bool>,
        task: tokio::task::JoinHandle<()>,
        runtime: Arc<Mutex<Option<LakehouseRuntime>>>,
    }

    impl LakehouseSupervisor {
        pub(crate) fn spawn(broker: Arc<BrokerService>, meta: MetadataStorage) -> Self {
            let (stop, mut stop_rx) = watch::channel(false);
            let runtime: Arc<Mutex<Option<LakehouseRuntime>>> = Arc::new(Mutex::new(None));
            let rt = runtime.clone();
            let task = tokio::spawn(async move {
                let mut last_note: Option<String> = None;
                loop {
                    // Wait first: at boot, cluster storage settings are applied from Raft
                    // after the supervisor starts.
                    tokio::select! {
                        _ = tokio::time::sleep(RECONCILE_INTERVAL) => {}
                        _ = stop_rx.changed() => break,
                    }
                    let note = reconcile_once(&broker, &meta, &rt).await;
                    if note != last_note {
                        if let Some(n) = &note {
                            warn!("lakehouse export: {}", n);
                        }
                        last_note = note;
                    }
                }
            });
            Self {
                stop,
                task,
                runtime,
            }
        }

        /// Stops reconciling, flushes and stops all workers, tears down the runtime.
        pub(crate) async fn shutdown(self) {
            let _ = self.stop.send(true);
            let _ = self.task.await;
            if let Some(rt) = self.runtime.lock().await.take() {
                rt.shutdown().await;
            }
        }
    }

    /// One reconcile pass. Returns a note to log when export cannot run.
    async fn reconcile_once(
        broker: &Arc<BrokerService>,
        meta: &MetadataStorage,
        runtime: &Arc<Mutex<Option<LakehouseRuntime>>>,
    ) -> Option<String> {
        let spec = match meta.get(LAKEHOUSE_CONFIG_PATH, MetaOptions::None).await {
            Ok(Some(v)) => match LakehouseSpec::from_value(&v) {
                Ok(s) => Some(s),
                Err(e) => return Some(e),
            },
            Ok(None) => None,
            Err(e) => return Some(format!("failed to read settings: {}", e)),
        };

        let factory = broker.storage_factory().clone();
        let (settings, targets, note) = match spec {
            None => (None, Vec::new(), None),
            Some(spec) if spec.topics.is_empty() => (None, Vec::new(), None),
            Some(spec) => match export_storage(&factory.current_mode()) {
                None => (
                    None,
                    Vec::new(),
                    Some(
                        "cluster storage is local-only, nothing to export \
                         (use `danube cluster storage shared-fs` or `object-store`)"
                            .to_string(),
                    ),
                ),
                Some(storage) => {
                    let local = owned_topics(broker, &spec).await;
                    let targets = local_targets(&spec, &local)
                        .into_iter()
                        .map(|t| ExportTarget {
                            topic: t.topic,
                            table: t.table,
                            partition: t.partition.and_then(|p| p.parse().ok()),
                            compaction: None,
                        })
                        .collect();
                    (Some(to_settings(&spec, storage)), targets, None)
                }
            },
        };

        let mut guard = runtime.lock().await;
        if settings.is_none() {
            // Nothing to export: stop the workers and free the runtime's threads.
            if let Some(rt) = guard.take() {
                rt.shutdown().await;
                info!("embedded lakehouse runtime stopped (nothing to export)");
            }
            return note;
        }
        if guard.is_none() {
            let Some(client) = broker.replicator.client().await else {
                return Some("internal broker client not ready yet".to_string());
            };
            match LakehouseRuntime::new_embedded(
                danube_iceberg::DEFAULT_LAKEHOUSE_WORKER_THREADS,
                danube_iceberg::DEFAULT_LAKEHOUSE_MEMORY_CAP_BYTES,
                factory,
                client,
            ) {
                Ok(rt) => {
                    info!("embedded lakehouse runtime started (cluster-managed export)");
                    *guard = Some(rt);
                }
                Err(e) => return Some(format!("failed to start runtime: {}", e)),
            }
        }
        let rt = guard.as_mut().expect("runtime");
        if let Err(e) = rt.reconcile(settings, targets).await {
            return Some(format!("failed to apply settings: {}", e));
        }
        note
    }

    /// Topics this broker owns, from metadata rather than the topic registry: a
    /// restarted node loads topics lazily, but must resume their export at once.
    /// Cluster mode: the Raft assignments of this broker (plus loaded topics).
    /// Standalone and edge: every existing exported topic (one node owns all).
    async fn owned_topics(broker: &Arc<BrokerService>, spec: &LakehouseSpec) -> Vec<String> {
        let mut topics = broker.topic_registry.get_all_topics();
        if broker.mode == crate::cli::up::BrokerMode::Cluster {
            topics.extend(
                broker
                    .resources
                    .cluster
                    .get_topics_for_broker(&broker.broker_id.to_string())
                    .await,
            );
        } else {
            for base in spec.topics.keys() {
                topics.extend(expand_exported_topic(&broker.resources, base).await);
            }
        }
        topics
    }

    fn to_settings(spec: &LakehouseSpec, storage: ExportStorage) -> ExportSettings {
        let defaults = CompactionConfig::default();
        ExportSettings {
            catalog: CatalogConfig {
                type_: spec.catalog.type_.clone(),
                name: spec.catalog.name.clone(),
                properties: spec.catalog.properties.clone().into_iter().collect(),
            },
            storage: StorageConfig {
                backend: storage.backend,
                root: storage.root,
                output_prefix: spec.output_prefix().to_string(),
                options: storage.options.into_iter().collect(),
            },
            compaction: CompactionConfig {
                target_parquet_size_mb: spec
                    .target_file_mb
                    .map(|v| v as usize)
                    .unwrap_or(defaults.target_parquet_size_mb),
                max_flush_interval_seconds: spec
                    .flush_interval_seconds
                    .unwrap_or(defaults.max_flush_interval_seconds),
            },
            poll_interval_seconds: spec.poll_interval_seconds.unwrap_or(30),
            partition: spec
                .partition
                .as_deref()
                .and_then(|p| p.parse::<Partitioning>().ok())
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec_with(topics: &[(&str, &str)]) -> LakehouseSpec {
        LakehouseSpec {
            topics: topics
                .iter()
                .map(|(t, table)| {
                    (
                        t.to_string(),
                        LakehouseTopicSpec {
                            table: table.to_string(),
                            partition: None,
                        },
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn local_targets_cover_owned_topics_and_partitions_only() {
        let spec = spec_with(&[("/default/orders", "orders"), ("/default/clicks", "clicks")]);
        let local = vec![
            "/default/orders-part-0".to_string(),
            "/default/orders-part-2".to_string(),
            "/default/clicks".to_string(),
            "/default/other".to_string(),
            "/default/orders-part-x".to_string(),
        ];
        let targets = local_targets(&spec, &local);
        let topics: Vec<&str> = targets.iter().map(|t| t.topic.as_str()).collect();
        assert_eq!(
            topics,
            vec![
                "/default/clicks",
                "/default/orders-part-0",
                "/default/orders-part-2"
            ]
        );
        assert!(targets
            .iter()
            .filter(|t| t.topic.starts_with("/default/orders"))
            .all(|t| t.table == "orders"));
    }

    #[test]
    fn spec_round_trips_and_validates() {
        let json = serde_json::json!({
            "catalog": {"type": "rest", "properties": {"uri": "http://polaris:8181", "credential": "id:secret"}},
            "partition": "hour",
            "topics": {"/default/orders": {"table": "orders"}}
        });
        let spec = LakehouseSpec::from_value(&json).unwrap();
        assert!(spec.validate().is_ok());
        assert_eq!(spec.output_prefix(), "iceberg");
        let redacted = spec.redacted();
        assert_eq!(redacted.catalog.properties["credential"], "<redacted>");
        assert_eq!(redacted.catalog.properties["uri"], "http://polaris:8181");

        let mut bad = spec.clone();
        bad.catalog.type_ = "sql".to_string();
        assert!(bad.validate().is_err());
        let mut bad = spec.clone();
        bad.partition = Some("week".to_string());
        assert!(bad.validate().is_err());
        let mut bad = spec;
        bad.topics.insert(
            "orders".to_string(),
            LakehouseTopicSpec {
                table: "o".into(),
                partition: None,
            },
        );
        assert!(bad.validate().is_err());
    }

    #[test]
    fn apply_update_enables_disables_and_validates() {
        use danube_core::admin_proto::{
            LakehouseCatalog, LakehouseTopicExport, UpdateLakehouseConfigRequest,
        };
        let req = UpdateLakehouseConfigRequest {
            catalog: Some(LakehouseCatalog {
                r#type: "rest".into(),
                name: String::new(),
                properties: [("uri".to_string(), "http://polaris:8181".to_string())].into(),
            }),
            enable_topics: vec![LakehouseTopicExport {
                topic: "default/Orders-v2".into(),
                table: String::new(),
                partition: Some("hour".into()),
            }],
            ..Default::default()
        };
        let spec = LakehouseSpec::default().apply_update(&req).unwrap();
        assert_eq!(spec.catalog.name, "danube_catalog");
        let t = &spec.topics["/default/Orders-v2"];
        assert_eq!(t.table, "orders_v2");
        assert_eq!(t.partition.as_deref(), Some("hour"));

        let disable = UpdateLakehouseConfigRequest {
            disable_topics: vec!["/default/Orders-v2".into()],
            ..Default::default()
        };
        let spec = spec.apply_update(&disable).unwrap();
        assert!(spec.topics.is_empty());
        assert!(spec.clone().apply_update(&disable).is_err(), "not exported");

        let bad = UpdateLakehouseConfigRequest {
            partition: Some("month".into()),
            ..Default::default()
        };
        assert!(spec.clone().apply_update(&bad).is_err());

        let redacted = UpdateLakehouseConfigRequest {
            catalog: Some(LakehouseCatalog {
                r#type: "rest".into(),
                name: String::new(),
                properties: [
                    ("uri".to_string(), "http://polaris:8181".to_string()),
                    ("credential".to_string(), "<redacted>".to_string()),
                ]
                .into(),
            }),
            ..Default::default()
        };
        assert!(spec
            .apply_update(&redacted)
            .unwrap_err()
            .contains("<redacted>"));
    }

    #[tokio::test]
    async fn expand_exported_topic_finds_partitions_and_plain_topics() {
        use crate::metadata_storage::MetadataStorage;
        use crate::resources::Resources;
        use danube_core::metadata::MemoryStore;

        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let resources = Resources::new(store, None, Vec::new());
        resources
            .namespace
            .create_new_topic("/default/plain")
            .await
            .unwrap();
        for p in 0..2 {
            resources
                .namespace
                .create_new_topic(&format!("/default/orders-part-{p}"))
                .await
                .unwrap();
        }
        resources
            .namespace
            .create_new_topic("/default/orders-v2-part-0")
            .await
            .unwrap();

        assert_eq!(
            expand_exported_topic(&resources, "/default/plain").await,
            vec!["/default/plain"]
        );
        assert_eq!(
            expand_exported_topic(&resources, "default/orders").await,
            vec!["/default/orders-part-0", "/default/orders-part-1"]
        );
        assert!(expand_exported_topic(&resources, "/default/missing")
            .await
            .is_empty());
    }

    #[test]
    fn catalog_types_need_their_required_properties() {
        let with = |t: &str, props: &[(&str, &str)]| LakehouseSpec {
            catalog: LakehouseCatalogSpec {
                type_: t.to_string(),
                name: "c".to_string(),
                properties: props
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            },
            ..Default::default()
        };
        assert!(with("rest", &[]).validate().unwrap_err().contains("'uri'"));
        assert!(with("rest", &[("uri", " ")]).validate().is_err());
        assert!(with("rest", &[("uri", "http://polaris:8181")])
            .validate()
            .is_ok());
        assert!(with("glue", &[])
            .validate()
            .unwrap_err()
            .contains("'warehouse'"));
        assert!(with("s3tables", &[])
            .validate()
            .unwrap_err()
            .contains("table_bucket_arn"));
        assert!(with("none", &[]).validate().is_ok());
    }

    #[test]
    fn default_table_name_is_sql_friendly() {
        assert_eq!(default_table_name("/default/Orders-v2"), "orders_v2");
        assert_eq!(default_table_name("default/clicks"), "clicks");
    }

    #[test]
    fn export_storage_follows_cluster_storage_mode() {
        use danube_persistent_storage::{
            ObjectStoreBackend, ObjectStoreConfig, SharedFsConfig, StorageMode,
        };
        assert_eq!(export_storage(&StorageMode::Local), None);
        let fs =
            export_storage(&StorageMode::SharedFs(SharedFsConfig::new("/mnt/shared"))).unwrap();
        assert_eq!(
            (fs.backend.as_str(), fs.root.as_str()),
            ("fs", "/mnt/shared")
        );

        let s3 = ObjectStoreConfig::new(ObjectStoreBackend::S3, "s3://bucket/danube")
            .with_options([("endpoint".to_string(), "http://minio:9000".to_string())].into());
        let s3 = export_storage(&StorageMode::ObjectStore(s3)).unwrap();
        assert_eq!(s3.backend, "s3");
        assert_eq!(s3.root, "s3://bucket/danube");
        assert_eq!(s3.options["endpoint"], "http://minio:9000");

        let gcs = ObjectStoreConfig::new(ObjectStoreBackend::Gcs, "gs://b")
            .with_options([("credentials_path".to_string(), "/k.json".to_string())].into());
        let gcs = export_storage(&StorageMode::ObjectStore(gcs)).unwrap();
        assert_eq!(gcs.options["credential_file"], "/k.json");
    }
}
