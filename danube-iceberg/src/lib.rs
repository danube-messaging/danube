//! Feature-gated lakehouse sink library (`danube-iceberg`) for embedding
//! Iceberg/Parquet segment conversion inside `danube` without starving the
//! broker's hot-path async runtime.
//!
//! Two ways to run it:
//!
//! - **Embedded (cluster-managed):** the broker creates a runtime with
//!   [`LakehouseRuntime::new_embedded`] and calls [`LakehouseRuntime::reconcile`]
//!   with the export settings stored in Raft and the topics it owns. Segments
//!   are read through the broker's own storage.
//! - **Standalone YAML:** [`LakehouseRuntime::start`] with a [`Config`] loaded
//!   from `DANUBE_LAKEHOUSE_CONFIG`. Exports the listed topics as given.

pub mod catalog;
pub mod checkpoint;
pub mod config;
pub mod iceberg_schema;
pub mod metrics;
pub mod schema;
pub mod schema_resolver;
pub mod segment_reader;
pub mod source;
pub mod storage;
pub mod table_manager;
pub mod worker;
pub mod writer;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::config::{
    BrokerConfig, CatalogConfig, CompactionConfig, Config, Partitioning, StorageConfig, TopicConfig,
};
use crate::source::{LocalSegmentSource, SegmentSource};
use crate::storage::StorageHandle;
use crate::worker::MemoryBudget;

/// Default bounded worker thread pool size for Arrow/Parquet conversion.
pub const DEFAULT_LAKEHOUSE_WORKER_THREADS: usize = 2;

/// Default soft cap for payload bytes buffered across all topic workers (128 MiB).
/// When reached, workers flush early.
pub const DEFAULT_LAKEHOUSE_MEMORY_CAP_BYTES: usize = 128 * 1024 * 1024;

/// How long stopping waits for workers to flush their buffers.
const SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(30);

/// Cluster-wide export settings (embedded mode).
#[derive(Debug, Clone, PartialEq)]
pub struct ExportSettings {
    pub catalog: CatalogConfig,
    /// Where checkpoint files (and Parquet files with `catalog.type: none`) go.
    /// Built from the cluster storage configuration.
    pub storage: StorageConfig,
    pub compaction: CompactionConfig,
    pub poll_interval_seconds: u64,
    pub partition: Partitioning,
}

/// One topic (or partition) this node should export (embedded mode).
#[derive(Debug, Clone, PartialEq)]
pub struct ExportTarget {
    /// Fully qualified topic or partition path: `/default/orders-part-0`.
    pub topic: String,
    /// Iceberg table name, in the Iceberg namespace named after the Danube namespace.
    pub table: String,
    pub partition: Option<Partitioning>,
    pub compaction: Option<CompactionConfig>,
}

impl ExportTarget {
    fn topic_config(&self) -> anyhow::Result<TopicConfig> {
        let trimmed = self.topic.trim_start_matches('/');
        let (namespace, topic) = trimmed
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("invalid topic path '{}'", self.topic))?;
        Ok(TopicConfig {
            namespace: namespace.to_string(),
            topic: topic.to_string(),
            table_name: self.table.clone(),
            compaction: self.compaction.clone(),
            partition: self.partition,
        })
    }
}

/// What a [`LakehouseRuntime::reconcile`] call changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconcileSummary {
    pub started: Vec<String>,
    pub stopped: Vec<String>,
}

struct RunningWorker {
    stop: watch::Sender<bool>,
    handle: JoinHandle<()>,
    target: Option<ExportTarget>,
}

/// Shared state for workers started by `reconcile` (embedded mode).
struct EmbeddedContext {
    source: Arc<dyn SegmentSource>,
    client: danube_client::DanubeClient,
    active: Option<ActiveSettings>,
}

struct ActiveSettings {
    settings: ExportSettings,
    storage: Arc<StorageHandle>,
    catalog: Option<Arc<dyn iceberg::Catalog>>,
}

/// Isolated Tokio runtime driving lakehouse export workers.
///
/// Start, reconcile and stop it from async code: none of these block the
/// caller's runtime.
pub struct LakehouseRuntime {
    runtime: Runtime,
    workers: BTreeMap<String, RunningWorker>,
    budget: MemoryBudget,
    worker_threads: usize,
    embedded: Option<EmbeddedContext>,
}

impl LakehouseRuntime {
    /// Builds an isolated `danube-lakehouse` runtime and spawns workers for `config`.
    pub async fn start(config: Config) -> anyhow::Result<Self> {
        Self::start_with_limits(
            config,
            DEFAULT_LAKEHOUSE_WORKER_THREADS,
            DEFAULT_LAKEHOUSE_MEMORY_CAP_BYTES,
        )
        .await
    }

    /// Builds an isolated `danube-lakehouse` runtime with explicit worker thread
    /// and buffer cap limits, spawning topic workers for `config`.
    ///
    /// Setup runs as a task on the new runtime and is awaited here, so this is
    /// safe to call from inside another Tokio runtime.
    pub async fn start_with_limits(
        config: Config,
        worker_threads: usize,
        memory_cap_bytes: usize,
    ) -> anyhow::Result<Self> {
        let threads = worker_threads.max(1);
        let runtime = build_runtime(threads)?;
        crate::metrics::describe();

        let budget = MemoryBudget::new(memory_cap_bytes);
        let task_budget = budget.clone();

        let setup = runtime.spawn(async move {
            let storage = Arc::new(storage::build_storage(&config.storage)?);
            let iceberg_catalog: Option<Arc<dyn iceberg::Catalog>> = if config.catalog.is_disabled()
            {
                None
            } else {
                Some(catalog::build_catalog(&config.catalog, &config.storage).await?)
            };

            let danube_client = build_danube_client(&config.broker).await?;

            let mut workers = BTreeMap::new();
            for topic_cfg in config.topics {
                let key = topic_cfg.fully_qualified_topic();
                let compaction = topic_cfg.effective_compaction(&config.compaction);
                let partitioning = topic_cfg.partition.unwrap_or(config.partition);
                let worker = worker::TopicWorker::new(
                    topic_cfg,
                    compaction,
                    storage.clone(),
                    config.storage.output_prefix.clone(),
                    danube_client.clone(),
                    config.polling.interval_seconds,
                    iceberg_catalog.clone(),
                )
                .with_partitioning(partitioning)
                .with_memory_budget(task_budget.clone());
                workers.insert(key, spawn_worker(worker, None));
            }
            Ok::<_, anyhow::Error>(workers)
        });

        let workers = match setup.await {
            Ok(Ok(workers)) => workers,
            Ok(Err(e)) => {
                runtime.shutdown_background();
                return Err(e);
            }
            Err(join_err) => {
                runtime.shutdown_background();
                anyhow::bail!("lakehouse setup task failed: {}", join_err);
            }
        };

        info!(
            worker_threads = threads,
            memory_cap_bytes, "danube-lakehouse runtime started"
        );

        Ok(Self {
            runtime,
            workers,
            budget,
            worker_threads: threads,
            embedded: None,
        })
    }

    /// Creates a runtime for cluster-managed export inside a broker. No worker runs
    /// until [`reconcile`](Self::reconcile) is called.
    ///
    /// `factory` is the broker's storage (segments are listed and read through it);
    /// `client` is the broker's internal client, used for schema registry lookups.
    pub fn new_embedded(
        worker_threads: usize,
        memory_cap_bytes: usize,
        factory: danube_persistent_storage::StorageFactory,
        client: danube_client::DanubeClient,
    ) -> anyhow::Result<Self> {
        let threads = worker_threads.max(1);
        let runtime = build_runtime(threads)?;
        crate::metrics::describe();
        Ok(Self {
            runtime,
            workers: BTreeMap::new(),
            budget: MemoryBudget::new(memory_cap_bytes),
            worker_threads: threads,
            embedded: Some(EmbeddedContext {
                source: Arc::new(LocalSegmentSource::new(factory)),
                client,
                active: None,
            }),
        })
    }

    /// Creates an empty isolated `danube-lakehouse` runtime (useful for tests).
    pub fn new_idle(worker_threads: usize, memory_cap_bytes: usize) -> anyhow::Result<Self> {
        let threads = worker_threads.max(1);
        let runtime = build_runtime(threads)?;
        Ok(Self {
            runtime,
            workers: BTreeMap::new(),
            budget: MemoryBudget::new(memory_cap_bytes),
            worker_threads: threads,
            embedded: None,
        })
    }

    /// Brings running workers in line with `settings` and `targets` (embedded mode).
    ///
    /// - `settings == None` stops every worker (export disabled or not possible).
    /// - Changed settings restart every worker with a rebuilt catalog and storage.
    /// - Workers for topics no longer in `targets` (moved away, disabled) are
    ///   stopped after flushing; new targets get a worker.
    pub async fn reconcile(
        &mut self,
        settings: Option<ExportSettings>,
        targets: Vec<ExportTarget>,
    ) -> anyhow::Result<ReconcileSummary> {
        let mut summary = ReconcileSummary::default();
        let Some(ctx) = self.embedded.as_ref() else {
            anyhow::bail!("reconcile is only available on an embedded lakehouse runtime");
        };

        let settings_changed = ctx.active.as_ref().map(|a| &a.settings) != settings.as_ref();
        if settings_changed {
            summary.stopped.extend(self.stop_workers(|_| true).await);
            let active = match settings {
                None => None,
                Some(settings) => Some(self.activate(settings).await?),
            };
            if let Some(ctx) = self.embedded.as_mut() {
                ctx.active = active;
            }
        }

        let ctx = self.embedded.as_ref().expect("embedded context");
        if ctx.active.is_none() {
            return Ok(summary);
        }

        let wanted: HashMap<&str, &ExportTarget> =
            targets.iter().map(|t| (t.topic.as_str(), t)).collect();
        let stale = |key: &str, running: &RunningWorker| match wanted.get(key) {
            Some(target) => running.target.as_ref() != Some(*target),
            None => true,
        };
        let to_stop: Vec<String> = self
            .workers
            .iter()
            .filter(|(k, w)| stale(k, w))
            .map(|(k, _)| k.clone())
            .collect();
        summary
            .stopped
            .extend(self.stop_workers(|k| to_stop.iter().any(|s| s == k)).await);

        let ctx = self.embedded.as_ref().expect("embedded context");
        let active = ctx.active.as_ref().expect("active settings");
        for target in targets {
            if self.workers.contains_key(&target.topic) {
                continue;
            }
            let topic_cfg = match target.topic_config() {
                Ok(cfg) => cfg,
                Err(e) => {
                    warn!(topic = %target.topic, error = %e, "skipping lakehouse export target");
                    continue;
                }
            };
            let compaction = topic_cfg.effective_compaction(&active.settings.compaction);
            let partitioning = target.partition.unwrap_or(active.settings.partition);
            let worker = worker::TopicWorker::new(
                topic_cfg,
                compaction,
                active.storage.clone(),
                active.settings.storage.output_prefix.clone(),
                ctx.client.clone(),
                active.settings.poll_interval_seconds,
                active.catalog.clone(),
            )
            .with_segment_source(ctx.source.clone())
            .with_partitioning(partitioning)
            .with_memory_budget(self.budget.clone());
            let _guard = self.runtime.enter();
            self.workers.insert(
                target.topic.clone(),
                spawn_worker(worker, Some(target.clone())),
            );
            summary.started.push(target.topic);
        }

        if !summary.started.is_empty() || !summary.stopped.is_empty() {
            info!(
                started = ?summary.started,
                stopped = ?summary.stopped,
                "lakehouse export workers reconciled"
            );
        }
        Ok(summary)
    }

    /// Builds storage and catalog for `settings` on the lakehouse runtime.
    async fn activate(&self, settings: ExportSettings) -> anyhow::Result<ActiveSettings> {
        let setup_settings = settings.clone();
        let result = self
            .runtime
            .spawn(async move {
                let storage = Arc::new(storage::build_storage(&setup_settings.storage)?);
                let catalog = if setup_settings.catalog.is_disabled() {
                    None
                } else {
                    Some(
                        catalog::build_catalog(&setup_settings.catalog, &setup_settings.storage)
                            .await?,
                    )
                };
                Ok::<_, anyhow::Error>((storage, catalog))
            })
            .await
            .map_err(|e| anyhow::anyhow!("lakehouse setup task failed: {}", e))??;
        info!(
            catalog = %settings.catalog.type_,
            storage = %settings.storage.backend,
            "lakehouse export settings applied"
        );
        Ok(ActiveSettings {
            settings,
            storage: result.0,
            catalog: result.1,
        })
    }

    /// Signals the selected workers to flush and stop, and waits for them (bounded).
    async fn stop_workers(&mut self, select: impl Fn(&str) -> bool) -> Vec<String> {
        let keys: Vec<String> = self.workers.keys().filter(|k| select(k)).cloned().collect();
        let mut stopping = Vec::with_capacity(keys.len());
        for key in &keys {
            if let Some(w) = self.workers.remove(key) {
                let _ = w.stop.send(true);
                stopping.push(w.handle);
            }
        }
        let wait_all = async {
            for handle in stopping {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(SHUTDOWN_FLUSH_TIMEOUT, wait_all)
            .await
            .is_err()
        {
            warn!("lakehouse workers did not stop within the timeout");
        }
        keys
    }

    /// Topics (or partitions) with a running export worker.
    pub fn exported_topics(&self) -> Vec<String> {
        self.workers.keys().cloned().collect()
    }

    pub fn memory_cap_bytes(&self) -> usize {
        self.budget.cap()
    }

    /// Payload bytes currently buffered across all workers.
    pub fn buffered_bytes(&self) -> usize {
        self.budget.used()
    }

    pub fn worker_threads(&self) -> usize {
        self.worker_threads
    }

    /// Signals workers to flush and exit, waits for them (bounded), then tears
    /// down the isolated runtime without blocking the caller's runtime.
    pub async fn shutdown(mut self) {
        self.stop_workers(|_| true).await;
        self.runtime.shutdown_background();
    }
}

/// Reads exported offsets from checkpoint files, reusing one storage client
/// across topics (status calls cover every partition of a topic).
///
/// Cheap (one small read per topic), so status calls can run it on any runtime.
pub struct ExportedOffsetReader {
    handle: StorageHandle,
    output_prefix: String,
}

impl ExportedOffsetReader {
    pub fn new(storage: &StorageConfig) -> anyhow::Result<Self> {
        Ok(Self {
            handle: storage::build_storage(storage)?,
            output_prefix: storage.output_prefix.clone(),
        })
    }

    /// Highest offset exported for `topic` (`/ns/topic` or a partition).
    /// `None` when nothing was exported yet.
    pub async fn exported_offset(&self, topic: &str) -> anyhow::Result<Option<u64>> {
        use object_store::ObjectStoreExt;
        let trimmed = topic.trim_start_matches('/');
        let (namespace, name) = trimmed
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("invalid topic path '{}'", topic))?;
        let path = self.handle.path(&format!(
            "{}/checkpoints/{}/{}.json",
            self.output_prefix, namespace, name
        ));
        let bytes = match self.handle.store.get(&path).await {
            Ok(result) => result.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let checkpoint: checkpoint::Checkpoint = serde_json::from_slice(&bytes)?;
        Ok(checkpoint.last_offset)
    }
}

/// Spawns `worker` on the current (lakehouse) runtime with its own stop signal.
fn spawn_worker(worker: worker::TopicWorker, target: Option<ExportTarget>) -> RunningWorker {
    let (stop, rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        worker.run(rx).await;
    });
    RunningWorker {
        stop,
        handle,
        target,
    }
}

fn build_runtime(threads: usize) -> anyhow::Result<Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name("danube-lakehouse")
        .enable_all()
        .build()?)
}

/// Builds the Danube client used for segment discovery and schema lookups,
/// applying TLS, mTLS and token settings from `broker`.
async fn build_danube_client(broker: &BrokerConfig) -> anyhow::Result<danube_client::DanubeClient> {
    let token = broker.resolved_token();
    let mut builder = danube_client::DanubeClient::builder().service_url(broker.service_url());

    match (&broker.tls_ca, &broker.tls_cert, &broker.tls_key) {
        (Some(ca), Some(cert), Some(key)) => builder = builder.with_mtls(ca, cert, key)?,
        (Some(ca), None, None) => builder = builder.with_tls(ca)?,
        (Some(_), _, _) => {
            anyhow::bail!("broker.tls_cert and broker.tls_key must be set together for mTLS")
        }
        (None, Some(_), _) | (None, _, Some(_)) => {
            anyhow::bail!("broker.tls_cert/tls_key need broker.tls_ca")
        }
        // A token (or https:// or broker.tls) means TLS. Without a CA the client's
        // TLS config trusts no certificate and every call fails later with an
        // unclear handshake error, so refuse at startup.
        (None, None, None) if broker.wants_tls() => anyhow::bail!(
            "broker.tls_ca is required: a token, an https:// address or broker.tls \
             means TLS (Danube tokens need --auth tls or auto-tls)"
        ),
        (None, None, None) => {}
    }

    if let Some(token) = token {
        builder = builder.with_token(token);
    }

    builder
        .build()
        .await
        .map_err(|e| anyhow::anyhow!("failed to build Danube client: {}", e))
}

#[cfg(test)]
mod runtime_tests {
    use super::*;

    #[tokio::test]
    async fn token_without_tls_ca_is_rejected_at_startup() {
        let broker = BrokerConfig {
            address: "localhost:6650".into(),
            token: Some("jwt".into()),
            ..Default::default()
        };
        let err = build_danube_client(&broker).await.unwrap_err().to_string();
        assert!(err.contains("broker.tls_ca is required"), "{err}");

        let plain = BrokerConfig {
            address: "localhost:6650".into(),
            ..Default::default()
        };
        assert!(build_danube_client(&plain).await.is_ok());
    }

    #[tokio::test]
    async fn builds_and_shuts_down_isolated_lakehouse_runtime() {
        let rt = LakehouseRuntime::new_idle(
            DEFAULT_LAKEHOUSE_WORKER_THREADS,
            DEFAULT_LAKEHOUSE_MEMORY_CAP_BYTES,
        )
        .unwrap();
        assert_eq!(rt.worker_threads(), 2);
        assert_eq!(rt.memory_cap_bytes(), 128 * 1024 * 1024);
        rt.shutdown().await;
    }

    fn parquet_only_config(root: &str) -> Config {
        serde_yaml::from_str(&format!(
            r#"
broker:
  address: "127.0.0.1:1"
storage:
  backend: fs
  root: "{root}"
topics:
  - namespace: default
    topic: events
    table_name: events
polling:
  interval_seconds: 1
"#
        ))
        .unwrap()
    }

    /// Regression: starting used `Runtime::block_on`, which panics when called from
    /// the broker's async startup code. Start and stop from inside a runtime.
    #[tokio::test(flavor = "multi_thread")]
    async fn starts_and_stops_from_inside_a_tokio_runtime() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = parquet_only_config(&tmp.path().to_string_lossy());
        let rt = LakehouseRuntime::start(cfg).await.expect("start");
        assert_eq!(rt.exported_topics(), vec!["/default/events".to_string()]);
        rt.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_setup_returns_error_without_panicking() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = parquet_only_config(&tmp.path().to_string_lossy());
        cfg.storage.backend = "nope".to_string();
        assert!(LakehouseRuntime::start(cfg).await.is_err());
    }
}
