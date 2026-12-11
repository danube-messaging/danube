//! Feature-gated lakehouse sink library (`danube-iceberg`) for embedding
//! Iceberg/Parquet segment conversion inside `danube` without starving the
//! broker's hot-path async runtime.

pub mod catalog;
pub mod checkpoint;
pub mod config;
pub mod iceberg_schema;
pub mod metrics;
pub mod schema;
pub mod schema_resolver;
pub mod segment_reader;
pub mod storage;
pub mod table_manager;
pub mod worker;
pub mod writer;

use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::config::{BrokerConfig, Config};
use crate::worker::MemoryBudget;

/// Default bounded worker thread pool size for Arrow/Parquet conversion.
pub const DEFAULT_LAKEHOUSE_WORKER_THREADS: usize = 2;

/// Default soft cap for payload bytes buffered across all topic workers (128 MiB).
/// When reached, workers flush early.
pub const DEFAULT_LAKEHOUSE_MEMORY_CAP_BYTES: usize = 128 * 1024 * 1024;

/// How long `shutdown` waits for workers to flush their buffers.
const SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(30);

/// Isolated Tokio runtime driving lakehouse export workers.
///
/// Start and stop it from async code with [`LakehouseRuntime::start`] and
/// [`LakehouseRuntime::shutdown`]: neither blocks the caller's runtime.
pub struct LakehouseRuntime {
    runtime: Runtime,
    shutdown_tx: watch::Sender<bool>,
    workers: Vec<JoinHandle<()>>,
    budget: MemoryBudget,
    worker_threads: usize,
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

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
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

            let mut workers = Vec::with_capacity(config.topics.len());
            for topic_cfg in config.topics {
                let compaction = topic_cfg.effective_compaction(&config.compaction);
                let worker = worker::TopicWorker::new(
                    topic_cfg,
                    compaction,
                    storage.clone(),
                    config.storage.output_prefix.clone(),
                    danube_client.clone(),
                    config.polling.interval_seconds,
                    iceberg_catalog.clone(),
                )
                .with_memory_budget(task_budget.clone());
                let rx = shutdown_rx.clone();
                workers.push(tokio::spawn(async move {
                    worker.run(rx).await;
                }));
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
            shutdown_tx,
            workers,
            budget,
            worker_threads: threads,
        })
    }

    /// Creates an empty isolated `danube-lakehouse` runtime (useful for tests or delayed attach).
    pub fn new_idle(worker_threads: usize, memory_cap_bytes: usize) -> anyhow::Result<Self> {
        let threads = worker_threads.max(1);
        let runtime = build_runtime(threads)?;
        let (shutdown_tx, _) = watch::channel(false);
        Ok(Self {
            runtime,
            shutdown_tx,
            workers: Vec::new(),
            budget: MemoryBudget::new(memory_cap_bytes),
            worker_threads: threads,
        })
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
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let wait_all = async {
            for handle in self.workers {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(SHUTDOWN_FLUSH_TIMEOUT, wait_all)
            .await
            .is_err()
        {
            warn!("lakehouse workers did not stop within the shutdown timeout");
        }
        self.runtime.shutdown_background();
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
        (None, None, None) if broker.tls && token.is_none() => {
            anyhow::bail!("broker.tls is set but no broker.tls_ca was provided")
        }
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
        assert_eq!(rt.workers.len(), 1);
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
