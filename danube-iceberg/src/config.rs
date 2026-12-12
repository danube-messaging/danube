//! Configuration for the danube-iceberg converter.
//!
//! Parsed from a YAML config file. Supports per-topic overrides for
//! compaction thresholds.

use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

/// Top-level configuration for `danube-iceberg`.
#[derive(Debug, Deserialize)]
pub struct Config {
    /// Broker gRPC endpoint for segment discovery and schema registry.
    pub broker: BrokerConfig,
    /// Object storage backend for reading .dnb1 and writing .parquet.
    pub storage: StorageConfig,
    /// Iceberg catalog configuration (optional — omit for Parquet-only mode).
    #[serde(default)]
    pub catalog: CatalogConfig,
    /// Topics to export (explicit opt-in list).
    pub topics: Vec<TopicConfig>,
    /// Global compaction defaults.
    #[serde(default)]
    pub compaction: CompactionConfig,
    /// Polling configuration.
    #[serde(default)]
    pub polling: PollingConfig,
    /// Partitioning of new tables on `publish_ts`: `day` (default), `hour` or `none`.
    /// Existing tables keep their spec.
    #[serde(default)]
    pub partition: Partitioning,
}

/// Iceberg partitioning applied when a table is created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Partitioning {
    /// `day(publish_ts)`.
    #[default]
    Day,
    /// `hour(publish_ts)`.
    Hour,
    /// Unpartitioned.
    None,
}

impl Partitioning {
    pub fn as_str(&self) -> &'static str {
        match self {
            Partitioning::Day => "day",
            Partitioning::Hour => "hour",
            Partitioning::None => "none",
        }
    }
}

impl std::str::FromStr for Partitioning {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "day" => Ok(Partitioning::Day),
            "hour" => Ok(Partitioning::Hour),
            "none" => Ok(Partitioning::None),
            other => anyhow::bail!(
                "invalid partitioning '{}': expected day, hour or none",
                other
            ),
        }
    }
}

/// Broker connection settings.
///
/// Secured clusters (`--auth tls` / `--auth auto-tls`) need `tls_ca`, plus
/// `tls_cert`/`tls_key` for mTLS and a `token` (or `DANUBE_LAKEHOUSE_TOKEN`)
/// when JWT auth is on. Same conventions as the `danube` CLI connection flags.
#[derive(Debug, Default, Deserialize)]
pub struct BrokerConfig {
    /// gRPC address of any broker in the cluster (e.g., "localhost:6650").
    /// A `http://` or `https://` prefix is allowed.
    pub address: String,
    /// Use TLS. Implied by `tls_ca` or `token`.
    #[serde(default)]
    pub tls: bool,
    /// CA certificate (PEM) used to verify the broker.
    #[serde(default)]
    pub tls_ca: Option<String>,
    /// Client certificate (PEM) for mTLS.
    #[serde(default)]
    pub tls_cert: Option<String>,
    /// Client private key (PEM) for mTLS.
    #[serde(default)]
    pub tls_key: Option<String>,
    /// JWT bearer token (`danube auth token create`). Falls back to the
    /// `DANUBE_LAKEHOUSE_TOKEN` env var so the secret can stay out of the file.
    #[serde(default)]
    pub token: Option<String>,
}

/// Env var holding the lakehouse JWT when `broker.token` is not set.
pub const LAKEHOUSE_TOKEN_ENV: &str = "DANUBE_LAKEHOUSE_TOKEN";

impl BrokerConfig {
    /// The token from the config, or from `DANUBE_LAKEHOUSE_TOKEN`.
    pub fn resolved_token(&self) -> Option<String> {
        self.token
            .clone()
            .or_else(|| std::env::var(LAKEHOUSE_TOKEN_ENV).ok())
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
    }

    /// Whether the connection uses TLS.
    pub fn wants_tls(&self) -> bool {
        self.tls
            || self.tls_ca.is_some()
            || self.address.starts_with("https://")
            || self.resolved_token().is_some()
    }

    /// The service URL with the scheme matching the TLS setting.
    pub fn service_url(&self) -> String {
        let host = self
            .address
            .trim_start_matches("https://")
            .trim_start_matches("http://");
        if self.wants_tls() {
            format!("https://{host}")
        } else {
            format!("http://{host}")
        }
    }
}

/// Object storage configuration.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StorageConfig {
    /// Storage backend type: "s3", "gcs", "azure", "fs".
    pub backend: String,
    /// Root path for reading .dnb1 segments (e.g., "s3://my-bucket/danube").
    pub root: String,
    /// Output prefix for Parquet files (e.g., "iceberg").
    #[serde(default = "default_output_prefix")]
    pub output_prefix: String,
    /// Backend-specific options (endpoint, region, credentials, etc.).
    #[serde(default)]
    pub options: std::collections::HashMap<String, String>,
}

/// Per-topic export configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct TopicConfig {
    /// Namespace (e.g., "default").
    pub namespace: String,
    /// Topic name (e.g., "sensor-data").
    pub topic: String,
    /// Iceberg table name (e.g., "sensor_data").
    pub table_name: String,
    /// Optional per-topic compaction overrides.
    pub compaction: Option<CompactionConfig>,
    /// Optional per-topic partitioning override for new tables.
    #[serde(default)]
    pub partition: Option<Partitioning>,
}

impl TopicConfig {
    /// Returns the fully qualified topic name: "/{namespace}/{topic}".
    pub fn fully_qualified_topic(&self) -> String {
        format!("/{}/{}", self.namespace, self.topic)
    }

    /// Returns the effective compaction config (per-topic override or global default).
    pub fn effective_compaction(&self, global: &CompactionConfig) -> CompactionConfig {
        self.compaction.clone().unwrap_or_else(|| global.clone())
    }
}

/// Compaction thresholds for Parquet file generation.
#[derive(Debug, Clone, PartialEq, serde::Serialize, Deserialize)]
pub struct CompactionConfig {
    /// Buffered payload size in MB that triggers a flush, also the rolling Parquet
    /// file size (default: 64). Payloads compress well, so files are usually smaller.
    #[serde(default = "default_target_parquet_size_mb")]
    pub target_parquet_size_mb: usize,
    /// Maximum interval between flushes in seconds (default: 300).
    #[serde(default = "default_max_flush_interval_seconds")]
    pub max_flush_interval_seconds: u64,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            target_parquet_size_mb: default_target_parquet_size_mb(),
            max_flush_interval_seconds: default_max_flush_interval_seconds(),
        }
    }
}

/// Polling configuration.
#[derive(Debug, Deserialize)]
pub struct PollingConfig {
    /// Interval between segment discovery polls in seconds (default: 30).
    #[serde(default = "default_poll_interval_seconds")]
    pub interval_seconds: u64,
}

impl Default for PollingConfig {
    fn default() -> Self {
        Self {
            interval_seconds: default_poll_interval_seconds(),
        }
    }
}

/// Iceberg catalog configuration.
///
/// Supported catalog types:
/// - `"rest"` — REST catalog (Nessie, Polaris, Tabular, Snowflake, Databricks Unity)
/// - `"glue"` — AWS Glue Data Catalog
/// - `"s3tables"` — AWS S3 Tables (managed Iceberg)
/// - `"none"` — Parquet-only mode (no catalog integration)
#[derive(Debug, Clone, PartialEq, serde::Serialize, Deserialize)]
pub struct CatalogConfig {
    /// Catalog type: "rest", "glue", "s3tables", or "none".
    #[serde(rename = "type", default = "default_catalog_type")]
    pub type_: String,
    /// Catalog name (used as identifier when loading).
    #[serde(default = "default_catalog_name")]
    pub name: String,
    /// Catalog-specific properties passed to the builder's `load()` method.
    ///
    /// Common keys by catalog type:
    /// - REST: `uri`, `warehouse`, `credential`, `token`
    /// - Glue: `warehouse`
    /// - S3Tables: `table_bucket_arn`, `endpoint_url`
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

impl CatalogConfig {
    /// Returns true if catalog integration is disabled (Parquet-only mode).
    pub fn is_disabled(&self) -> bool {
        self.type_ == "none"
    }
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self {
            type_: default_catalog_type(),
            name: default_catalog_name(),
            properties: HashMap::new(),
        }
    }
}

fn default_output_prefix() -> String {
    "iceberg".to_string()
}

fn default_target_parquet_size_mb() -> usize {
    64
}

fn default_max_flush_interval_seconds() -> u64 {
    300
}

fn default_poll_interval_seconds() -> u64 {
    30
}

fn default_catalog_type() -> String {
    "none".to_string()
}

fn default_catalog_name() -> String {
    "danube_catalog".to_string()
}

impl Config {
    /// Load configuration from a YAML file.
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let path = Path::new(path);
        let content = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("failed to read config file {}: {}", path.display(), e))?;
        let config: Config = serde_yaml::from_str(&content).map_err(|e| {
            anyhow::anyhow!("failed to parse config file {}: {}", path.display(), e)
        })?;

        if config.topics.is_empty() {
            anyhow::bail!("no topics configured — at least one topic must be specified");
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker(yaml: &str) -> BrokerConfig {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn plain_address_uses_http() {
        let b = broker("address: localhost:6650");
        assert!(!b.tls && b.tls_ca.is_none() && b.token.is_none());
        if std::env::var(LAKEHOUSE_TOKEN_ENV).is_err() {
            assert_eq!(b.service_url(), "http://localhost:6650");
        }
    }

    #[test]
    fn tls_settings_parse_and_switch_to_https() {
        let b = broker(
            "address: http://broker:6650\ntls_ca: /tls/ca.pem\ntls_cert: /tls/c.pem\ntls_key: /tls/k.pem\ntoken: abc",
        );
        assert_eq!(b.tls_ca.as_deref(), Some("/tls/ca.pem"));
        assert_eq!(b.tls_cert.as_deref(), Some("/tls/c.pem"));
        assert_eq!(b.tls_key.as_deref(), Some("/tls/k.pem"));
        assert_eq!(b.resolved_token().as_deref(), Some("abc"));
        assert_eq!(b.service_url(), "https://broker:6650");
    }

    #[test]
    fn default_target_parquet_size_is_64_mb() {
        assert_eq!(CompactionConfig::default().target_parquet_size_mb, 64);
    }
}
