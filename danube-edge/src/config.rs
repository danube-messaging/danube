//! Unified edge configuration.
//!
//! Constructed directly from CLI flags in zero-YAML mode (`danube up edge --cloud-endpoint ...`)
//! or loaded via `--recovery-config` overrides when custom mappings/batching are needed.
//! Covers three sections:
//! - `edge` — identity and cluster connectivity
//! - `replicator` — WAL-to-cloud batching parameters
//! - `mqtt` — MQTT gateway (listener, topic mappings, ingestion batching)

use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

/// Root configuration loaded from the edge config file.
#[derive(Debug, Clone, Deserialize)]
pub struct EdgeConfig {
    /// Edge identity and cluster connectivity.
    pub edge: EdgeIdentity,

    /// WAL-to-cloud replication batching parameters.
    #[serde(default)]
    pub replicator: ReplicatorConfig,

    /// MQTT gateway configuration (optional — gateway disabled if absent).
    pub mqtt: Option<MqttSection>,
}

/// Edge identity: name, cluster URL, and authentication.
#[derive(Debug, Clone, Deserialize)]
pub struct EdgeIdentity {
    /// Unique name for this edge broker (e.g. `"edge-factory-01"`).
    pub edge_name: String,

    /// Cluster broker URL for replication (e.g. `"http://cluster:6650"`).
    pub cluster_url: String,

    /// Authentication token (can be overridden via `--cloud-token` CLI arg).
    #[serde(default)]
    pub token: danube_core::secret::Secret,

    /// How often (ms) the edge sends a heartbeat to the cluster.
    /// Default: 30000 (30 seconds).
    #[serde(default = "default_heartbeat_interval_ms")]
    pub heartbeat_interval_ms: u64,

    /// TLS settings for the connection to the cluster.
    #[serde(default)]
    pub tls: CloudTls,
}

/// TLS to the cloud cluster. With a CA, the cluster certificate is verified
/// against it (a private CA, as `--auth tls` and `auto-tls` clusters use).
/// A client certificate and key, given together, are sent for mTLS.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct CloudTls {
    /// CA certificate (PEM) that signed the cluster certificate.
    #[serde(default)]
    pub ca_cert: Option<String>,
    /// Client certificate (PEM) for mTLS.
    #[serde(default)]
    pub cert: Option<String>,
    /// Client private key (PEM) for mTLS.
    #[serde(default)]
    pub key: Option<String>,
}

impl CloudTls {
    /// A client certificate needs its key and a CA; a key needs a certificate.
    pub fn validate(&self) -> anyhow::Result<()> {
        match (&self.cert, &self.key) {
            (Some(_), None) => anyhow::bail!("a cloud client certificate needs its key"),
            (None, Some(_)) => anyhow::bail!("a cloud client key needs its certificate"),
            (Some(_), Some(_)) if self.ca_cert.is_none() => {
                anyhow::bail!("a cloud client certificate (mTLS) needs the cluster CA certificate")
            }
            _ => Ok(()),
        }
    }
}

impl EdgeIdentity {
    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }
}

fn default_heartbeat_interval_ms() -> u64 {
    30_000
}

/// WAL-to-cloud replication batching. Edges send few, large batches so a
/// cluster can serve many of them; cloud freshness is in seconds (ADR 0012).
/// A batch is sent at the first limit reached.
#[derive(Debug, Clone, Deserialize)]
pub struct ReplicatorConfig {
    /// Most messages per batch.
    #[serde(default = "default_replicator_batch_size")]
    pub batch_size: usize,

    /// Longest time (ms) the oldest message of a batch waits before the
    /// batch is sent: a deadline from its first message, not an idle timer.
    #[serde(default = "default_replicator_batch_timeout_ms")]
    pub batch_timeout_ms: u64,

    /// Approximate maximum batch size in bytes (payloads plus attributes).
    #[serde(default = "default_replicator_max_batch_bytes")]
    pub max_batch_bytes: usize,
}

impl ReplicatorConfig {
    pub fn batch_timeout(&self) -> Duration {
        Duration::from_millis(self.batch_timeout_ms)
    }
}

impl Default for ReplicatorConfig {
    fn default() -> Self {
        Self {
            batch_size: default_replicator_batch_size(),
            batch_timeout_ms: default_replicator_batch_timeout_ms(),
            max_batch_bytes: default_replicator_max_batch_bytes(),
        }
    }
}

fn default_replicator_batch_size() -> usize {
    1000
}

fn default_replicator_batch_timeout_ms() -> u64 {
    2000
}

/// 1 MiB: well under the 4 MiB default gRPC message limit.
fn default_replicator_max_batch_bytes() -> usize {
    1024 * 1024
}

/// MQTT gateway section.
#[derive(Debug, Clone, Deserialize)]
pub struct MqttSection {
    /// TCP listener address (e.g. `"0.0.0.0:1883"`).
    #[serde(default = "default_mqtt_listener")]
    pub listener: String,

    /// Ordered list of topic mapping rules (first match wins).
    pub topic_mappings: Vec<TopicMapping>,

    /// Ingestion batching configuration.
    #[serde(default)]
    pub ingestion: IngestionConfig,

    /// Maximum MQTT packet size in bytes. Default: 262144 (256 KB).
    /// Packets exceeding this limit are rejected at the codec level
    /// before memory is allocated.
    #[serde(default = "default_max_payload_size")]
    pub max_payload_size: usize,

    /// Maximum concurrent MQTT connections. Default: 10000.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,

    /// Free space to keep on the WAL disk (`"5%"`, `"2GiB"`). Below it, new
    /// messages are refused: QoS 1 gets no PUBACK, QoS 0 is dropped.
    /// Unreplicated data is never deleted to make room. Default: `5%`.
    #[serde(default)]
    pub min_free_disk: crate::disk::DiskReserve,

    /// TLS on the MQTT listener (port 8883). `None`: plain MQTT.
    #[serde(default)]
    pub tls: Option<MqttTls>,

    /// How devices authenticate and which topics they may publish to.
    #[serde(default)]
    pub auth: MqttAuth,
}

/// TLS of the MQTT listener.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MqttTls {
    /// Server certificate chain (PEM).
    pub cert: String,
    /// Server private key (PEM).
    pub key: String,
    /// CA (PEM) that signs device certificates. When set, every device must
    /// present a certificate signed by it (mTLS).
    #[serde(default)]
    pub client_ca: Option<String>,
}

/// How MQTT devices authenticate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MqttAuthMode {
    /// Any device may connect (development, trusted networks).
    #[default]
    None,
    /// A Danube JWT in the CONNECT password, signed with the MQTT JWT secret.
    Jwt,
    /// A client certificate signed by the MQTT client CA.
    Mtls,
}

impl MqttAuthMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Jwt => "jwt",
            Self::Mtls => "mtls",
        }
    }
}

impl std::str::FromStr for MqttAuthMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "jwt" => Ok(Self::Jwt),
            "mtls" => Ok(Self::Mtls),
            other => Err(format!(
                "unknown MQTT auth mode '{other}' (none, jwt, mtls)"
            )),
        }
    }
}

/// Device authentication and the topic rule.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct MqttAuth {
    #[serde(default)]
    pub mode: MqttAuthMode,
    /// HMAC secret that signs device tokens (`jwt` mode). Use a secret of
    /// its own, never the cluster's: an edge holding the cluster secret
    /// could create cluster tokens.
    #[serde(default)]
    pub jwt_secret: Option<danube_core::secret::Secret>,
    /// MQTT topic filter a device may publish to, `{id}` being its identity
    /// (JWT subject or certificate CN), e.g. `devices/{id}/#`. `None`: any
    /// mapped topic.
    #[serde(default)]
    pub allowed_topics: Option<String>,
}

impl MqttAuth {
    /// Settings that cannot work together. TLS presence is passed in since
    /// it lives next to this section.
    pub fn validate(&self, tls: Option<&MqttTls>) -> anyhow::Result<()> {
        if let Some(filter) = &self.allowed_topics {
            validate_topic_filter(filter).map_err(|why| {
                anyhow::anyhow!("invalid --mqtt-allowed-topics '{filter}': {why}")
            })?;
        }
        match self.mode {
            MqttAuthMode::Jwt if self.jwt_secret.as_deref().unwrap_or("").is_empty() => {
                anyhow::bail!("--mqtt-auth jwt needs --mqtt-jwt-secret")
            }
            MqttAuthMode::Mtls if tls.and_then(|t| t.client_ca.as_ref()).is_none() => {
                anyhow::bail!(
                    "--mqtt-auth mtls needs --mqtt-tls-ca (and --mqtt-tls-cert/--mqtt-tls-key)"
                )
            }
            MqttAuthMode::None
                if self
                    .allowed_topics
                    .as_deref()
                    .is_some_and(|t| t.contains("{id}")) =>
            {
                anyhow::bail!("--mqtt-allowed-topics with {{id}} needs --mqtt-auth jwt or mtls")
            }
            _ => Ok(()),
        }
    }
}

/// MQTT filter syntax of `--mqtt-allowed-topics`, checked at boot: a rule
/// that does not mean what it says (`devices/#/temp` would allow all of
/// `devices/`) must not start. `{id}` counts as literal text.
pub fn validate_topic_filter(filter: &str) -> Result<(), String> {
    let filter = filter.replace("{id}", "x");
    if filter.contains(['{', '}']) {
        return Err("only {id} may be used in braces".to_string());
    }
    validate_mqtt_filter(&filter)
}

/// An MQTT topic filter (`--edge-config` `mqtt_pattern`): non-empty, `#`
/// only as the last level on its own, `+` only as a whole level. Braces are
/// refused: the router matches them literally, so `sensors/{id}/temp` would
/// never match a device.
pub fn validate_mqtt_filter(filter: &str) -> Result<(), String> {
    if filter.is_empty() {
        return Err("empty".to_string());
    }
    let levels: Vec<&str> = filter.split('/').collect();
    let last = levels.len() - 1;
    for (i, level) in levels.iter().enumerate() {
        if level.contains('#') && (*level != "#" || i != last) {
            return Err("'#' must be the last level, on its own".to_string());
        }
        if level.contains('+') && *level != "+" {
            return Err("'+' must be a whole level".to_string());
        }
        if level.contains(['{', '}']) {
            return Err(
                "braces are not wildcards: use '+' for one level (captured as \
                        $1, $2, ... in extract_attributes) or '#' for the rest"
                    .to_string(),
            );
        }
        if level.contains('\0') {
            return Err("NUL character".to_string());
        }
    }
    Ok(())
}

/// A single MQTT-to-Danube topic mapping rule.
#[derive(Debug, Clone, Deserialize)]
pub struct TopicMapping {
    /// MQTT topic pattern with `+` (single-level) and `#` (multi-level) wildcards.
    pub mqtt_pattern: String,

    /// Target Danube topic name (e.g. `/edge1/telemetry`).
    pub danube_topic: String,

    /// Optional schema subject to resolve from the cluster registry.
    /// If set, the edge validates MQTT payloads against this schema
    /// and stamps `schema_id`/`schema_version` on messages.
    /// If absent, messages pass through as raw bytes.
    #[serde(default)]
    pub schema_subject: Option<String>,

    /// Payload validation policy: `"none"` (default) or `"enforce"`.
    /// Only applies when `schema_subject` is set.
    /// - `none`: no payload validation (just stamp schema_id)
    /// - `enforce`: validate payload against schema, reject on failure
    #[serde(default)]
    pub validation_policy: Option<String>,

    /// Optional attribute extraction from wildcard captures.
    /// Keys are attribute names, values are `$1`, `$2`, etc.
    #[serde(default)]
    pub extract_attributes: HashMap<String, String>,
}

impl TopicMapping {
    /// One line for the startup summary:
    /// `sensors/+/telemetry -> /plant-7/telemetry (schema telemetry-events, enforce)`.
    pub fn describe(&self) -> String {
        let mut out = format!("{} -> {}", self.mqtt_pattern, self.danube_topic);
        if let Some(subject) = &self.schema_subject {
            let policy = self.validation_policy.as_deref().unwrap_or("none");
            out.push_str(&format!(" (schema {subject}, {policy})"));
        }
        out
    }
}

/// Batching parameters for MQTT WAL ingestion.
#[derive(Debug, Clone, Deserialize)]
pub struct IngestionConfig {
    /// Most messages written to the WAL in one batch. Writes start as soon
    /// as a message arrives; messages that arrive during a write form the
    /// next batch.
    #[serde(default = "default_ingestion_batch_size")]
    pub batch_size: usize,

    /// Fallback interval (ms) at which buffers are checked without a wake-up.
    #[serde(default = "default_ingestion_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
}

impl IngestionConfig {
    pub fn batch_timeout(&self) -> Duration {
        Duration::from_millis(self.batch_timeout_ms)
    }
}

impl Default for IngestionConfig {
    fn default() -> Self {
        Self {
            batch_size: default_ingestion_batch_size(),
            batch_timeout_ms: default_ingestion_batch_timeout_ms(),
        }
    }
}

fn default_mqtt_listener() -> String {
    "0.0.0.0:1883".to_string()
}

fn default_ingestion_batch_size() -> usize {
    100
}

fn default_ingestion_batch_timeout_ms() -> u64 {
    500
}

fn default_max_payload_size() -> usize {
    262_144 // 256 KB
}

fn default_max_connections() -> usize {
    10_000
}

impl EdgeConfig {
    /// Construct a zero-YAML edge configuration routing all MQTT messages matching `#`
    /// onto a single fixed Danube topic (`/{edge_name}/ingest`) so device fleets never
    /// explode Raft/WAL topic counts.
    pub fn zero_yaml(
        edge_name: String,
        cluster_url: String,
        mqtt_listener: String,
        token: danube_core::secret::Secret,
    ) -> Self {
        let danube_topic = format!("/{}/ingest", edge_name);
        Self {
            edge: EdgeIdentity {
                edge_name,
                cluster_url,
                token,
                heartbeat_interval_ms: default_heartbeat_interval_ms(),
                tls: CloudTls::default(),
            },
            replicator: ReplicatorConfig::default(),
            mqtt: Some(MqttSection {
                listener: mqtt_listener,
                topic_mappings: vec![TopicMapping {
                    mqtt_pattern: "#".to_string(),
                    danube_topic,
                    schema_subject: None,
                    validation_policy: None,
                    extract_attributes: HashMap::new(),
                }],
                ingestion: IngestionConfig::default(),
                max_payload_size: default_max_payload_size(),
                max_connections: default_max_connections(),
                min_free_disk: Default::default(),
                tls: None,
                auth: MqttAuth::default(),
            }),
        }
    }

    /// Load configuration from a YAML file.
    pub fn from_file(path: &str) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("failed to read edge config '{}': {}", path, e))?;
        Self::from_str(&content)
            .map_err(|e| anyhow::anyhow!("failed to parse edge config '{}': {}", path, e))
    }

    /// Parse configuration from a YAML string.
    pub fn from_str(yaml: &str) -> Result<Self, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    /// Get the list of unique Danube topic names from the MQTT mapping rules.
    /// Used at bootstrap to pre-provision topics and WAL handles.
    pub fn mqtt_danube_topics(&self) -> Vec<String> {
        match &self.mqtt {
            Some(mqtt) => {
                let mut topics: Vec<String> = mqtt
                    .topic_mappings
                    .iter()
                    .map(|m| m.danube_topic.clone())
                    .collect();
                topics.sort();
                topics.dedup();
                topics
            }
            None => Vec::new(),
        }
    }

    /// Build the list of (topic_name, schema_subject) declarations for RegisterEdge.
    /// Deduplicated by topic name. Used at bootstrap.
    pub fn topic_declarations(&self) -> Vec<(String, Option<String>)> {
        match &self.mqtt {
            Some(mqtt) => {
                let mut seen = std::collections::HashSet::new();
                mqtt.topic_mappings
                    .iter()
                    .filter(|m| seen.insert(m.danube_topic.clone()))
                    .map(|m| (m.danube_topic.clone(), m.schema_subject.clone()))
                    .collect()
            }
            None => Vec::new(),
        }
    }

    /// Validate that all MQTT topic mappings are under the edge's namespace
    /// and target fixed static Danube topics (no dynamic template substitutions).
    ///
    /// Returns a list of topics that violate the `/{edge_name}/` prefix or static-topic constraint.
    /// An empty list means all topics are valid.
    pub fn validate_namespaces(&self) -> Vec<String> {
        let prefix = format!("/{}/", self.edge.edge_name);
        match &self.mqtt {
            Some(mqtt) => mqtt
                .topic_mappings
                .iter()
                .filter(|m| {
                    !m.danube_topic.starts_with(&prefix)
                        || m.danube_topic.contains('{')
                        || m.danube_topic.contains('$')
                        || m.danube_topic.contains('#')
                        || m.danube_topic.contains('+')
                })
                .map(|m| m.danube_topic.clone())
                .collect(),
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
#[path = "config_test.rs"]
mod tests;
