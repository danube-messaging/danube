//! Prometheus HTTP API client for querying metrics

use anyhow::Result;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct MetricsConfig {
    pub base_url: String,
    pub timeout_ms: u64,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            base_url: "http://localhost:9090".to_string(),
            timeout_ms: 800,
        }
    }
}

#[derive(Clone)]
pub struct MetricsClient {
    cfg: MetricsConfig,
    http: reqwest::Client,
}

impl MetricsClient {
    pub fn new(cfg: MetricsConfig) -> Result<Self> {
        // reqwest is built without its own TLS provider: use aws-lc-rs, the one the
        // `danube` binary installs at startup (a no-op when it is already set).
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .build()?;
        Ok(Self { cfg, http })
    }

    /// Execute an instant query (returns current value)
    pub async fn query_instant(&self, query: &str) -> Result<PromResponse> {
        let url = format!("{}/api/v1/query", self.cfg.base_url.trim_end_matches('/'));
        let resp = self
            .http
            .get(url)
            .query(&[("query", query)])
            .send()
            .await?
            .error_for_status()?;
        let body = resp.json::<PromResponse>().await?;
        if body.status != "success" {
            tracing::error!(status = %body.status, %query, "prometheus instant query returned non-success status");
        }
        if body.data.result_type != "vector" {
            tracing::error!(result_type = %body.data.result_type, %query, "unexpected result_type for instant query");
        }
        Ok(body)
    }

    /// Execute a range query (returns time series)
    pub async fn query_range(
        &self,
        query: &str,
        start_unix_sec: i64,
        end_unix_sec: i64,
        step: &str,
    ) -> Result<PromRangeResponse> {
        let url = format!(
            "{}/api/v1/query_range",
            self.cfg.base_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(url)
            .query(&[
                ("query", query),
                ("start", &start_unix_sec.to_string()),
                ("end", &end_unix_sec.to_string()),
                ("step", step),
            ])
            .send()
            .await?
            .error_for_status()?;
        let body = resp.json::<PromRangeResponse>().await?;
        if body.status != "success" {
            tracing::error!(status = %body.status, %query, "prometheus range query returned non-success status");
        }
        if body.data.result_type != "matrix" {
            tracing::error!(result_type = %body.data.result_type, %query, "unexpected result_type for range query");
        }
        Ok(body)
    }

    /// Check if Prometheus is reachable
    #[allow(dead_code)]
    pub async fn health_check(&self) -> Result<bool> {
        let url = format!("{}/-/healthy", self.cfg.base_url.trim_end_matches('/'));
        match self.http.get(&url).send().await {
            Ok(resp) => Ok(resp.status().is_success()),
            Err(_) => Ok(false),
        }
    }
}

// Prometheus API response types

#[derive(serde::Deserialize, Debug)]
pub struct PromResponse {
    pub status: String,
    pub data: PromData,
}

#[derive(serde::Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct PromData {
    pub result_type: String,
    pub result: Vec<PromResult>,
}

#[derive(serde::Deserialize, Debug)]
pub struct PromResult {
    pub metric: HashMap<String, String>,
    pub value: (f64, String),
}

#[derive(serde::Deserialize, Debug)]
pub struct PromRangeResponse {
    pub status: String,
    pub data: PromRangeData,
}

#[derive(serde::Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct PromRangeData {
    pub result_type: String,
    pub result: Vec<PromRangeSeries>,
}

#[derive(serde::Deserialize, Debug)]
pub struct PromRangeSeries {
    pub metric: HashMap<String, String>,
    pub values: Vec<(f64, String)>,
}
