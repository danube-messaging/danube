//! Prometheus metric names for the lakehouse export.
//!
//! Labels stay low-cardinality: `topic` (one per configured topic) and, for
//! errors, a fixed `stage` value.

#[derive(Debug, Clone, Copy)]
pub struct Metric {
    pub name: &'static str,
    pub description: &'static str,
}

pub const LAKEHOUSE_ROWS_COMMITTED_TOTAL: Metric = Metric {
    name: "danube_lakehouse_rows_committed_total",
    description: "Rows exported to Iceberg or Parquet (per topic)",
};

pub const LAKEHOUSE_PAYLOAD_BYTES_TOTAL: Metric = Metric {
    name: "danube_lakehouse_payload_bytes_total",
    description: "Message payload bytes exported, before Parquet compression (per topic)",
};

pub const LAKEHOUSE_COMMITS_TOTAL: Metric = Metric {
    name: "danube_lakehouse_commits_total",
    description: "Successful flushes: Iceberg commits or Parquet-only files (per topic)",
};

pub const LAKEHOUSE_ERRORS_TOTAL: Metric = Metric {
    name: "danube_lakehouse_errors_total",
    description: "Export errors (per topic, stage={poll,read,flush,checkpoint})",
};

pub const LAKEHOUSE_LAST_OFFSET: Metric = Metric {
    name: "danube_lakehouse_last_offset",
    description: "Last WAL offset exported (per topic)",
};

pub const LAKEHOUSE_FLUSH_LATENCY_MS: Metric = Metric {
    name: "danube_lakehouse_flush_latency_ms",
    description: "Time to write and commit one flush, in milliseconds (per topic)",
};

pub const LAKEHOUSE_BUFFERED_BYTES: Metric = Metric {
    name: "danube_lakehouse_buffered_bytes",
    description: "Payload bytes buffered across all topic workers, waiting for a flush",
};

/// Registers metric descriptions with the installed recorder (no-op without one).
pub fn describe() {
    for m in [
        LAKEHOUSE_ROWS_COMMITTED_TOTAL,
        LAKEHOUSE_PAYLOAD_BYTES_TOTAL,
        LAKEHOUSE_COMMITS_TOTAL,
        LAKEHOUSE_ERRORS_TOTAL,
    ] {
        metrics::describe_counter!(m.name, m.description);
    }
    metrics::describe_gauge!(
        LAKEHOUSE_LAST_OFFSET.name,
        LAKEHOUSE_LAST_OFFSET.description
    );
    metrics::describe_gauge!(
        LAKEHOUSE_BUFFERED_BYTES.name,
        LAKEHOUSE_BUFFERED_BYTES.description
    );
    metrics::describe_histogram!(
        LAKEHOUSE_FLUSH_LATENCY_MS.name,
        LAKEHOUSE_FLUSH_LATENCY_MS.description
    );
}

/// Counts one export error for `topic` at `stage`.
pub(crate) fn record_error(topic: &str, stage: &'static str) {
    metrics::counter!(LAKEHOUSE_ERRORS_TOTAL.name, "topic" => topic.to_string(), "stage" => stage)
        .increment(1);
}
