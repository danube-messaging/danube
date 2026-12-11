# Danube Iceberg

**Embedded Apache Iceberg lakehouse engine for Danube v2 — continuously exports sealed WAL segments to Iceberg tables as Parquet files with column statistics.**

In Danube v2, `danube-iceberg` is a **library crate embedded into `danube-broker` via Cargo feature flags** (`--features lakehouse` or `--features lakehouse-aws`) instead of a standalone binary or YAML-configured sidecar. It runs inside an isolated `LakehouseRuntime` (dedicated `danube-lakehouse` Tokio thread pool) so Arrow/Parquet conversion never interferes with hot-path broker message dispatch, and nodes can be isolated with `--role lakehouse` (or run mixed with `--role all`).

## How It Works

```
Sealed .dnb1 segments (Object Storage / WAL)
  │
  ▼
1. Segment discovery (each segment is buffered once, offset 0 included)
2. WAL frame decoding + Schema Registry lookup (JSON Schema, Avro, or envelope fallback)
3. Arrow RecordBatch → ParquetWriterBuilder → RollingFileWriter → DataFileWriter
   (ZSTD Parquet + min/max bounds, value counts, null counts, split offsets)
4. Atomic Iceberg catalog commit (Transaction::fast_append), carrying the
   exported offset in the snapshot summary (`danube.offsets`)
  │
  ▼
Queryable in DuckDB, Trino, Spark, Snowflake, Athena
```

## Architecture & Guarantees

- **Workload Isolation (`LakehouseRuntime`):** Runs on a dedicated `danube-lakehouse` Tokio runtime with bounded worker threads so analytics serialization does not cause latency spikes in client message delivery. Configured via `DANUBE_LAKEHOUSE_CONFIG=/path/to/lakehouse.yaml`. When it is unset, no runtime or thread is created.
- **Node-Role Scheduling (`--role`):** Run `danube up cluster --role broker ...` on latency-sensitive ingress nodes and `danube up cluster --role lakehouse ...` on dedicated export nodes (or `--role all` by default). Dedicated `lakehouse` nodes register as `drained` (`lakehouse_only`) so `LoadManager` does not assign client topic partitions to them.
- **Schema-Aware Conversion:** Resolves schemas from Danube's embedded Schema Registry (`json_schema`, `avro`) to emit typed Iceberg columns and per-column statistics, falling back to a structured envelope schema for schema-less topics.
- **Catalog Support:**
  - `rest` — Apache Iceberg REST Catalog (Polaris, Nessie, Tabular, Unity, AWS SigV4 REST endpoints with `--features lakehouse-aws`)
  - `glue`, `s3tables` — AWS Glue Data Catalog and S3 Tables (`--features lakehouse-aws`)
  - `none` — Parquet-only output, no catalog
- **Offsets committed with the data:** Each Iceberg commit records `topic → last exported offset` in the snapshot summary. A restarted worker resumes from it, so a crash between the commit and the checkpoint file does not duplicate a batch. Parquet-only mode (`catalog.type: none`) uses the checkpoint file alone (at-least-once). Run one exporter per topic: two writers on the same topic are not fenced.
- **Failure handling:** A segment that cannot be read is retried on the next poll, before later segments. A failed flush keeps its buffer and pauses reading until a retry succeeds. A corrupt segment exports its valid prefix and skips the rest.
- **Memory:** Each topic flushes at `target_parquet_size_mb` (default 64 MB of buffered payload) or `max_flush_interval_seconds`. All workers also share a 128 MiB soft cap: when the total is reached, they flush early.
- **Requires exported segments:** Export reads sealed segments from shared storage (`danube cluster storage shared-fs` or object storage). With local-only cluster storage, there is nothing to export.

## Configuration

```yaml
broker:
  address: "localhost:6650"
  # Secured clusters (--auth tls / auto-tls):
  # tls_ca: /data/tls/ca.pem
  # tls_cert: /data/tls/client.pem   # mTLS, with tls_key
  # tls_key: /data/tls/client-key.pem
  # token: ...                       # or DANUBE_LAKEHOUSE_TOKEN
storage:
  backend: fs                        # s3, gcs, azure, fs
  root: /var/lib/danube/shared
catalog:
  type: none                         # rest, glue, s3tables, none
topics:
  - namespace: default
    topic: orders
    table_name: orders
```

## Metrics

- `danube_lakehouse_rows_committed_total`, `danube_lakehouse_payload_bytes_total`, `danube_lakehouse_commits_total` (per topic)
- `danube_lakehouse_errors_total` (per topic, `stage`: poll, read, flush, checkpoint)
- `danube_lakehouse_last_offset` (per topic), `danube_lakehouse_flush_latency_ms` (per topic)
- `danube_lakehouse_buffered_bytes` (all workers)

## Building with Lakehouse Support

```bash
# Build the unified `danube` binary with Iceberg lakehouse support
cargo build --release -p danube-broker --features lakehouse

# Include AWS SigV4 support for AWS Iceberg REST endpoints
cargo build --release -p danube-broker --features lakehouse-aws
```

## Testing

```bash
cargo test -p danube-iceberg
cargo test -p danube-broker --features lakehouse --bin danube lakehouse_startup_tests
```

---

**[Documentation](https://danube-messaging.com/)** · **[Issues](https://github.com/danube-messaging/danube/issues)**
