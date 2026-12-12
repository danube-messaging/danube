# Danube Iceberg

**Embedded Apache Iceberg lakehouse engine for Danube v2: continuously exports sealed WAL segments to Iceberg tables as Parquet files with column statistics.**

`danube-iceberg` is a library compiled into the `danube` binary with `--features lakehouse` (or `lakehouse-aws`). It runs on an isolated `danube-lakehouse` Tokio runtime, so Arrow/Parquet conversion never slows message delivery.

## Quick start

```bash
cargo build --release -p danube-broker --features lakehouse
danube cluster storage shared-fs --root /mnt/danube-shared     # or object-store
danube cluster lakehouse catalog --type rest \
  --property uri=http://polaris:8181/api/catalog --property warehouse=danube
danube topic lakehouse enable /default/orders                  # all partitions
danube cluster lakehouse status
```

Or declaratively with `danube apply`:

```yaml
lakehouse:
  catalog:
    type: rest
    properties:
      uri: http://polaris:8181/api/catalog
      warehouse: danube
  partition: day            # day (default), hour, none: for new tables
  topics:
    /default/orders: {}     # table "orders"
    /default/clicks:
      table: web_clicks
      partition: hour
```

The broker that owns a topic exports it. When a topic moves, its export moves with it and resumes from the committed offset. See `docker/lakehouse` for a runnable stack (Danube, MinIO, an Iceberg REST catalog and DuckDB).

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
   exported offset in the snapshot summary (`danube.offset.<topic>`)
  │
  ▼
Queryable in DuckDB, Trino, Spark, Snowflake, Athena
```

## Architecture & Guarantees

- **Workload Isolation (`LakehouseRuntime`):** Runs on a dedicated `danube-lakehouse` Tokio runtime with bounded worker threads. The runtime exists only while something is exported.
- **Owner exports, settings in Raft:** Settings live at `/cluster/config/lakehouse`. Every `--role all` broker checks them every 5s against the topics it owns and starts or stops workers. Segments are read through the broker's own storage.
- **Partitioned topics and time partitioning:** Every partition of a topic writes to one table, with a `partition_id` column. Every row has a `publish_ts` timestamp (UTC). New tables are partitioned by `day(publish_ts)` unless `partition` says `hour` or `none`.
- **Standalone YAML pipelines:** `DANUBE_LAKEHOUSE_CONFIG=/path/to/lakehouse.yaml` still works and takes precedence on that node (see Configuration). Dedicated `--role lakehouse` nodes register as `drained` and run only YAML pipelines.
- **Schema-Aware Conversion:** Resolves schemas from Danube's embedded Schema Registry (`json_schema`, `avro`) to emit typed Iceberg columns and per-column statistics, falling back to a structured envelope schema for schema-less topics.
- **Catalog Support:**
  - `rest`: Apache Iceberg REST Catalog (Polaris, Nessie, Tabular, Unity, AWS SigV4 REST endpoints with `--features lakehouse-aws`)
  - `glue`, `s3tables`: AWS Glue Data Catalog and S3 Tables (`--features lakehouse-aws`)
  - `none`: Parquet-only output, no catalog
- **Offsets committed with the data:** Each Iceberg commit records `topic → last exported offset` in the snapshot summary. A restarted worker resumes from it, so a crash between the commit and the checkpoint file does not duplicate a batch. Parquet-only mode (`catalog.type: none`) uses the checkpoint file alone (at-least-once). Run one exporter per topic: two writers on the same topic are not fenced.
- **Failure handling:** A segment that cannot be read is retried on the next poll, before later segments. A failed flush keeps its buffer and pauses reading until a retry succeeds. A corrupt segment exports its valid prefix and skips the rest.
- **Memory:** Each topic flushes at `target_parquet_size_mb` (default 64 MB of buffered payload) or `max_flush_interval_seconds`. All workers also share a 128 MiB soft cap: when the total is reached, they flush early.
- **Requires exported segments:** Export reads sealed segments from shared storage (`danube cluster storage shared-fs` or object storage). With local-only cluster storage, there is nothing to export. Latency is at least the segment export interval (300s) plus the flush interval.

## Configuration (YAML pipelines)

Only for `DANUBE_LAKEHOUSE_CONFIG`. Cluster-managed export needs none of this.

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
partition: day                       # day, hour, none (new tables)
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
cargo test -p danube-broker --features lakehouse --bin danube lakehouse
```

---

**[Documentation](https://danube-messaging.com/)** · **[Issues](https://github.com/danube-messaging/danube/issues)**
