# 0013: Lakehouse export runs isolated from the hot path

**Status:** Accepted (amended: cluster-managed export, settings in Raft)

## Decision

- `danube-iceberg` is a library compiled into the broker only with `--features lakehouse` (or `lakehouse-aws`).
- It reads **sealed segments** (never the live dispatch path), decodes WAL frames, resolves schemas from the registry (0011), writes ZSTD Parquet with column stats, and commits to an Iceberg catalog.
- It runs on a dedicated `danube-lakehouse` Tokio runtime with bounded threads, so Arrow/Parquet work cannot cause latency spikes in message delivery. The runtime exists only while something is exported.
- Schema-less topics use a fixed envelope (offset, publish_time, producer_name, routing_key, schema_id, schema_version, payload, attributes_json). Every row also gets `publish_ts` (timestamp, UTC) and, for partitioned topics, `partition_id`.
- A table keeps the mode it was created in. An envelope table (its `payload` column is required) stays in envelope mode when the topic is later bound to a schema, because typed rows cannot fill that column. Typed columns for such a topic need a new table; moving an existing envelope table to typed columns is not built.

## Cluster-managed export

```bash
danube cluster lakehouse catalog --type rest --property uri=http://polaris:8181/api/catalog --property warehouse=danube
danube topic lakehouse enable /default/orders
danube cluster lakehouse status
```

- Settings are one document in Raft at `/cluster/config/lakehouse`: catalog, defaults (partitioning, file size, flush and poll intervals) and the exported topics. They change through the CLI, the admin gRPC API or the `lakehouse:` section of `danube apply`. No YAML (0006).
- **The owner exports.** Every broker with `--role all` runs a supervisor that, every 5s, compares the settings with the topics it owns and starts or stops export workers. Moving a topic (0002, 0010) moves its export: the old owner flushes and stops, the new owner resumes from the committed offset.
- Segments are read through the broker's own storage (`StorageFactory`), so export follows the cluster storage mode and branched topics. With local-only storage nothing is exported, and the status says so.
- **Partitioned topics** export every partition into one table. Each partition is its own worker with its own offset.
- New tables are partitioned by `day(publish_ts)` by default (`hour` or `none` per cluster or per topic). The spec is fixed when the table is created.
- Catalog secrets are stored in Raft like other cluster secrets and are redacted in `show` output.
- `DANUBE_LAKEHOUSE_CONFIG` (YAML) still works and takes precedence on the node where it is set: that node runs the listed pipelines and ignores the Raft settings. `--role lakehouse` nodes (drained, no client topics) run only YAML pipelines.

## Why

- Zero-ETL analytics without a separate connector cluster, and without hurting broker latency.
- Owner-runs-export keeps one writer per topic without a second placement system, and scales with the brokers.

## Progress and delivery

- Each Iceberg commit records the exported offset of its topic or partition in the snapshot summary (`danube.offset.<topic>`), atomically with the data files. On start, a worker resumes from the later of that offset and its checkpoint file. Parquet-only mode (`catalog.type: none`) has only the checkpoint file and is at-least-once.
- Offsets live in the Iceberg table and the checkpoint file, never in Raft (0001).
- One writer per topic. Before committing, a worker drops offsets the table already holds, which narrows duplicates during an ownership hand-over but does not fence a second writer: iceberg-rust rebases a conflicting commit instead of failing.
- Export latency is at least the segment export interval (segments reach shared storage every 300s by default) plus the flush interval.

## Rules for changes

- Never call into lakehouse code from the dispatcher or the producer path.
- Keep it feature-gated: default builds must not pull Arrow/Parquet/Iceberg. A broker without the feature still stores and shows the settings.
- Never re-derive table settings from defaults after creation: partitioning and schema evolve only through Iceberg.
