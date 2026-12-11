# AGENTS.md: danube-iceberg

Feature-gated lakehouse export: sealed WAL segments → Parquet → Iceberg tables. Compiled into the broker only with `--features lakehouse` / `lakehouse-aws`. Read ADR 0013.

## Entry points

- `src/lib.rs`: `LakehouseRuntime` (dedicated `danube-lakehouse` Tokio runtime, only created when something is exported). Two modes:
  - embedded: `new_embedded` + `reconcile(settings, targets)`, driven by the broker supervisor in `danube-broker/src/lakehouse.rs` from the Raft document `/cluster/config/lakehouse`;
  - YAML: `start(Config)` from `DANUBE_LAKEHOUSE_CONFIG`.
  `start`, `reconcile` and `shutdown` are async: never call `block_on` or drop the runtime from the broker's async code, Tokio panics.
- `src/source.rs`: where segments come from. `LocalSegmentSource` (embedded, through the broker's `StorageFactory`) or `RemoteSegmentSource` (YAML, gRPC + object store).
- `src/worker.rs`, `src/segment_reader.rs`, `src/checkpoint.rs`: segment discovery, frame decoding, progress tracking. Offsets are `Option<u64>` (`None` = nothing exported yet), and committed offsets also live in the Iceberg snapshot summary (`danube.offset.<topic>`, see `table_manager.rs`).
- `src/metrics.rs`: `danube_lakehouse_*` metric names.
- `src/schema_resolver.rs`, `src/iceberg_schema.rs`, `src/schema.rs`: registry schemas → Arrow/Iceberg schemas, envelope fallback for schema-less topics.
- `src/writer.rs`, `src/table_manager.rs`, `src/catalog.rs`, `src/storage.rs`: Parquet writing and catalog commits.
- `src/writer.rs` also splits batches by the table's partition spec (`day`/`hour` of `publish_ts`, added by `schema::append_export_columns`).
- `src/config.rs`: YAML config types, also reused for the embedded settings.

## Invariants

- Read only sealed segments. Never hook into the dispatcher or producer path.
- All heavy work runs on the lakehouse runtime, not the broker runtime.
- Default (non-feature) builds must not depend on Arrow, Parquet or Iceberg.

## Pitfalls

- `src/catalog.rs` builds `rest`, `glue`, `s3tables` (and `none`); there is no `sql` catalog.
- Do not pass reserved properties such as `format-version` in `TableCreation.properties`: in-process catalogs (Glue, S3 Tables, memory) reject the table.
- Export needs segments in shared storage; with local-only cluster storage, nothing is exported.
- `--role lakehouse` nodes register as drained, so they receive no client topics, and run only YAML pipelines.
- Partitioned topics: each `-part-N` is its own worker writing to the shared table; offsets are per partition (`danube.offset./ns/topic-part-N`).
- Partitioning is fixed at table creation; changing the setting affects new tables only.

## Tests

```bash
cargo test -p danube-iceberg                                                  # self-contained (memory catalog, local fs)
cargo test -p danube-broker --features lakehouse --bin danube lakehouse          # startup, spec, targets
cargo test -p danube-broker --bin danube desired_state cli::                     # apply manifest, CLI tree
```
