# AGENTS.md: danube-iceberg

Feature-gated lakehouse export: sealed WAL segments → Parquet → Iceberg tables. Compiled into the broker only with `--features lakehouse` / `lakehouse-aws`. Read ADR 0013.

## Entry points

- `src/lib.rs`: `LakehouseRuntime` (dedicated `danube-lakehouse` Tokio runtime, only created when configured). `start` and `shutdown` are async: never call `block_on` or drop the runtime from the broker's async code, Tokio panics.
- `src/worker.rs`, `src/segment_reader.rs`, `src/checkpoint.rs`: segment discovery, frame decoding, progress tracking. Offsets are `Option<u64>` (`None` = nothing exported yet), and committed offsets also live in the Iceberg snapshot summary (`danube.offsets`, see `table_manager.rs`).
- `src/metrics.rs`: `danube_lakehouse_*` metric names.
- `src/schema_resolver.rs`, `src/iceberg_schema.rs`, `src/schema.rs`: registry schemas → Arrow/Iceberg schemas, envelope fallback for schema-less topics.
- `src/writer.rs`, `src/table_manager.rs`, `src/catalog.rs`, `src/storage.rs`: Parquet writing and catalog commits.
- `src/config.rs`: runtime config (still a YAML file via `DANUBE_LAKEHOUSE_CONFIG`, an exception to ADR 0006).

## Invariants

- Read only sealed segments. Never hook into the dispatcher or producer path.
- All heavy work runs on the lakehouse runtime, not the broker runtime.
- Default (non-feature) builds must not depend on Arrow, Parquet or Iceberg.

## Pitfalls

- `src/catalog.rs` builds `rest`, `glue`, `s3tables` (and `none`); there is no `sql` catalog.
- Do not pass reserved properties such as `format-version` in `TableCreation.properties`: in-process catalogs (Glue, S3 Tables, memory) reject the table.
- Export needs segments in shared storage; with local-only cluster storage, nothing is exported.
- `--role lakehouse` nodes register as drained, so they receive no client topics.

## Tests

```bash
cargo test -p danube-iceberg                                                  # self-contained (memory catalog, local fs)
cargo test -p danube-broker --features lakehouse --bin danube lakehouse_startup_tests
```
