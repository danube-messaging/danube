# 0013: Lakehouse export runs isolated from the hot path

**Status:** Accepted

## Decision

- `danube-iceberg` is a library compiled into the broker only with `--features lakehouse` (or `lakehouse-aws`).
- It reads **sealed segments** (never the live dispatch path), decodes WAL frames, resolves schemas from the registry (0011), writes ZSTD Parquet with column stats, and commits to an Iceberg catalog.
- It runs on a dedicated `danube-lakehouse` Tokio runtime with bounded threads, so Arrow/Parquet work cannot cause latency spikes in message delivery. The runtime exists only when `DANUBE_LAKEHOUSE_CONFIG` is set.
- Nodes can be dedicated with `--role lakehouse`; they register as drained and receive no client topics (0010).
- Schema-less topics use a fixed envelope (offset, publish_time, producer_name, routing_key, schema_id, schema_version, payload, attributes_json).

## Why

- Zero-ETL analytics without a separate connector cluster, and without hurting broker latency.

## Known drift

The runtime config is still a YAML file (`DANUBE_LAKEHOUSE_CONFIG`), an exception to 0006.

## Progress and delivery

- Each Iceberg commit records `topic → last exported offset` in the snapshot summary (`danube.offsets`), atomically with the data files. On start, a worker resumes from the later of that offset and its checkpoint file. Parquet-only mode (`catalog.type: none`) has only the checkpoint file and is at-least-once.
- Offsets live in the Iceberg table and the checkpoint file, never in Raft (0001).
- One writer per topic. Before committing, a worker drops offsets the table already holds, which narrows duplicates from a second writer but does not fence it: iceberg-rust rebases a conflicting commit instead of failing.

## Rules for changes

- Never call into lakehouse code from the dispatcher or the producer path.
- Keep it feature-gated: default builds must not pull Arrow/Parquet/Iceberg.
