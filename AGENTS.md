# AGENTS.md

Context for coding agents working on Danube. Read this first, then the `AGENTS.md` in the crate you are changing. Long-form rationale lives in [`docs/decisions/`](docs/decisions/README.md): open the relevant record before changing anything it covers.

## What Danube is

A messaging and event-streaming platform plus agent-coordination primitives, shipped as one Rust binary (`danube`). It has embedded Raft for metadata, a per-topic WAL for message data, and segments tiered to a shared filesystem or object storage. Requires no ZooKeeper, no BookKeeper, no JVM and no broker YAML.

## Repo map

- `danube-core`: shared types, protobuf/gRPC definitions, `MetadataStore` trait, topic paths, JWT helpers. Depends on nothing internal.
- `danube-raft`: embedded openraft + redb metadata store (`MetadataStore` impl, TTL keys, bootstrap/join).
- `danube-persistent-storage`: per-topic WAL, segment export to shared FS / object store, Valkey write buffer, recovery.
- `danube-schema`: schema registry logic (JSON Schema, Avro, simple types, compatibility, payload validation).
- `danube-client`: async Rust SDK (producer, consumer, lookup/redirect, agent primitives).
- `danube-edge`: MQTT gateway + WAL-backed replicator for `danube up edge`.
- `danube-iceberg`: feature-gated lakehouse export (sealed segments to Parquet + Iceberg).
- `danube-admin`: client-side CLI commands, connection/contexts, web console backend, MCP server.
- `danube-broker`: the `danube` binary. CLI root (`src/cli`), boot (`src/main.rs`), broker service, dispatcher, admin gRPC, security, load manager.

Dependency direction: `core` ← (`raft`, `schema`, `persistent-storage`, `client`) ← (`edge`, `iceberg`, `admin`) ← `broker`. Never add a dependency that points the other way.

## Commands

```bash
cargo build -p danube-broker                     # builds ./target/debug/danube
cargo test -p danube-broker --bin danube cli::   # CLI tree + `up` parsing (fast)
cargo test -p danube-admin --lib                 # client CLI, contexts, MCP units
cargo test --workspace --lib --bins              # all unit tests
cargo test --workspace --no-run                  # make sure integration tests compile
target/debug/danube up standalone --dry-run      # resolved node config, starts nothing
target/debug/danube up standalone                # local node on 127.0.0.1:6650
```

Integration tests under `*/tests/` need a running broker. End-to-end coverage lives in `.github/workflows/*-e2e.yml` (cli, security, failover, restart, rebalance, edge, write buffer, shared-fs topic move, lakehouse). For end-to-end AI agent validation (MCP + CLI), see [`agent_bench/AGENTS.md`](agent_bench/AGENTS.md).

## Releases

When asked to prepare or cut a release, follow [`docs/releasing.md`](docs/releasing.md) step by step: version bump in every crate, crates.io publish (core, then client), curated CHANGELOG with the release markers, push, tag, and the report, given right after the tag is pushed (do not wait for the release CI). The user decides the version and approves the CHANGELOG section before it is committed; ask before publishing, pushing or tagging.

## Dependencies

`Cargo.lock` is committed, and CI, releases and the Docker image build with `--locked`. Update dependencies on purpose (`cargo update`, or `cargo update -p <crate>`) in their own commit, then run Tier 1 and Tier 2. A `Cargo.toml` change must come with its `Cargo.lock` change.

## Before you commit or open a PR

Run `cargo fmt --all` (CI checks formatting). Then run the test tiers in [`docs/testing.md`](docs/testing.md) that match your change: how to start the brokers, which suites to run and how to clean up. Tier 1 is required for every code change. Tier 2 is required for changes to broker, client, storage, schema, Raft or core. Report the commands you ran and their results. If a tier fails or you could not run it, say so instead of committing as if it passed.

## Readability (it counts, also for code written by an agent)

Check the files you change, and refactor them as part of the change when you see one of these signs:

- **A file over about 1,000 lines** (for example `danube-broker/src/cli/up.rs`, `admin/topics_admin.rs`, `danube_service.rs`). Split it by responsibility into a module directory (`up.rs` -> `up/mod.rs`, `up/args.rs`, `up/summary.rs`), and move inline tests to a `*_test.rs` file (`#[path = "..._test.rs"] mod tests;`, as in `danube-edge`). Put new code for a new concern in a new file instead of growing a large one.
- **A function over about 80 lines, or nested more than three levels** (for example `run_session` in `danube-edge/src/mqtt/session.rs` before its split). Extract steps into named functions, one job each, so the top-level function reads as the outline of what happens.
- **Repeated blocks** that differ in one value: a helper or a table.
- **A comment explaining what a block does**: often the block wants to be a function with that name.

Keep a refactor in its own commit, behavior unchanged and tests green, before the commit that changes behavior. Do not refactor files you are not otherwise touching in the same PR: list them for a later PR instead.

## Invariants (do not break)

1. **Message payloads never go through Raft.** Raft holds metadata only, and per-message work must never write to it. Per-subscription progress is debounced (about 5s). See [0001](docs/decisions/0001-raft-for-metadata-only.md).
2. **A topic has exactly one owning broker.** Clients are redirected to the owner; brokers do not forward message data to each other. See [0002](docs/decisions/0002-single-owner-topics-and-elastic-scaling.md).
3. **Moving a topic never deletes its data.** Only an explicit `topic delete` (a delete marker under `/cluster/deleting/` addressed to the owner) removes stored messages. Topic markers carry an `id` and are written with compare-and-swap; never overwrite or delete one blindly. See [0002](docs/decisions/0002-single-owner-topics-and-elastic-scaling.md) and [0015](docs/decisions/0015-load-manager.md).
4. **The WAL is append-only.** Storage is reclaimed by whole segments, never by deleting individual messages. See [0004](docs/decisions/0004-append-only-wal-and-segment-retention.md).
5. **No startup YAML.** Node-local settings are `danube up` flags or env vars. Cluster-wide settings live in Raft and change via `danube cluster ...` or `danube apply`. One exception: an edge's MQTT mappings may come from `--edge-config FILE` (mappings only, checked strictly). See [0006](docs/decisions/0006-zero-yaml-configuration-layers.md).
6. **Intents expand once.** `--intent` is resolved into explicit settings when the topic is created and persisted. Never re-derive settings from the intent name later. See [0007](docs/decisions/0007-stream-intents.md).
7. **Optional dependencies stay optional.** Valkey, object storage, Prometheus and Iceberg must never become required to run a node.
8. **`unsafe` is forbidden** workspace-wide (`[workspace.lints]`).
9. **MQTT stays in edge mode.** Only `danube up edge` opens an MQTT listener. `up cluster` and `up standalone` never parse MQTT, and an edge node never joins the cloud Raft group. The gateway is ingest-only: no MQTT subscriptions, retained messages or QoS 2. See [0012](docs/decisions/0012-edge-gateway.md).
10. **CLI shape:** the clap tree lives in `danube-broker/src/cli` plus the `Args` structs in `danube-admin/src/cli`. Keep `cli::` tests green, and every command needs an `about` and examples.

## Key decisions (index)

- [0001](docs/decisions/0001-raft-for-metadata-only.md) Raft replicates metadata, not messages: leader bottleneck, N times write amplification, unbounded logs.
- [0002](docs/decisions/0002-single-owner-topics-and-elastic-scaling.md) Single-owner topics + tiered segments: moving a topic is a metadata change, so brokers scale in and out fast.
- [0003](docs/decisions/0003-valkey-write-buffer-optional.md) Valkey write buffer is optional: it covers the unexported WAL tail when a disk is lost. Not required.
- [0004](docs/decisions/0004-append-only-wal-and-segment-retention.md) Append-only WAL, segment retention. "Delete on ack" is planned, not built.
- [0005](docs/decisions/0005-embedded-openraft-redb.md) Embedded openraft + redb instead of etcd or ZooKeeper.
- [0006](docs/decisions/0006-zero-yaml-configuration-layers.md) Config layers: flags, Raft, manifest, break-glass recovery file.
- [0007](docs/decisions/0007-stream-intents.md) Stream intents: workload presets expanded at creation.
- [0008](docs/decisions/0008-dual-dispatch.md) Non-reliable (memory) and reliable (WAL) dispatch side by side.
- [0009](docs/decisions/0009-security-architecture.md) Security: auth mode fixed at startup, JWT + RBAC in Raft, auto-TLS CA encrypted in Raft.
- [0010](docs/decisions/0010-load-manager-and-voter-cap.md) Raft voter cap with learners.
- [0011](docs/decisions/0011-embedded-schema-registry.md) Schema registry embedded, state in Raft, served on the broker port.
- [0012](docs/decisions/0012-edge-gateway.md) Edge consolidates MQTT into one ingest topic per edge node; MQTT runs only in edge mode, ingest-only.
- [0013](docs/decisions/0013-lakehouse-isolation.md) Lakehouse export reads sealed segments on an isolated runtime.
- [0014](docs/decisions/0014-single-binary-cli-and-mcp.md) One binary, one CLI tree, MCP with guardrails.
- [0015](docs/decisions/0015-load-manager.md) Load manager: four settings, one planner, broker state, assignment and recovery.

## Known pitfalls

- A new subscription starts at the **end** of a reliable topic by default: start consumers before producers in tests and examples, or use `InitialPosition::Earliest` (`--initial-position earliest`) when the test needs the messages published before it.
- A consumer with no open stream and no health check for 30s (`CONSUMER_EXPIRY`) is removed from its subscription; `Consumer::close()` removes it at once. A fail-over standby takes over only while its stream is open, and the first consumer to open a stream is the active one, not the first to subscribe.
- With local cluster storage, `topic move`, `topic unload` and `broker unload` refuse to move reliable topics without `--force`, and `broker rebalance` leaves them out. Tests that move topics need shared storage (`danube cluster storage shared-fs`) or `--force`.
- Only the Raft leader answers `broker balance`, `broker rebalance`, `topic move`, `cluster load-manager` changes and `cluster node add|promote|remove`. Other brokers refuse with the leader's admin address in the `OWNER_ADMIN_ADDR_METADATA` header; the CLI follows it, a raw gRPC client must do it itself.
- `danube produce -r` only matters when the topic is auto-created. An existing topic's dispatch strategy wins; the broker only rejects a reliable producer on a non-reliable topic.
- A `--join` node only opens its shared `--listen` port after it becomes a member, so it needs `--admin-listen` for `danube cluster node add`.
- Every data dir records its mode in `danube-node.json`; tests must not reuse a dir across modes.
- Consumer RPCs (`subscribe`, `receive_messages`, `ack`, `nack` and the agent RPCs) authorize against the topic, so cluster, namespace and topic bindings all apply.
- Multi-node `--auth auto-tls` needs `ca.pem`, `ca-key.pem` and `jwt.secret` copied into `{data_dir}/tls/` before first start; `danube up` refuses `--seed-nodes`/`--join` without them.
- `danube cluster export-config` redacts secrets unless `--include-secrets` is given. A redacted file is rejected by `--recovery-config`. MCP never requests secrets.
- Some READMEs and `danube_positioning.md` can lag behind the code. The code and `docs/decisions/` are the source of truth.

## When you change X, also update Y

- **How tests are run** (new suites, ports, broker setup): `docs/testing.md` and the matching workflow.
- **CLI flags or commands:** the `cli::` tests, `.github/workflows/*`, `Makefile`, `docker/`, `README.md`, `CHANGELOG.md` (Unreleased), and the docs repo (`danube-docs`, especially `getting-started/the-danube-cli` and `reference/broker-configuration`).
- **Metadata paths:** `danube-docs` `architecture/metadata-paths`.
- **MCP tools or prompts:** `danube-admin/src/mcp`, and `admin/mcp` in the docs.
- **Intents, failure policies, storage modes:** the matching ADR and the concepts/durability docs.
- **A decision listed above:** update or supersede its ADR in the same PR.

## Writing style (docs, help text, CHANGELOG)

Short sentences, lead with an example, lists instead of wide tables, no em dashes ("—"); use "-", "," or ":". Documentation lives in the separate `danube-docs` repo (Astro Starlight).

