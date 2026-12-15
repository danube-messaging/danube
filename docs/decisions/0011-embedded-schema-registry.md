# 0011: Embedded schema registry

**Status:** Accepted (revised for registry v2)

## Decision

- The schema registry is part of the broker (`danube-schema` logic, served by `danube-broker` on the same port as client gRPC, 6650).
- State lives in Raft, written atomically with a compare-and-swap transaction (`MetadataStore::transaction`):
  - `/schemas/{subject}/metadata`: id, type, compatibility mode, and a small index of versions (fingerprint, deleted flag).
  - `/schemas/{subject}/versions/{v}`: one version, with the schema text exactly as registered.
  - `/schemas/_index/by_id/{id}`: schema id to subject.
  - `/schemas/_global/next_schema_id`: id counter.
- A `schema_id` names a subject; messages carry `(schema_id, schema_version)`. Readers cache by that pair.
- Supported types: `json_schema`, `avro`, `string`, `number` (UTF-8 decimal text), `bytes`. Protobuf is not supported.
- Compatibility modes: `none`, `backward` (old messages are valid under the new schema), `forward` (the reverse), `full` (both). JSON Schema uses a subset check; Avro uses schema resolution. What cannot be proven compatible is reported as incompatible.
- Deletes are soft by default: the version stays readable by id and version, so stored messages stay decodable. A permanent delete of a subject (or its last version) that topics or edges use needs `force`.
- A topic's binding is `/schema_bindings/{namespace}/{topic}` (subject, validation policy, payload validation), stored once on the base topic of a partitioned topic. Any broker can change it; the owner applies it through a watch on `/schema_bindings/`. The prefix holds only bindings, so the watch never sees per-topic cursor or producer traffic under `/topics/`. Producers never bind a topic.
- Per-topic validation policy: `none`, `warn` (log, never reject), `enforce` (reject with `InvalidArgument`).
- RBAC: reads need any data-plane permission or `ReadSchema`; changes need `ManageSchema` on the subject (`schema_subject` scope) or the topic.
- `danube topic schema infer` (and the MCP tool) samples live messages and proposes a JSON Schema.

## Why

- No separate registry service to deploy, secure and keep consistent.
- Schemas are replicated and versioned with the rest of the cluster state.
- The lakehouse export (0013) and edge validation reuse the same schemas.
- Returning the registered text unchanged keeps every reader (clients, edge, lakehouse) on one format.

## Rules for changes

- Schema bodies are small (at most 256 KiB) and change rarely, which is fine for Raft (0001). Never store per-message schema data.
- Write registry state only through transactions; never overwrite metadata blindly.
- Changing compatibility mode requires `ManageSchema`.
