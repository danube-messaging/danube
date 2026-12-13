# AGENTS.md: danube-edge

MQTT v3.1.1/v5.0 gateway and WAL-backed replicator behind `danube up edge`. Read ADR 0012.

## Entry points

- `src/edge_service.rs`: wiring of the MQTT server, local WAL ingestion and the replicator.
- `src/config.rs`: `EdgeConfig::zero_yaml` (flags only) and topic mappings. The default mapping is `/{edge-name}/ingest`.
- `src/mqtt/` (`server.rs`, `session.rs`, `bridge.rs`, `ingester.rs`): MQTT protocol handling and the bridge to Danube messages (attributes `mqtt.topic`, `edge.node_id`, `mqtt.*` for v5 properties).
- `src/replicator/`: streams local WAL data to the cloud cluster with checkpoints (`/edge/checkpoints/...`).
- `src/readiness.rs`: topic readiness. PUBACK is held back until a topic is provisioned.
- `src/registration.rs`: registration retry (heartbeat loop) and the local readiness cache that makes an offline reboot work. Registration counts as done only when no topic was rejected (`RegisterEdgeResult::failed_topics`): heartbeats never revisit a rejected topic. A heartbeat `SchemaUpdated` resolves the topic (`mark_schema_resolved`), also when it had no schema before. Keep the edge usable without the cloud: never make MQTT ingest wait for a cloud call.

## Invariants

- MQTT lives only here and in the edge boot path. Never wire this crate or `mqtt-frame` into `up cluster` or `up standalone`, and never make an edge node a cloud Raft member (ADR 0012).
- Ingest only: SUBSCRIBE is rejected (SUBACK `0x80`), UNSUBSCRIBE gets UNSUBACK. No retained messages, MQTT subscriber queues or QoS 2: a QoS 2 PUBLISH closes the session (v5 DISCONNECT `0x9B`), a v5 retained PUBLISH too (`0x9A`, CONNACK says retain is unavailable).
- `src/mqtt/session.rs` protocol rules: CONNECT within 10 s, one session per client id (a reconnect takes over, v5 `0x8E`), v5 CONNACK advertises max QoS 1 / no retain / max packet size / 64 topic aliases, and every server-side close on v5 sends DISCONNECT with its reason code. Tests: `session_test.rs` (raw packets over TCP).
- Device topics are consolidated. Never create one cloud topic per device or per MQTT topic.
- QoS 1 PUBACK is sent only after the message's WAL batch is synced (`CommitTicket` in `mqtt/ingester.rs`, fsync by default, `--mqtt-durability os-cache` by flag). Never send PUBACK before the ticket resolves `Ok`, and keep PUBACKs in PUBLISH order (`mqtt/session.rs` writer task). ADR 0012.
- One flusher writes the buffers (natural batching, `flush_lock`); do not hold the buffer lock across a WAL write.
- Replication is resumable from checkpoints and must not duplicate or skip offsets. The checkpoint is the last replicated offset, `None` when nothing was sent: resume at `CheckpointStore::resume_offset` (offset 0 is a real checkpoint).
- Full disk (`src/disk.rs`): below `--min-free-disk` the ingester refuses (`IngestError::DiskFull`, no PUBACK for QoS 1, QoS 0 dropped). Never delete or skip unreplicated data to make room.
- Mappings: `--edge-config FILE` is parsed by `src/mapping_file.rs` (strict: unknown keys, bad patterns, foreign or dynamic topics, bad `$n` captures are errors, all reported at once). A `--recovery-config` stays lenient. A removed mapping's topic is drained at boot (`src/replicator/drain.rs`: declared in `RegisterEdge` and replicated until its checkpoint reaches the WAL end it had at boot); never drop a topic that still has unreplicated messages.
- WAL retention on the edge: `CheckpointStore` is the storage factory's `RetentionFloor` (set in `EdgeService::new`), so a WAL file is removed only when every message in it is at or below the replication checkpoint. A topic that is never replicated is never trimmed. Edge storage defaults: `StorageConfig::edge` in `danube-broker/src/storage_configuration.rs`.
- No Danube producers or consumers on an edge: `danube-broker/src/broker_server.rs` refuses producer, consumer and discovery RPCs on edge nodes. MQTT topics have no broker-side topic; the ingester writes the WAL directly.
- Device security (`src/mqtt/auth.rs`, `src/mqtt/tls.rs`): authenticate right after CONNECT, before CONNACK, and check `Device::may_publish` on every PUBLISH, after topic-alias resolution and before routing. v5 gets PUBACK `0x87`; v3.1.1 closes (never a success PUBACK for a refused message). The `{id}` of `--mqtt-allowed-topics` is one literal level: refuse identities with `/`, `+`, `#`, and empty ones; the rule's syntax is checked at start (`validate_topic_filter`). A `jwt` session must end at the token's `exp` (`Device::time_left`, a branch of the session's `select!`), whatever keep-alives arrive. Secrets in config structs are `danube_core::secret::Secret`, so `Debug` never prints them; use `.expose()` only where the value is sent. Device tokens use `--mqtt-jwt-secret`, never the cluster's JWT secret. The session registry key includes the identity, so another device cannot take a session over. The TLS handshake runs in the session task, bounded by `CONNECT_TIMEOUT` and shutdown, never in the accept loop. ADR 0012.
- Metric labels are bounded: Danube topics, `_unmapped` or `_session`, never device topics (`src/mqtt/metrics.rs`).

## Pitfalls

- The cloud namespace for the edge must exist before replication starts.
- Test certificates for MQTT TLS live in `src/mqtt/testdata` (see its README). `scripts/edge-e2e/mqtt_pub.py` is a stdlib MQTT client for CI (TLS, mTLS, JWT); the security-e2e workflow (Phase 3) runs it against a real edge.
- The cloud client trusts no system roots: a TLS cluster needs `--cloud-ca-cert` (`CloudTls` in `src/config.rs`, applied in `replicator/cluster_client.rs` before the token, since `with_token` keeps an existing TLS config). Test client certificates must be X.509 v3; rustls rejects v1 (`UnsupportedCertVersion`).
- An edge node uses the same default ports as a broker (6650, 7650), so pick others when running next to a local cluster.
- With an enforce schema policy, invalid messages get reason code 0x99 on MQTT v5. On v3.1.1 they get a normal PUBACK and are dropped.

## Tests

```bash
cargo test -p danube-edge --lib
cargo test -p danube-edge --test edge_replication_basic -- --ignored   # MQTT in, cloud out; needs a cloud broker + edge
cargo test -p danube-edge --test mqtt_smoke -- --ignored               # real MQTT v3.1.1 + v5.0 through the edge
```

