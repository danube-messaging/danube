## Unreleased

### Edge MQTT gateway

* **MQTT v5 devices can connect.** The gateway's v5 `CONNACK` was missing a required field, so v5 clients (for example `rumqttc`, `mosquitto_pub -V 5`) hung at connect; only v3.1.1 worked. Fixed by moving to `mqtt-frame` 0.2, which also rejects malformed packets with an error instead of a panic.
* A real-MQTT test (v3.1.1 and v5.0, device to edge to cluster) now runs in the edge CI workflow.
* **Edge nodes need the `Replicate` permission on clusters with auth.** Before, any valid token could register any edge name and write into any topic through edge replication. Now registration and heartbeats need `Replicate` on namespace `/{edge-name}`, and replicated data needs it on each topic, which must be one the edge registered. Clusters without auth are not affected.
  ```bash
  danube auth role create edge-replicator --permissions Replicate
  danube auth binding create plant-7-edge --principal-type service_account \
    --principal-name plant-7 --roles edge-replicator --scope namespace --resource plant-7
  ```
* A replicated batch with a malformed message is refused instead of ending the replication stream with a panic.
* **QoS 1 `PUBACK` now means the message is on the edge disk.** Before, the edge acknowledged a message as soon as it was buffered in memory, so a crash or power loss could lose acknowledged messages. Now `PUBACK` follows the WAL write and its `fdatasync`. If the write fails, no `PUBACK` is sent and the device retries. For slow disks, `--mqtt-durability os-cache` acknowledges after the OS cache write (survives a crash, not a power loss).
  ```bash
  danube up edge --data-dir ./edge --name plant-7 --cloud-endpoint http://cloud:6650 \
    --mqtt-durability os-cache
  ```
* Writes start as soon as a message arrives and batch up under load, so `PUBACK` latency stays low (about 1.5 ms per message one at a time in local tests), instead of waiting for a batch timer. `mqtt.ingestion.batch_timeout_ms` is now only a fallback.
* On SIGTERM the edge writes buffered MQTT messages and sends their `PUBACK`s before it exits. Before, nothing triggered that flush.
* **Edges send fewer, larger batches to the cluster**, so one cluster can serve many edges. A batch now goes out at 1000 messages, about 1 MiB, or 2 s after its oldest message, whichever comes first (was 100 messages, or 1 s without a new message). 20,000 MQTT messages now reach the cluster in 20 batches instead of 200, and a slow, steady stream no longer waits for a full batch: it arrives within about 2 s. Tune with `replicator.batch_size`, `replicator.batch_timeout_ms` and the new `replicator.max_batch_bytes`.
* **Custom MQTT mappings from a file: `danube up edge --edge-config FILE`.** Read once at startup; to change the mappings, edit the file and restart the edge. The file holds only `topic_mappings`, and is checked strictly: unknown keys, bad MQTT patterns, topics outside `/{edge-name}/`, duplicate patterns, braces in a pattern (use `+`), an empty `schema_subject`, bad `$n` captures, and mappings to one topic that disagree on schema or validation stop the edge, with every problem listed. `--dry-run` checks a changed file and prints the mappings. It wins over mappings in `--recovery-config`; without it, all MQTT goes to `/{edge-name}/ingest` as before.
  ```yaml
  # /etc/danube/plant-7.yaml
  topic_mappings:
    - mqtt_pattern: "sensors/+/telemetry"
      danube_topic: "/plant-7/telemetry"
      schema_subject: "telemetry-events"
      validation_policy: enforce
      extract_attributes: { device_id: "$1" }
  ```
  ```bash
  danube up edge --data-dir /var/lib/danube-edge --name plant-7 \
    --cloud-endpoint https://cloud:6650 --edge-config /etc/danube/plant-7.yaml
  ```
* **A removed mapping no longer strands messages.** Before, the edge replicated only the topics of its current mappings, so messages of a topic whose mapping was removed stayed on the edge disk. Now the edge replicates such a topic at boot until all its messages are in the cloud, then stops.
* **See the edge fleet from the cluster: `danube edge list | status | remove`.** Any cluster broker answers, from the edge registry in Raft. `remove` forgets a decommissioned edge and keeps its cloud topics; an edge that is still online needs `--force`. MCP gains the read-only tools `list_edges` and `edge_status`.
  ```bash
  danube edge list
  # NAME     STATE    LAST SEEN   TOPICS   CONFIG
  # plant-7  online   6s ago           1        1
  danube edge status plant-7
  ```
* New edge metrics: `edge_replicator_batches_sent_total`, `edge_replicator_messages_sent_total`, `edge_replicator_batch_errors_total` and `edge_replicator_connected` (per topic: 1 after a batch is acknowledged, 0 after a failed attempt).
* **Edge heartbeats write to Raft at most once every 5 minutes per edge**, instead of every 30 s. The cluster stores an edge's last-seen time only when the stored one is 5 minutes old, so hundreds of edges no longer add steady Raft load. Registration and schema changes are still written at once.
* **Replicated batches no longer write to Raft.** The cluster wrote a dedup marker to Raft for every edge batch. Now the topic's owner keeps it in memory and rebuilds it from the new `edge.offset` attribute of the topic's last message. Resent messages are filtered one by one, so a resend with different batch boundaries no longer writes duplicates.
* **An edge that starts without the cloud now works.** Before, if the cloud was unreachable at boot, every MQTT topic stayed not ready until a restart, even after the WAN came back, because nothing retried the registration. Now the edge retries in the background, and caches the last confirmed registration locally, so a reboot during an outage keeps accepting MQTT into the edge WAL and replicates once the cloud is back. A topic without a schema is accepted offline even on a first boot.
* **MQTT protocol fixes in the edge gateway:**
  * A connection must send `CONNECT` within 10 s, so idle sockets cannot use up `max_connections`.
  * A device that reconnects with the same client id replaces its old session instead of running next to it.
  * MQTT v5 `CONNACK` now tells clients what the gateway supports (QoS 1, no retained messages, the maximum packet size, 64 topic aliases), and assigns a client id when the client sent none.
  * MQTT v5 topic aliases work.
  * QoS 2 publishes are refused (v5 `DISCONNECT 0x9B`) instead of leaving the device waiting forever. A v5 retained publish is refused too (`0x9A`); on v3.1.1 the retain flag is ignored, as before.
  * `UNSUBSCRIBE` gets an `UNSUBACK`, and an oversized packet gets v5 `DISCONNECT 0x95`. On v5, every close by the gateway now sends `DISCONNECT` with a reason code.
  * Payloads are no longer copied on the way to the WAL.
* **The edge WAL is trimmed once replicated.** Before, an edge never removed WAL files, so even a healthy, always-online edge filled its disk. Now a WAL file is removed once all of its messages are in the cloud, after a short history (1 hour, at most 1 GiB per topic); unreplicated messages are never removed. Edge WAL files rotate at 64 MiB or hourly, so space comes back soon after replication. `danube up edge --dry-run` shows the policy.
* **A full edge disk refuses new messages instead of failing.** Below a free-space reserve on the WAL disk, QoS 1 publishes get no `PUBACK` (devices retry) and QoS 0 publishes are dropped and counted (`reason="disk_full"`). Unreplicated data is never deleted. Set the reserve with `danube up edge --min-free-disk 2GiB` (or a percentage, default `5%`, env `DANUBE_EDGE_MIN_FREE_DISK`; without the flag, `mqtt.min_free_disk` of a `--recovery-config` applies). New metrics: `edge_wal_disk_free_bytes`, `edge_wal_disk_total_bytes`, `edge_wal_disk_low`, and `edge_wal_head_offset` / `edge_replicated_offset` per topic (their difference is the unreplicated backlog).
* **Edge nodes refuse Danube producers and consumers.** MQTT is the only way into an edge, and the cluster the only way out; the edge's port answers producer, consumer and topic-lookup calls with "edge nodes ingest MQTT only". This removes the start-up warning about local MQTT topics and the "No topics found" error local consumers used to get.
* **`danube_subscription_lag_messages` keeps updating when no consumer is connected.** For shared and key-shared subscriptions the metric froze at its last value once the last consumer left, so a backlog building up with nobody consuming was invisible (exclusive and fail-over were already right).
* **Edge registration recovers without a restart.** An edge started before its cloud namespace existed kept the rejected topics not ready until restarted; it now retries registration until every topic is accepted. A schema registered (or removed and re-created, even with the same content) after the edge registered now makes the topic ready at the next heartbeat.
* **Edge shutdown no longer waits for idle sockets.** A connection that had not sent `CONNECT` held SIGTERM up for 10 s.
* **Edge replication no longer resends offset 0 after a restart.** A checkpoint at offset 0 was read as "nothing replicated yet".
* `mqtt_messages_dropped_total` reports `reason="not_ready"` for topics that are not ready yet (was `transient_error`).
* **Edge MQTT metrics no longer grow with the number of devices.** `mqtt_messages_received_total` and `mqtt_messages_dropped_total` were labeled with each device's MQTT topic, one time series per device. The `topic` label is now the mapped Danube topic, `_unmapped` or `_session`. The MQTT topic stays on each message (`mqtt.topic`).
* **Edges can reach TLS clusters.** The edge trusted no CA, so it could not connect to a cluster started with `--auth tls` or `auto-tls`. New `danube up edge` flags: `--cloud-ca-cert` (the CA that signed the cluster certificate; for a public CA, the system bundle), and `--cloud-tls-cert` with `--cloud-tls-key` for mTLS. Env: `DANUBE_CLOUD_CA_CERT`, `DANUBE_CLOUD_TLS_CERT`, `DANUBE_CLOUD_TLS_KEY`; a `--recovery-config` can set `edge.tls`. Connection errors now name their cause (for example an unsupported certificate) instead of a bare "transport error".
  ```bash
  danube up edge --data-dir ./edge --name plant-7 --cloud-endpoint https://cloud:6650 \
    --cloud-ca-cert ca.pem --cloud-token "$EDGE_TOKEN"
  ```
* **Edge MQTT over TLS, and device authentication.** Before, any device that reached port 1883 could publish to any mapped topic, in clear text.
  * `--mqtt-tls-cert` and `--mqtt-tls-key` turn on MQTT over TLS (port 8883 unless `--mqtt-listen` is given). With `--mqtt-tls-ca`, every device must present a certificate signed by that CA.
  * `--mqtt-auth jwt`: devices send a Danube JWT as the CONNECT password, signed with `--mqtt-jwt-secret` (a secret of their own, never the cluster's). `--mqtt-auth mtls`: the device certificate is the credential. Bad credentials get CONNACK `0x04` (v3.1.1) or `0x86` (v5).
  * `--mqtt-allowed-topics 'devices/{id}/#'` limits each device to its own topics; `{id}` is the token subject or the certificate CN (else its first DNS SAN). A publish outside gets v5 PUBACK `0x87`; on v3.1.1 the connection closes.
  * Each message carries the device identity as `mqtt.identity`, and a device can no longer end another device's session by reusing its client id.
  * A `jwt` session ends when its token expires (v5 `DISCONNECT 0x87`); the device reconnects with a new token. A token or certificate with an empty identity is refused (CONNACK `0x05`/`0x87`), and an empty certificate CN falls back to the DNS SAN.
  * A malformed `--mqtt-allowed-topics` stops the edge at start (for example `devices/#/temp`, which would have allowed all of `devices/`).
  * `danube up edge` warns when MQTT accepts any device on a non-loopback address, or when tokens would cross the network in clear text.
  ```bash
  danube up edge --data-dir ./edge --name plant-7 --cloud-endpoint https://cloud:6650 \
    --cloud-ca-cert ca.pem --cloud-token "$EDGE_TOKEN" \
    --mqtt-tls-cert mqtt.pem --mqtt-tls-key mqtt-key.pem --mqtt-tls-ca devices-ca.pem \
    --mqtt-auth mtls --mqtt-allowed-topics 'devices/{id}/#'
  ```
* JWT secrets and tokens held in configuration (`--jwt-secret`, `--cloud-token`, `--mqtt-jwt-secret`, the cluster JWT secret) print as `<redacted>` in debug output.
* Edge batches are written only by the topic's owner. Another broker answers `Unavailable` and the edge looks up the owner again. Before, any broker the edge reached wrote the batch into a WAL of its own.

<!-- v0.20.0 START -->
## v0.20.0 - 2026-12-12

**Topics become Apache Iceberg tables with two commands, managed by the cluster. Plus storage settings that every broker reliably applies, and a security refresh.**

### 🧊 Iceberg export, managed by the cluster

```bash
danube cluster lakehouse catalog --type rest --property uri=http://polaris:8181/api/catalog
danube topic lakehouse enable /default/orders
```

* **Configure once, no YAML.** `danube cluster lakehouse` and `danube topic lakehouse` set up the export for the whole cluster. The broker that owns a topic exports it, and topics with a schema get typed columns you can query from Spark, Trino, DuckDB or Snowflake.
* **Correct export.** No duplicate or missing rows, and the export resumes where it stopped after a restart or a topic move.
* **Try it locally** with [`docker/lakehouse`](docker/lakehouse/README.md).

### 💾 Storage settings every broker applies

* A broker could silently stay on local storage after `danube cluster storage object-store`. This is fixed, failed settings are retried, and `danube cluster storage show` lists each broker's state.

### 🔒 Security

* Schemas can no longer make the broker read local files or call internal URLs through external `$ref`s.
* TLS now uses `aws-lc-rs`, with post-quantum key exchange for clients that support it, and dependencies are updated to patched versions.

### ⚠️ Upgrade notes

* **Rust client:** building `danube-client` now needs a C compiler (for `aws-lc-rs`). Go, Java and Python clients need no change.
* **Schemas with external `$ref`s** are rejected: copy the referenced definition into the schema.
* **Lakehouse YAML (`DANUBE_LAKEHOUSE_CONFIG`):** a token or `https://` address now needs `broker.tls_ca`, and Parquet-only output moves to `{prefix}/{namespace}/{table}/`.
<!-- v0.20.0 END -->

<!-- v0.19.0 START -->
## v0.19.0 - 2026-12-06

**Stateless MCP `2026-07-28`, earliest subscription start, delivery attempt counts, and cleaner consumer fail-over and topic deletion.**

### 🤖 Stateless MCP `2026-07-28` (`rmcp 3.12`)

* **Stateless discovery and sessionless HTTP `/mcp`.** `danube mcp` now implements MCP `2026-07-28` (`server/discover`), returning direct JSON over `/mcp` with no in-memory session state.
* **Server identity and tool annotations.** Advertises `name: "danube"`, usage instructions, and `ToolAnnotations` (`readOnlyHint`, `destructiveHint`, `idempotentHint`) on all 71 tools.

### ⏮️ Earliest start position for new subscriptions ([#263](https://github.com/danube-messaging/danube/issues/263))

```bash
danube consume /default/orders -s orders-workers --initial-position earliest
```

* **Read history from the oldest retained message.** Use `InitialPosition::Earliest` (`--initial-position earliest`) on reliable topics so new subscriptions receive messages published before they subscribed across all tiers and partitions.
* **Creation-time only.** Existing subscriptions keep their cursor and `Latest` remains the default; non-reliable topics reject `Earliest` with `FailedPrecondition`.

### 🔁 Per-message delivery counts ([#264](https://github.com/danube-messaging/danube/issues/264))

* **Retry visibility on `StreamMessage`.** `delivery_count` reports `1` on first delivery and increments on nacks, ack timeouts, or consumer disconnects (`danube consume -o jsonl` prints it too).
* **Key-Shared count continuity.** Unacked messages reclaimed from a departing Key-Shared consumer preserve their delivery count against `max_redelivery_count`.

### 🛠️ Reliability, cleanup & diagnostics fixes

* **Clean fail-over hand-over and immediate close ([#261](https://github.com/danube-messaging/danube/issues/261)).** Connected standbys take over immediately when an active fail-over consumer disconnects, `Consumer::close()` (`CloseConsumer` RPC) ends waits on `--limit`/SIGTERM, gone consumers expire after 30s, and Key-Shared/Shared consumers no longer drop unacked messages on leave.
* **Complete standalone delete & strict topic lookups ([#262](https://github.com/danube-messaging/danube/issues/262)).** Deleting a topic on standalone/edge nodes now removes stored WAL/segment data across all partitions, admin reads return not found for missing topics, and partition lookup no longer collides on shared name prefixes.
* **TLS startup & live backlog accuracy ([#270](https://github.com/danube-messaging/danube/pull/270)).** Fixed the `--auth auto-tls` startup panic in Raft mTLS, fixed `explain_consumer_stall` / `analyze_consumer_lag` showing stale backlog after short-lived consumers exit, and surfaced schema config in `topic describe` / MCP `describe_topic`.

### What's Changed
* prepare release v0.19.0 by @danrusei in 764a2ad
* Fix issues found by the pre-0.19 agent benchmark (#270) by @danrusei in 185b460
* improved agent_bench tests and reports by @danrusei in c628a9b
* Feat/upgrade rmcp 3 12 (#269) by @danrusei in ecfdb7a
* Feat/263 initial position (#268) by @danrusei in 33460af
* Fix/262 standalone topic delete (#267) by @danrusei in aaf350a
* Feat/264 delivery count (#266) by @danrusei in 29a0aa3
* Fix/261 failover stale consumers (#265) by @danrusei in 3e71e16
* docs: make releasing and testing guides more agent-friendly by @danrusei in 1e73ede
<!-- v0.19.0 END -->

<!-- v0.18.0 START -->
## v0.18.0 - 2026-12-02

**Restarts, topic moves and lagging consumers keep every message.**

This release fixes the main durability and delivery hazards found in 0.17.x: single-node and whole-cluster restarts keep topics and data intact, moving or rebalancing reliable topics never deletes stored messages, and reliable subscriptions that fall behind recover and deliver every message. Upgrade if you run reliable topics, Docker single-node clusters, or multi-broker clusters.

```bash
danube broker rebalance --dry-run                             # preview moves and local-storage warnings
danube cluster load-manager --failover-delay-seconds 32       # tune how long an unresponsive broker waits before failover
```

### 🐛 Subscriptions that fall behind keep receiving every message ([#255](https://github.com/danube-messaging/danube/issues/255))

* **No more stalling past 256 messages.** A new reliable subscription that fell more than 256 messages behind (for example, a consumer away during a burst) previously lost the messages in between and stopped delivering (at 266 messages for shared subscriptions, 257 for exclusive and fail-over). Every message now arrives in order, however far behind the subscription is.
* **Key-Shared reconnects resume delivery.** A Key-Shared consumer that reconnects under the same name after a few seconds now receives its keys again instead of getting nothing.
* **Accurate lag and stall diagnostics.** `danube_subscription_lag_messages` now reports the real backlog before a subscription's first ack (previously 0). `ExplainConsumerStall` reports the real number of in-flight messages and says when the dispatcher does not answer.

> **Already stuck on 0.17.x?** Restarting the broker on 0.18.0 resumes the subscription from its saved position. Messages after that position may be delivered again.

### 🔄 Restarts, shutdowns and topic moves keep topics and data ([#256](https://github.com/danube-messaging/danube/issues/256), [#254](https://github.com/danube-messaging/danube/issues/254))

* **Single-node cluster restarts work again.** With `danube up cluster --single-node` (the Docker default), a SIGTERM restart no longer leaves existing topics answering "served by another broker". Shutdown keeps topics when no other broker can take them, and topics already stranded by 0.17.1 recover on startup.
* **Clean shutdowns in every mode.** Stopping all brokers of a cluster at once no longer strands topics or hangs the last broker without Raft quorum: every broker exits within 25s, and a second SIGTERM or Ctrl-C exits at once. `up standalone` and `up edge` now handle SIGTERM, save consumer positions and exit cleanly (important when running as PID 1 in a container).
* **Moving a topic never deletes its data.** `danube broker rebalance`, topic unloads and broker pauses (laptop sleep, VM pause) no longer delete stored messages of reliable topics. Only `danube topic delete` deletes topic data, and a restarting broker confirms deletions through Raft first so stale metadata cannot wipe a recreated topic.
* **Clean topic recreation and shared-storage handback.** Deleting and recreating a topic with the same name delivers new messages to existing subscription names instead of reusing old consumer positions. On shared storage, a broker taking back a topic continues from shared history instead of mixing an older local WAL into it.
* **Better placement after leader changes.** New topics are no longer all placed on the leader before load reports arrive, and deleting a topic with no owner cleans up right away.

### 🛡️ Safer topic moves on local storage and configurable failover

* **Local-storage safety checks.** Creating a reliable topic with local cluster storage warns that stored messages stay on its broker if the topic moves. `danube topic unload`, `danube broker unload` and `danube broker rebalance` require `--force` before moving a reliable topic on local storage (only when such a topic would actually move; blacklisted topics do not count). Use `--dry-run` to inspect planned moves; automatic rebalancing skips them.
* **Configurable failover delay.** New `danube cluster load-manager --failover-delay-seconds` (default 32) controls how long a broker may stay unresponsive before its topics move, and a single-broker cluster never fails over to itself.

### What's Changed
* prepare release v0.18.0 by @danrusei in ceac737
* Fix/255 subscription stall (#260) by @danrusei in fed7b39
* updated the decisions based on the previous fixes by @danrusei in 2b4c6df
* Chore/rustfmt (#259) by @danrusei in 5d6f181
* Fix/256 followups (#258) by @danrusei in 75e2d01
* Fix/issue 256 restart and moves (#257) by @danrusei in ae646f5
<!-- v0.18.0 END -->

<!-- v0.17.1 START -->
## v0.17.1 - 2026-11-27

**Restarts now pick up exactly where the node left off.**

This patch release fixes restarting a Danube node on its existing data directory. With 0.17.0, a node that had been running for a while could refuse to start again, and a standalone node could lose access to its topics and unread messages after a restart. Upgrade if you run Danube with a persistent data directory.

```bash
danube up standalone          # stop it with Ctrl-C, kill it, or let it crash
danube up standalone          # same data dir: topics, unread messages and consumer positions are back
```

### 🐛 Reliable restarts ([#252](https://github.com/danube-messaging/danube/issues/252))

* **Nodes always start again.** A node that had stored a fair amount of metadata could fail on restart with `Failed to get log entries, expected index: [0, 64)`. Metadata snapshots are now kept on disk, so a restart rebuilds the node's state every time.
* **Topics come back after a restart.** Standalone nodes serve all their topics again, instead of telling clients the topic is "served by another broker".
* **Unread messages are not skipped.** Consumers continue from their last acknowledged message. New messages keep their numbering instead of starting over, and a half-written message left by a crash is cleaned up.
* **Consumer positions are saved even when a consumer goes quiet.** The last acknowledgements before a consumer went idle could be lost, so a restart could skip the backlog.
* **Less background load on single nodes.** Standalone and edge nodes no longer rewrite their registration hundreds of times per second.

> **Already hit the restart error on 0.17.0?** That data directory cannot be repaired: the metadata it needs was never saved. 0.17.1 says so clearly at startup. Start that node with a fresh data directory, or in a cluster, wipe it and let it rejoin.

### 🤖 Agent bench

* The new [`agent_bench`](https://github.com/danube-messaging/danube/tree/main/agent_bench) suite checks that an AI agent can operate Danube end to end with only the public agent stack (CLI and MCP), including the agent coordination primitives. See the [v0.17.0 report](https://github.com/danube-messaging/danube/blob/main/agent_bench/reports/v0.17.0.md).

### What's Changed
* prepare release v0.17.1 by @danrusei in b3f0242
* docs: releases are done directly on main by @danrusei in aa39d15
* docs: add release guide for agents and link it from AGENTS.md by @danrusei in 476c041
* docs: add local testing guide for agents and link it from AGENTS.md by @danrusei in a60f199
* Fix node restarts losing Raft state, topics and messages (#252) (#253) by @danrusei in e3b9330
* small typo by @danrusei in b01a803
* update the agent_bench to test agent primitives by @danrusei in 7a31ee8
* run the agent bench report for v0.17.0 by @danrusei in be09ce1
* adding agent bench to test whether an AI agent can operate Danube end to end using the public agent stack by @danrusei in 3393925
<!-- v0.17.1 END -->

<!-- v0.17.0 START -->
## v0.17.0 - 2026-11-15

**One binary. Zero YAML. Built for humans and AI agents.**

Danube 0.17 is the biggest release so far. Danube is now a single `danube` binary that runs the broker, manages the cluster and talks to it, with no config files to write. It is also the first release designed for AI agents as first-class users, next to the people who operate it.

```bash
danube up standalone                                   # start a node
danube topic create /default/orders --intent event_stream
danube consume /default/orders                         # terminal 1
danube produce /default/orders -m "hello danube"       # terminal 2
```

### 🚀 What Danube is now

* **One binary for everything.** Broker, embedded Raft, edge gateway, lakehouse export, admin CLI, web console and MCP server all ship as `danube`. No ZooKeeper, no BookKeeper, no JVM, no sidecars to wire up.
* **Zero YAML.** Start a node with `danube up` flags. Change cluster-wide settings live with `danube cluster ...` or declaratively with `danube apply -f`. Settings are stored in Raft and shared by every node.
* **Say what a topic is for, not how to tune it.** Stream intents (`realtime`, `event_stream`, `task_queue`, `audit_log`) pick delivery, durability, retries and dead-lettering for you when the topic is created.
* **Elastic by design.** Raft holds only metadata, never messages. Each topic has one owner and its sealed segments live in shared storage, so moving a topic is a metadata change. Brokers scale in and out quickly instead of copying data.
* **Durable without extra infrastructure.** A per-topic write-ahead log with segments tiered to a shared filesystem or object storage (S3, GCS, Azure). Valkey, Prometheus and Iceberg stay optional.

### 🤖 Built for AI agents

* **Agent coordination primitives:** task queues with visibility timeouts, progress reports with checkpoints, and cancellation of whole task trees.
* **MCP server built in:** `danube mcp` (stdio) or `danube console` (HTTP at `/mcp`) lets agents create topics, inspect consumers and debug a cluster, with guardrails. Agents never see secrets or message payloads unless you grant it.
* **Topic branching:** copy a topic at an offset for safe replay and experiments.

### 🧭 A CLI that explains itself

* Run `danube` on its own for an overview of everything you can do.
* `danube up standalone | cluster | edge` with mode-specific flags, safety checks for the data directory, and `--dry-run` to see the resolved config before starting.
* Short, consistent commands: `danube topic`, `danube produce`, `danube consume`, `danube cluster`, `danube auth`.
* Saved connections with `danube context`, plus shell completions.

### 🔒 Secure by default

* `--auth auto-tls` gives a single node TLS, JWT and an admin token on first boot. Multi-node auto-TLS refuses to start without a shared CA instead of hanging.
* Role-based access works at cluster, namespace and topic scope for producers and consumers.
* `danube cluster export-config` hides the JWT secret and cloud credentials unless you ask for them with `--include-secrets`.

### What's Changed
* fix: topic-scoped consumer RBAC, secret redaction, producer dispatch strategy, multi-node auto-tls guard (#251) by @danrusei in fb8e888
* Docs/agents md (#250) by @danrusei in 95e915c
* Feat/cli redesign (#249) by @danrusei in 6050317
* Docs/readme and deps cleanup (#248) by @danrusei in 40b6bcb
* Danube v2 migration: unified binary, zero-YAML ops, core durability, … (#247) by @danrusei in 50c28e1
* document why Danube by @danrusei in 9632acf
<!-- v0.17.0 END -->

<!-- v0.16.0 START -->
## v0.16.0 - 2026-09-13

**Core Engine Performance, Zero-Copy Pipeline & Concurrency Optimization**

This release delivers comprehensive performance, throughput, and memory footprint improvements across the entire Danube stack. Through systematic profiling of hot execution paths, we eliminated mutex contention, removed intermediate queue hops, introduced zero-copy serialization, and replaced repeated schema and log compilations with lock-free, pre-compiled in-memory fast paths.

### ⚡ Broker & Consumer Streaming Pipeline

* **Direct consumer streaming** (#241) — Eliminated intermediate forwarding tasks and secondary `mpsc` queue hops in the consumer message pipeline. Messages now stream directly from dispatchers into the Tonic gRPC response channel using a 3-tier lock separation strategy (lock-free atomic health checks, zero-lock async sends, and isolated session mutexes). Includes zero-CPU idle disconnect detection and single-attach session takeover protection. by @danrusei in 9c49208

* **Produce path & topic concurrency** (#240) — Replaced coarse topic mutex locks with `DashMap` for producers and `RwLock` for subscriptions, allowing message publishing and consumer acknowledgments to proceed in parallel without cross-blocking. Bypassed redundant RBAC checks on hot paths by verifying active producer sessions in-memory, and added lock-free atomic topic ingress counters. by @danrusei in 889d56d

* **Zero-copy payload egress & pre-cached metrics** (#242) — Configured Protobuf code generation with `.bytes(".danube.StreamMessage.payload")` to use `bytes::Bytes` directly, achieving true zero-copy payload serialization on gRPC egress. Pre-cached `metrics::Counter` handles directly in `Topic` and `Consumer`, eliminating dynamic string allocations and metric registry lookups on every message. Added continuous fractional token replenishment to the rate limiter. by @danrusei in 6854867

### 💾 Persistent Storage WAL Engine

* **Hot-path allocation elimination** (#244) — Moved message payloads directly into the WAL in-memory cache on `append()`, cutting redundant heap allocations. Guarded broadcast loops with `receiver_count() > 0` so non-tailing topics skip message clones and iterations entirely. Removed duplicate cloning in `read_cached_since()`. by @danrusei in 7e8ae67

* **$O(1)$ amortized cache eviction & zero-copy carry buffer** (#244) — Switched cache eviction to `BTreeMap::pop_first()`, replacing repetitive $O(\log N)$ tree lookups and key clones. Upgraded the WAL streaming reader's carry buffer to `bytes::BytesMut` using `split_to()`, eliminating continuous 64KB+ memory moves during segment parsing. by @danrusei in 7e8ae67

### 🏛️ Embedded Raft Consensus

* **Compact bincode log serialization** (#243) — Replaced human-readable JSON log storage in `RedbLogStore` with compact `bincode` binary encoding for Raft entries (`append`, `try_get_log_entries`, `get_log_state`), drastically reducing log size, disk I/O, and CPU serialization overhead. Added custom serde handling for dynamic JSON values. by @danrusei in 9157acc

* **Watcher fast-paths & clean shutdown** (#243) — Short-circuited state machine event dispatches when no watchers are active, avoiding event allocations and JSON serialization on write paths. Adopted borrowed `Cow<'_, str>` for zero-allocation prefix matching, and added graceful `RaftNode::shutdown()` for clean termination. by @danrusei in 9157acc

### 🛡️ Schema Registry & Validation

* **Lock-free validation & compiled validator cache** (#245) — Replaced four serial Tokio mutex acquisitions on `validate_message()` with lock-free atomics (`AtomicU8`, `AtomicBool`) and concurrent `RwLock` structures. Pre-compiles JSON Schema and Avro AST validators once per schema version (`Arc<dyn PayloadValidator>`), eliminating per-message AST recompilations and metadata lookups. by @danrusei in 4a89c1e

* **Zero-allocation metrics & CI coverage** (#245) — Replaced dynamic formatting in schema validation counters with static string slices (`policy.as_str()`). Updated CI workflow triggers to run end-to-end schema admin operations on any `danube-schema` changes. by @danrusei in 4a89c1e

### 🧊 Lakehouse Integration

* **Apache Iceberg & Arrow updates with schema evolution** (#239) — Updated Apache Iceberg and Arrow dependencies in `danube-iceberg`, adding active schema evolution to propagate evolving topic schema definitions into Parquet file schemas and Iceberg catalog metadata automatically. by @danrusei in 8e78fb1
<!-- v0.16.0 END -->

<!-- v0.15.1 START -->
## v0.15.1 - 2026-07-11

**Danube Iceberg - Native Lakehouse Integration**

Streaming platforms and data lakes have historically been separate systems. Getting data from one to the other means building and maintaining ETL pipelines like Kafka Connect, Spark Streaming jobs, or custom Flink applications, that add operational complexity, introduce latency, and break when schemas change.

This release makes Danube a lakehouse-native messaging platform. The new `danube-iceberg` sidecar continuously converts sealed WAL segments into Apache Iceberg tables, making streaming data instantly queryable by Spark, Trino, DuckDB, Snowflake, and any engine that speaks Iceberg, with zero ETL pipelines to build or maintain.

**Documentation**: [Danube Iceberg Overview](https://danube-messaging.com/lakehouse/overview/) · [Configuration Reference](https://danube-messaging.com/reference/iceberg-configuration/)

### Danube Iceberg

* **Lakehouse sidecar** (#237): New `danube-iceberg` binary that runs alongside the Danube cluster and continuously exports streaming data to Apache Iceberg tables. Discovers sealed `.dnb1` segments from object storage, decodes WAL frames, writes Parquet data files with ZSTD compression, and commits them to an Iceberg catalog via atomic `fast_append` transactions. by @danrusei in f5e7abd

* **Schema-aware Parquet conversion** (#237): Resolves schemas from the Danube Schema Registry (JSON Schema and Avro) and produces typed Parquet columns. A temperature reading becomes a `Float64` column named `temperature`, not an opaque byte array. Query engines get real column names, native types, and per-column statistics (min/max bounds, null counts) for predicate pushdown and file pruning. Topics without a schema use an envelope fallback with `offset`, `publish_time`, `producer_name`, and `payload` columns. by @danrusei in f5e7abd

* **Multi-catalog support** (#237): Supports REST catalogs (Nessie, Polaris, Tabular, Unity), AWS Glue, AWS S3 Tables, and SQL-backed catalogs (SQLite, PostgreSQL). A Parquet-only mode is available for environments without a catalog. by @danrusei in f5e7abd

* **Crash-safe checkpointing and Iceberg V2 table management** (#237): Tracks progress per topic in object storage with at-least-once delivery semantics, and creates tables with Iceberg V2 format, metadata retention, and automatic cleanup after commits. by @danrusei in f5e7abd

### Docker Compose Lakehouse Demo

* **End-to-end pipeline demo** (#238): Complete [Docker Compose Lakehouse](https://github.com/danube-messaging/danube/tree/main/docker/with-lakehouse) setup demonstrating the full lakehouse pipeline: 9 simulated IoT devices → Edge Broker (MQTT) → 3-node Cluster → danube-iceberg → Apache Spark SQL (Jupyter Notebook). Includes MinIO for S3-compatible storage, Iceberg REST catalog, Prometheus monitoring, and pre-configured Jupyter notebooks for querying all three Iceberg tables (telemetry, sensors, alerts). by @danrusei in 8a06983

### Storage Backend Migration

* **Replaced OpenDAL with `object_store` v0.14** (#236): Migrated the durable storage backend from OpenDAL to the `object_store` crate (the same library used by Apache Arrow, DataFusion, and Delta Lake). Adds streaming reads via `GetResultPayload::Stream` for memory-efficient segment processing, multipart uploads for large segment exports, and a cleaner async API surface. This also aligns `danube-persistent-storage` and `danube-iceberg` on the same storage abstraction, enabling both to share credentials and connection configuration. by @danrusei in f8e8f97
<!-- v0.15.1 END -->

<!-- v0.15.0 START -->
## v0.15.0 - 2026-06-15

**Tiered Storage, Pipelined Dispatch & Configurable Flow Control**

This release delivers enterprise-grade durability and significantly higher throughput for reliable subscriptions. Messages are now protected by a three-tier storage architecture (WAL → Valkey → Cloud), dispatchers pipeline multiple messages in-flight instead of one-at-a-time, and operators can tune flow control per subscription via config or admin API.

### 🔒 Tiered Storage & Crash Recovery

* **Valkey write buffer** (#229, #230, #231, #232) — Messages are double-written to Valkey Redis Streams alongside the local WAL. On broker crash, uncommitted messages are automatically replayed from Valkey, achieving RPO ≈ 0 without making brokers stateful. by @danrusei in 366103a, 76de6a3, 5685b09, 9e27ea2

* **Hot/Warm/Cold tiered reads** (#233, #234) — Consumers seamlessly read across tiers: recent data from the WAL (hot), cached data from Valkey (warm), and historical data from cloud storage (cold). Late-joining consumers and post-crash recovery benefit from warm reads without falling back to expensive cloud fetches. by @danrusei in c83c4f4, c13da87

* **Storage trait decoupling** (#228) — Broker internals now program against a `PersistentStorage` trait instead of concrete `WalStorage`, enabling pluggable storage backends. by @danrusei in acc83a3

### ⚡ Pipelined Dispatch

* **Multi-message in-flight window** (#235) — Reliable Exclusive, Shared, and Key-Shared dispatchers now pipeline multiple messages to consumers without waiting for individual acknowledgments. Out-of-order ACKs are tracked safely; the broker advances progress only past contiguously acknowledged offsets, preserving at-least-once delivery guarantees. by @danrusei in 87351ee

* **Configurable `max_unacked_messages`** — Operators control the pipelining depth (default: 10, range: 1–10,000) via the `dispatch:` config section. Per-subscription overrides are available through the admin API (`set-dispatch-config` / `get-dispatch-config`), allowing fine-tuning for different workloads without restarting the broker.
<!-- v0.15.0 END -->

<!-- v0.14.1 START -->
## v0.14.1 - 2026-05-30

**Danube Admin, the Unified Cluster Management Tool**

This release focuses on `danube-admin`, expanding it into a full-featured administration tool. The Admin UI server now serves a web dashboard for cluster, topic, schema, and RBAC management. The MCP server grew from 32 to 58 tools with new security, diagnostics, and metrics capabilities. Several gRPC proto changes support the new admin features.

### 🖥️ Admin UI

* **Dedicated UI server mode**: `danube-admin serve --mode ui` serves the Admin UI dashboard over HTTP. by @danrusei in a926382
* **Cluster & RBAC pages** (#225): Refactored cluster overview page and new RBAC administration page for managing roles and bindings. by @danrusei in c0a0f0e
* **Schema registry details** (#224): Admin UI now displays schema subjects, versions, and compatibility settings. by @danrusei in 0529eb3
* **Security bindings**: Retrieve and display all security bindings in the admin UI. by @danrusei in bc4e283

### 🤖 MCP Server

* **58 tools** (#226): Added security (RBAC roles, bindings, JWT tokens), diagnostics (health checks, consumer lag, recommendations), metrics (Prometheus queries), and log access tools. by @danrusei in 8708687

### 📦 Maintenance

* **Dependency upgrades** (#227): Updated workspace dependencies. by @danrusei in ff6cf2a
* **Documentation**: Updated links and added edge mode to README. by @danrusei in 2b05bf4, b88a6de
<!-- v0.14.1 END -->

<!-- v0.14.0 START -->
## v0.14.0 - 2026-05-14

**Danube Edge — IoT Ingestion at the Edge**

This release introduces **Danube Edge**, a lightweight edge broker that accepts MQTT device connections and replicates data to the central Danube cluster. IoT devices publish via standard MQTT v3.1.1/v5.0; the edge broker validates payloads against schemas, batches messages into a local WAL, and continuously replicates to the cloud, bridging the gap between constrained edge networks and Danube's cluster-scale processing.

### 🌐 Edge Broker

* **MQTT ingestion gateway** (#217, #218) — Full MQTT v3.1.1 and v5.0 support with per-connection session management, topic routing via wildcard patterns (`device/+/telemetry`), and attribute extraction from topic segments. by @danrusei in 68fd53b, 2a40171

* **WAL-based edge replication** (#220) — Messages are batched into a local WAL and tail-replicated to the cluster with checkpoint-based resumption. No data is lost on transient network failures. by @danrusei in c45eb04

* **Schema enforcement at the edge** (#221, #222) — Schemas are resolved from the cluster registry at startup and enforced locally. Invalid payloads receive protocol-appropriate feedback: MQTT v5 gets `PUBACK` with reason code `0x99` (Payload format invalid); v3.1.1 gets accept-but-drop to prevent infinite retries. by @danrusei in 7f52e31, 7a23715

### 🛡️ Production Hardening

* **Keep-alive timeout & max payload size** (#223) — Sessions respect the MQTT keep-alive contract (1.5× timeout per spec); oversized packets are rejected at the codec level before memory allocation. by @danrusei in bf3033f

* **Graceful shutdown** — MQTT server and ingester flush loop respond to shutdown signals; in-flight WAL batches are flushed before exit.

* **Connection limits & observability** — Configurable `max_connections` semaphore prevents resource exhaustion; Prometheus metrics cover connections, message throughput, validation drops, and flush latency.

### 🏗️ Infrastructure

* **Schema registry extraction** (#219) — Moved the schema registry into its own `danube-schema` crate, enabling the edge broker to validate payloads without pulling in the full broker. by @danrusei in 1b852e1

* **Broker startup refactor** (#215, #216) — Untangled cluster orchestration from the core `DanubeService`, enabling standalone and edge modes to start without Raft voter overhead. by @danrusei in 806e527, 3fe9604
<!-- v0.14.0 END -->

<!-- v0.12.0 START -->
## v0.12.0 - 2026-04-23

**Key-Shared Subscriptions & Dispatcher Safety**

This release introduces the **Key-Shared subscription model**, a fourth subscription type that routes messages to consumers based on their routing key using consistent hashing. All messages with the same key go to the same consumer, in order, while different keys are processed in parallel. It also hardens the dispatcher with per-consumer backpressure, inactive consumer eviction, and centralized poison handling.

### Key-Shared Subscriptions

* **Consistent hash ring routing** (#213) — 100-vnode FNV-1a ring with ~1/N key remapping on consumer changes. by @danrusei in fc0f5e7
* **Key filtering** (#213) — Glob-based patterns (`"payment"`, `"ship*"`, `"eu-west-?"`) for explicit key-to-consumer assignment. by @danrusei in fc0f5e7
* **Multi-message in-flight window** (#213) — Per-key ordering with contiguous cursor advancement for safe broker restart. by @danrusei in fc0f5e7
* **`send_with_key()` and `with_key_filter()` client APIs** — Producer routing key tagging and consumer key filter declaration.

### 🛡️ Dispatcher Safety

* **Per-consumer backpressure, inactive eviction, centralized poison handler, dispatcher deadlock fix** (#214) by @danrusei in 873818d
<!-- v0.12.0 END -->

<!-- v0.11.0 START -->
## v0.11.0 - 2026-04-05

**Authentication, Authorization & Cluster Stability**

This release adds a complete security layer to Danube: multi-method authentication, fine-grained RBAC with default-deny semantics, and management APIs for roles and bindings. It also fixes several cluster stability issues around topic convergence in multi-broker deployments.

### 🔒 Security

* **Authentication** — Brokers authenticate every request via API-key service accounts, JWT bearer tokens, or mTLS-derived broker-internal identity. Auth mode is configurable (`none`, `tls`). JWT validation results are cached (30s TTL) to avoid cryptographic overhead on hot paths.

* **RBAC authorization** — 9 permission types (`Lookup`, `Produce`, `Consume`, `ManageTopic`, `ManageSchema`, etc.) scoped to 5 resource types (`Cluster`, `Namespace`, `Topic`, etc.). Bindings resolve hierarchically (topic → namespace → cluster). All admin and data-plane RPCs are gated.

* **Security management** — `SecurityAdmin` gRPC service with role and binding CRUD. `danube-admin security` CLI for managing authorization state and generating JWT tokens.

### 📦 Client

* **Dynamic token rotation** — `with_token_supplier()` accepts a closure called on every request, enabling runtime token refresh from K8s projected volumes or secret managers.

* **Explicit topic auto-creation guard** — Only producer requests can auto-create topics; consumer requests are explicitly prevented via an `allow_auto_create` flag.

### 🐛 Cluster Stability

* **Eager topic loading** — Brokers now eagerly load topics assigned to them when a client request arrives before the watch event fires, eliminating the convergence race that caused intermittent failures in multi-broker clusters.

* **Idempotent topic registry** — Concurrent topic loading (from watch events and eager-load) can no longer replace a live topic instance, preventing "producer not attached" errors.

* **Reliable DLQ dispatch** — The replicator now creates reliable producers for DLQ topics, matching the topic's dispatch strategy.
<!-- v0.11.0 END -->

<!-- v0.10.0 START -->
## v0.10.0 - 2026-03-28

**Reliable Dispatch Failure Handling**

This release adds configurable failure policies to reliable subscriptions, giving operators control over what happens when a message cannot be delivered, from automatic retries with backoff to dead-letter queues for poisoned messages.

### 🛡️ Failure Policies & Poison Message Handling

* **Consumer NACK support** (#210) — Consumers can now explicitly reject a message via `nack(msg, delay_ms, reason)`. The broker schedules a redelivery using the subscription's failure policy (fixed or exponential backoff), preserving the at-least-once guarantee while giving consumers control over retry timing. by @danrusei in 9de24b5

* **Configurable failure policies** (#210) — Each subscription can be configured with `max_redelivery_count`, `ack_timeout_ms`, backoff strategy (Fixed / Exponential), base and max redelivery delays, and a poison policy. Policies are set via `danube-admin topics set-failure-policy` and persist in Raft metadata. by @danrusei in 9de24b5

* **Poison message policies** (#210) — When a message exhausts its retry budget, operators choose one of three outcomes: **DeadLetter** (route to a configurable DLQ topic with full origin metadata), **Drop** (skip the message and resume progress), or **Block** (halt the subscription until manual intervention). by @danrusei in 9de24b5

* **Dead-letter queue with origin metadata** (#210) — DLQ messages carry `x-original-topic`, `x-original-subscription`, `x-poison-policy`, `x-delivery-attempt`, `x-failure-reason`, and original offset/producer attributes, enabling full traceability from the DLQ back to the source. by @danrusei in 9de24b5

<!-- v0.10.0 END -->

<!-- v0.9.0 START -->
## v0.9.0 - 2026-03-23

**Persistent Storage Revamp & Zero-Config Single-Node Mode**

This release rebuilds the `danube-persistent-storage` crate around a sealed-segment architecture and introduces a zero-config single-node mode so you can start a broker with a single command.

### 💾 Persistent Storage Revamp

* **Sealed-segment storage engine** (#208) — Rebuilt `danube-persistent-storage` around a three-layer model: per-topic local WAL for fast writes, immutable durable segments for historical reads and recovery, and Raft metadata for segment descriptors and topic mobility. Replaces the previous cloud-object storage path. by @danrusei in 7cbea0d

* **Three storage modes** (#208) — `local` (WAL-only), `shared_fs` (WAL + shared filesystem), `object_store` (WAL + S3/GCS/Azure Blob via OpenDAL). Background segment export, tiered reads, and local WAL retention run automatically in `shared_fs` and `object_store` modes. by @danrusei in 7cbea0d

* **Topic mobility** (#208) — Topics move between brokers with full offset continuity. The old broker seals and exports remaining WAL data; the new broker resumes from durable segments and metadata. by @danrusei in 7cbea0d

### 🚀 Zero-Config Single-Node Mode

* **`--single-node --data-dir` CLI** (#209) — Run a broker without a config file. Auto-generates defaults (broker `127.0.0.1:6650`, admin `127.0.0.1:50051`, Raft `127.0.0.1:7650`, local storage). Bootstraps a single-node Raft cluster on first boot; data persists across restarts. by @danrusei in 5e4a9e9

* **Default logging** (#209) — Info-level logs on stderr by default, OpenRaft noise suppressed. Overridable via `RUST_LOG`. by @danrusei in 5e4a9e9
<!-- v0.9.0 END -->

<!-- v0.8.1 START -->
## v0.8.1 - 2026-03-14
### Performance Highlights

This release focuses on reducing broker hot-path overhead. The biggest gains come from simplifying concurrency on publish and dispatch paths, isolating slow consumers so they no longer stall fan-out, and reducing message-copying costs.

* **Hot-path concurrency cleanup** (#203) — Removed topic workers from the publish and delivery path, reducing queue boundaries, scheduler wakeups, and the mix of actor-style and lock-based coordination. by @danrusei in c490d4f

* **Slow-consumer isolation for non-reliable subscriptions** (#204) — Non-reliable dispatch now uses non-blocking enqueue behavior so a saturated consumer no longer stalls topic fan-out. Exclusive subscriptions drop on full channels, while shared subscriptions skip saturated consumers before dropping only when all healthy targets are full. by @danrusei in 464b62d

* **Lower payload-copying overhead** (#205) — Migrated message payload handling from `Vec<u8>` to `Bytes`, enabling shallow clones and reducing allocation and memory-copy costs across fan-out and retry paths. by @danrusei in fe506e4

* **Reliable-path wakeup and lock reduction** (#206, #207) — Removed extra `Notify` indirection and helper wakeups in reliable dispatch, and replaced mutex-heavy hot-path checks with lighter coordination where safe. This reduces background work and contention in reliable subscription flows. by @danrusei in 3b3550c and cc353f1
<!-- v0.8.1 END -->

<!-- v0.8.0 START -->
## v0.8.0 - 2026-03-02

🚀 **Embedded Raft Consensus — etcd Removed**

Danube no longer depends on an external etcd cluster for metadata storage. All metadata is now managed by an embedded Raft consensus layer built on [openraft](https://github.com/databendlabs/openraft) with [redb](https://github.com/cberner/redb) as the persistent log store. This eliminates an entire operational dependency, reduces deployment complexity, and improves latency by keeping metadata reads local to each broker.

### 🏗️ Raft Metadata Engine

* **Embedded Raft consensus** (#199) — Replaced etcd with an in-process Raft state machine (`danube-raft` crate). Each broker participates as a Raft voter; reads are served from local state, writes are proposed through the Raft leader. Persistent storage uses redb (single-file, zero-config embedded database). by @danrusei in d015e18

* **Restart resilience** (#200) — Brokers detect restarts via persisted `node_id` and rejoin the existing Raft group automatically, preserving cluster membership across pod restarts and rolling upgrades. by @danrusei in d9cb9a2

### 📈 Cluster Scaling

* **Auto-detection of existing clusters** (#202) — During peer discovery, fresh nodes check whether seed peers already have an elected Raft leader. If so, the node enters join mode automatically (registers as "drained"), eliminating the need for shell wrappers or init-containers in Kubernetes. by @danrusei in a4abe78

* **Raft cluster management via CLI & MCP** (#201) — Added `danube-admin cluster add-node`, `remove-node`, and `promote-node` commands (CLI + MCP tools) for managing Raft membership during scale-up and scale-down operations. by @danrusei in a266c8d

<!-- v0.8.0 END -->

<!-- v0.7.3 START -->
## v0.7.3 - 2026-02-15

### What's Changed

* **Proxy-mode connectivity** (#195) - Brokers now advertise separate `broker_url` (internal identity) and `connect_url` (client-facing proxy address) via the new `advertised_listeners` config section. When a gRPC proxy or Kubernetes ingress sits in front of the cluster, the client automatically inserts an `x-danube-broker-url` metadata header on every RPC so the proxy can route to the correct backend broker. by @danrusei in 807317a
<!-- v0.7.3 END -->

<!-- v0.7.2 START -->
## v0.7.2 - 2026-02-09

### 🏗️ Broker Internals

* **Dispatcher refactor** (#194) - Consolidated the 3-layer enum hierarchy (`Dispatcher` → `ExclusiveDispatcher`/`SharedDispatcher` → leaf variants) into a single flat `Dispatcher` struct with four factory constructors. Eliminates ~300 lines of duplicated facade methods and match delegation. Pure structural change with no behavior change. by @danrusei in fbab80d

* **Background subscription cleanup** (#193) - Moved expired subscription removal to a background task instead of performing it inline during packet dispatch, reducing latency on the hot path. by @danrusei in 6df5816

### 📦 Client Improvements

* **Builders return Result instead of panicking** (#190) - `DanubeClient`, `ProducerBuilder`, and `ConsumerBuilder` now return `Result` from `.build()` instead of panicking on misconfiguration. by @danrusei in 7affa8c

* **Centralized retry/backoff logic** (#190) - Unified retry strategy across producers and consumers, replacing scattered inline retry loops. by @danrusei in 7affa8c

* **State machines for TopicConsumer/TopicProducer** (#190) - Refactored connection lifecycle into explicit state machines for clearer error handling and reconnection behavior. by @danrusei in 7affa8c

* **Schema registry ergonomics** (#190, #191) - Consolidated schema registry operations within the Danube client and removed references to `ErrorType`/`ErrorMessage` in favor of idiomatic error handling. by @danrusei in 7affa8c, 8c5df69

* **Client resilience fixes** (#192) - Resolve operations now return errors instead of panicking; consumers read the `stop_signal` field from health checks for graceful shutdown. by @danrusei in c6c9f8c
<!-- v0.7.2 END -->

<!-- v0.7.1 START -->
## v0.7.1 - 2026-02-02

🎉 **AI-Native Cluster Management**

Danube now integrates with AI assistants via Model Context Protocol (MCP), enabling natural language cluster management. We've also consolidated admin binaries into a unified tool.

📖 **Read more**: [AI-Native Messaging: Managing Danube with Natural Language](https://dev-state.com/posts/ai_native_messaging_with_danube/)

### 🤖 AI & MCP Integration

* **Model Context Protocol (MCP) Server** (#185) - 40+ tools and 7 guided prompts for natural language cluster management through Claude Desktop, Windsurf, VSCode, and other MCP-compatible IDEs. by @danrusei in 7c9bc2a

* **Enhanced Tool Documentation** (#187) - Detailed MCP tool descriptions with usage guidance, parameter explanations, and configuration requirements. by @danrusei in d2b3979

### 🔧 Binary Consolidation

* **Unified danube-admin** (#184) - Merged CLI and gateway into single binary with three modes (CLI, HTTP server, MCP). 40% smaller, ~400 lines of duplicate code eliminated. by @danrusei in f534b77

### 🐛 Bug Fixes

* Allow manual rebalancing when auto-rebalance is disabled (#189) by @danrusei in 680dc88
* Fixed topic distribution calculation affecting load balancing (#186) by @danrusei in ecae3a9
* Simplified Docker folder structure by @danrusei in b953138

<!-- v0.7.1 END -->

<!-- v0.7.0 START -->
## v0.7.0 - 2026-01-27

### 🎯 Major Features

* **Automated Cluster Rebalancing** (#182) - Proactive rebalancing using Coefficient of Variation (CV) metrics with configurable aggressiveness levels (Conservative/Balanced/Aggressive), rate limiting, cooldown periods, and topic blacklist support. Automatically moves topics between brokers to maintain optimal cluster balance. by @danrusei in b9bafbd

* **Intelligent Ranking Algorithms** (#181, #183) - Three topic assignment strategies: Fair (topic count), Balanced (multi-factor scoring with topic load + CPU + memory), and WeightedLoad (adaptive bottleneck detection). Topic load now considers message rate, throughput, connections, and backlog for smarter broker selection. by @danrusei in 85b896c, ae1a0b3

* **Cross-Platform Resource Monitoring** (#180) - System resource monitoring with automatic container detection (Docker/K8s) and cgroup-aware metrics. Tracks CPU, memory, disk I/O, and network I/O in real-time for accurate load calculations. by @danrusei in 7eeda83
<!-- v0.7.0 END -->

<!-- v0.6.2 START -->
## v0.6.2 - 2026-01-22

### What's Changed

* eliminate pending, final copy of the cloud object (#178) by @danrusei in 81d3b6f
* [BUG] reliable topic move to another broker (#177) by @danrusei in 7b1e9cc
* [BUG] delete partitioned topics across brokers (#176) by @danrusei in e6b65ef
* [BUG] allow to create either partitioned topic or normal topic against the same base. (#176) by @danrusei in e6b65ef
* standardize tracing usage and the logging structure (#175) by @danrusei in 5d7dea2
<!-- v0.6.2 END -->

<!-- v0.6.1 START -->
## v0.6.1 - 2026-01-06

This release completes the Schema Registry implementation with distributed schema ID generation, producer-level validation, and topic-level schema governance.

### 🔧 Schema Registry Enhancements

* **Distributed Schema ID Generation** - Replaced local counters with ETCD-based atomic counters, eliminating ID collisions in multi-broker environments. Added reverse index (`schema_id → subject`) for efficient consumer schema lookups via `get_schema_by_id()`.

* **Producer Schema Validation** - Enhanced producer creation to validate schema subjects. First producer assigns schema to topic; subsequent producers must use the same subject. Exported `SchemaRegistrationBuilder` from `danube-client` for improved API ergonomics.

* **Topic-Level Schema Governance** - Implemented admin APIs (`ConfigureTopicSchema`, `UpdateTopicValidationPolicy`, `GetTopicSchemaConfig`) enabling per-topic validation policies. Multiple topics can share the same schema subject while enforcing different validation rules (e.g., `Warn` for dev, `Enforce` for prod). All configurations persist to ETCD.

**Full details**: Schema registry improvements (#168) by @danrusei in 6d0ade1
<!-- v0.6.1 END -->

<!-- v0.6.0 START -->
## v0.6.0 - 2026-01-04

This release introduces the **Schema Registry** with full compatibility checking, reliability improvements for at-least-once delivery guarantees, and significant refactoring for maintainability.

### 🎯 Major Features

* **Schema Registry with JSON Schema Compatibility** (#166) - Implemented backward, forward, and full compatibility checking for JSON Schema in `danube-broker/src/schema/json/`. Complements existing Avro support. by @danrusei in 81ddac7

* **Complete Schema Registry Implementation** (#165) - Added centralized schema management with versioning, compatibility enforcement (Backward/Forward/Full/None modes), and support for JSON Schema, Avro, and Protobuf. See [Schema Registry Architecture](https://danube-messaging.com/architecture/schema-registry/) for details. by @danrusei in 6c6571a

### 🔧 Reliability & Performance

* **Hybrid Lag Monitor for At-Least-Once Delivery** (#162) - Implemented a dual-path dispatch system combining fast notification-based delivery with a 500ms heartbeat watchdog. Ensures reliable message delivery even when `tokio::Notify` coalescing, subscription races, consumer disconnects, or storage lags occur. Guarantees at-least-once delivery semantics. by @danrusei in 6f334b1

### 🏗️ Refactoring & Code Quality

* **Dispatcher Refactoring** (#164) - Restructured `danube-broker/src/dispatcher/` for improved readability, maintainability, and separation of concerns. by @danrusei in a05c5de

* **Consumer Lifecycle Simplification** (#161) - Introduced `ConsumerSession` to manage consumer state and lifecycle, simplifying connection handling and session management in `danube-broker/src/consumer.rs`. by @danrusei in ef70cd0

<!-- v0.6.0 END -->

<!-- v0.5.2 START -->
## v0.5.2 - 2025-11-22

### What's Changed

* include danube-admin-gateway in the release by @danrusei in 19a7c90
* get topic lists from admin grpc instead scrapping from prom (#157) by @danrusei in ea6340f
* reorder the list of topics to broker by @danrusei in a631895
* added cluster/topic actions for danube-admin-gateway (#156) by @danrusei in 280ae0a
* implement topics and namespaces endpoints for danube-admin-gateway (#155) by @danrusei in d4b358a
* Use prometheus instead of manually scraping the metrics (#154) by @danrusei in d9e3998
* refactored danube-admin-gateway, additional broker details added on registering (#153) by @danrusei in 9033c7b
* danube-admin-gateway crate created, is a BFF service that provides a unified HTTP/JSON API for the Danube Admin UI (#152) by @danrusei in 38aeef3
* update the arm64 github runner by @danrusei in 8a0248f
<!-- v0.5.2 END -->

<!-- v0.5.1 START -->
## v0.5.1 - 2025-11-04

### What's Changed

* Updated dependencies (#148) by @Dan Rusei in dfe51dc
* Extended metrics (#147) by @Dan Rusei in e831577
* Implemented producer and subscriptions policies (#145) by @Dan Rusei in 772d3cf
* Moved broker watcher out from danube service (#143) by @Dan Rusei in c78e1e3
* Unload a broker from the cluster for maintenance (#142) by @Dan Rusei in 368e0b1
* Unload topic from the broker, auto relocate to another available broker in the cluster (#141) by @Dan Rusei in 6f6463d
* Improved topic deletion logic (#140) by @Dan Rusei in 7f637e2
* Refactored the Broker Service, adding TopicAdmin and TopicCluster (#139) by @Dan Rusei in a4fc1c0
<!-- v0.5.1 END -->

<!-- v0.5.0 START -->
## v0.5.0

### What's Changed

* The major release, implemented the danube persistance layer
<!-- v0.5.0 END -->
