# 0012: Edge gateway consolidates MQTT into one ingest topic

**Status:** Accepted (amended: MQTT stays in edge mode, not a general MQTT broker; known gaps listed)

## Decision

`danube up edge --name <edge> --cloud-endpoint <url>` runs the same binary as an MQTT v3.1.1/v5.0 gateway (`danube-edge`):

- device publishes are written to a **local WAL** first, so the edge survives WAN outages
- unmatched MQTT topics are consolidated into **one Danube topic per edge node**: `/{edge-name}/ingest`. The original MQTT topic is kept in the `mqtt.topic` attribute, alongside `edge.node_id` (MQTT 5 properties become `mqtt.*` attributes)
- a replicator streams the WAL to the cloud cluster over gRPC with checkpoints (`/edge/checkpoints/...` on the edge). The cloud owner of the topic writes the batches, filters resent messages by edge offset with an in-memory watermark, and rebuilds it from the `edge.offset` attribute of the topic's last message: no Raft write per batch (0001)
- PUBACK is held back for topics that are not ready yet, so QoS 1 devices retry instead of losing data
- **The edge works without the cloud, also after a reboot.** Registration is retried in the background until it succeeds (and again if the cloud forgets the edge). The last confirmed registration is cached in the edge's own metadata store (`/edge/local_readiness/...`), so a reboot during an outage keeps accepting MQTT into the local WAL. A topic without a schema needs nothing from the cloud and is ready offline even on a first boot; a schema topic needs its cached schema. Replication starts only after a registration succeeds, and a cloud rejection removes the cache entry
- **QoS 1 PUBACK means synced to the edge disk.** A session sends PUBACK only after the message's WAL batch is written and synced: `fdatasync` by default (`--mqtt-durability fsync`), or the OS page cache with `--mqtt-durability os-cache` (survives a crash, not a power loss). The edge holds the only copy until it is replicated, and edge machines lose power. A failed write sends no PUBACK, so the device retries. PUBACKs keep PUBLISH order
- writes use natural batching: the first message wakes one flusher, and messages that arrive during a write and its sync form the next batch. Low load gets about one sync per PUBACK, high load gets large batches, and there is no timer to tune
- on SIGTERM the gateway stops reading, writes what is buffered and sends those PUBACKs before local storage closes
- **Edges batch for the cluster's sake.** A cluster may serve hundreds of edges, and data in the cloud may be seconds old, so the replicator sends few, large batches: at most 1000 messages or about 1 MiB, and at the latest when the oldest message of the batch has waited 2 s (a deadline, not an idle timer). The fast path (device to edge disk, PUBACK) and the cloud path are separate: making PUBACK faster never adds work for the cluster. Heartbeats (every 30 s) write the edge's last-seen time to Raft only when the stored one is 5 minutes old (`HEARTBEAT_PERSIST_SECS`), so "last seen" is known to within 5 minutes and an edge counts as stale after 7
- **Custom mappings come from a file read at startup** (`--edge-config FILE`, ADR 0006): a list of `topic_mappings`, each to a fixed topic under `/{edge-name}/`. Changing them is an edit and a restart, which is already safe (SIGTERM flushes and sends PUBACKs, QoS 1 devices resend the rest). Without the file, everything goes to `/{edge-name}/ingest`. **A removed mapping never strands messages:** at boot the edge finds topics on its disk that no mapping writes to anymore but that still hold unreplicated messages, keeps them registered, and replicates them until drained (`replicator/drain.rs`)
- **Replicated WAL files are removed, unreplicated ones never.** An edge has no durable segments, so its replication checkpoint is the WAL retention floor (`RetentionFloor` in `danube-persistent-storage`): a rotated WAL file is removed once all of its messages are replicated, after a short history (1 hour, at most 1 GiB per topic). Edge WAL files rotate at 64 MiB or hourly, so disk is freed soon after replication. An edge that cannot reach the cloud keeps everything, and the free-space reserve below takes over
- **A full edge disk refuses, it never deletes.** Below a free-space reserve on the WAL disk (`--min-free-disk`, default `5%`, or a size such as `2GiB`), new MQTT messages are refused: QoS 1 gets no PUBACK (the device retries), QoS 0 is dropped and counted (`mqtt_messages_dropped_total{reason="disk_full"}`). The reserve is kept before the disk is actually full, so a WAL write never fails half-way. Unreplicated data is never deleted to make room. Free space is sampled every second; metrics `edge_wal_disk_free_bytes`, `edge_wal_disk_low`, and `edge_wal_head_offset - edge_replicated_offset` (unreplicated messages per topic) show an outage filling the disk before it does
- **Device security lives on the edge, with flags only.** MQTT over TLS (`--mqtt-tls-cert`, `--mqtt-tls-key`, port 8883 by default); with `--mqtt-tls-ca` every device must present a certificate signed by that CA. `--mqtt-auth none|jwt|mtls` picks the identity: a token's subject (`jwt`, the token in the CONNECT password, signed with `--mqtt-jwt-secret`), or the certificate's CN, else its first DNS SAN (`mtls`). One rule limits publishing: `--mqtt-allowed-topics 'devices/{id}/#'`, `{id}` being the identity, which must be a single topic level. A publish outside it gets v5 PUBACK `0x87`; v3.1.1 has no refusal code, so the connection closes rather than look like success. Bad credentials get CONNACK `0x04`/`0x86`, no usable identity `0x05`/`0x87`. The identity is stamped on each message (`mqtt.identity`), and only the same identity can take over a session by client id. An empty identity is refused. A `jwt` session ends when its token expires, also while keep-alives flow. The rule's syntax is checked at start. No per-device permission lists or passwords: they need a store, and a credentials file would break "no startup YAML"; if needed, they go into Raft with a new decision
- **The edge verifies the cloud.** `--cloud-ca-cert` (and `--cloud-tls-cert`/`--cloud-tls-key` for mTLS) set the TLS of the edge-to-cloud connection; the edge trusts no system roots

## Boundaries

- **MQTT runs only in `danube up edge`.** `danube up cluster` and `danube up standalone` never open an MQTT listener, and cluster brokers never parse MQTT.
- **An edge node is not a cluster member.** It never joins the cloud Raft group and owns no cloud topics. It reaches the cluster only through outbound, authenticated gRPC (`EdgeReplicatorService`), like any other client.
- **No Danube producers or consumers on an edge node.** The edge's gRPC port refuses producer, consumer and topic-lookup RPCs (`FailedPrecondition`, "edge nodes ingest MQTT only"); health, schema and admin stay. MQTT is the only way in, the cluster the only way out. Local consumers would need local topics, subscriptions and dispatch next to the WAL the replicator owns, for a use case the cluster already serves.
- **Ingest only, not a general MQTT broker.** No MQTT `SUBSCRIBE` fan-out (SUBACK `0x80`), no retained message store, no offline MQTT subscriber queues, no QoS 2. Devices publish; applications read the Danube topics with Danube consumers or the lakehouse export (0013).

## Why

- Millions of device topics must not become millions of Raft topics: the cloud metadata would explode (0001).
- Local-first writes make the edge independent of WAN availability.
- Same binary, same CLI, same security model as the cloud.
- **Blast radius.** Thousands of flaky device sockets, reconnect storms, TLS handshakes and slow clients stay in edge processes with their own file descriptor and memory budgets. They never compete with Raft, topic ownership or client gRPC on cluster brokers.
- **Security perimeter.** Edge nodes sit on plant floors, in a DMZ or an ingest tier. The cluster exposes no device-facing port.
- **Scale.** Edge gateways scale out in front of the cluster on their own. Lakehouse export lives inside brokers because brokers own the topics and segments it reads (0013); MQTT ingest owns nothing in the cluster, so it does not need to be there.

## Trade-offs

- One more process to run: a single-machine setup needs `danube up edge` next to `danube up standalone` or a cluster, not one node doing both.
- Devices cannot receive commands over MQTT from Danube. Bidirectional device messaging needs a dedicated MQTT broker.
- A sync per batch costs throughput on slow disks (SD cards, cheap flash). `os-cache` trades power-loss safety for speed; it is a flag, not the default.

## Rejected alternatives

- **MQTT listener inside cluster brokers** (a `--mqtt-listen` flag on `up cluster`): mixes untrusted device traffic with consensus and topic ownership, and every broker becomes a device-facing endpoint.
- **Full MQTT broker semantics** (subscriptions, retained messages, sessions): duplicates Mosquitto and EMQX, and needs per-subscriber state Danube does not keep for MQTT.

## Known gaps (do not paper over them in docs)

None open. Closed: the edge WAL was never trimmed, also after replication (fixed by the retention floor, see "Replicated WAL files are removed").


## Rules for changes

- Anything that creates cloud topics per device or per MQTT topic needs a new decision record.
- Do not add an MQTT listener, MQTT parsing or `mqtt-frame` to the cluster or standalone boot path. Changing this needs a new decision record that supersedes this one.
- Do not add MQTT subscriptions, retained messages or QoS 2 to the gateway.
- New edge features reach the cluster only through `EdgeReplicatorService` or the admin API, never through Raft membership. The fleet view (`danube edge list | status | remove`, `EdgeAdmin` in `DanubeAdmin.proto`) reads the edge registry in Raft; removing an edge never touches its cloud topics.
- The cloud namespace for the edge must exist (`danube namespace create <edge-name>`) before replication.

## Revisit if

- Users need device commands (cloud to device) over MQTT at scale, and pairing with an external MQTT broker proves unworkable.
