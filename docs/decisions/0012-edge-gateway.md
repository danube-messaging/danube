# 0012: Edge gateway consolidates MQTT into one ingest topic

**Status:** Accepted (amended: MQTT stays in edge mode, not a general MQTT broker; known gaps listed)

## Decision

`danube up edge --name <edge> --cloud-endpoint <url>` runs the same binary as an MQTT v3.1.1/v5.0 gateway (`danube-edge`):

- device publishes are written to a **local WAL** first, so the edge survives WAN outages
- unmatched MQTT topics are consolidated into **one Danube topic per edge node**: `/{edge-name}/ingest`. The original MQTT topic is kept in the `mqtt.topic` attribute, alongside `edge.node_id` (MQTT 5 properties become `mqtt.*` attributes)
- a replicator streams the WAL to the cloud cluster over gRPC with checkpoints (`/edge/checkpoints/...` on the edge, `/edge/replicated/...` in the cloud)
- PUBACK is held back for topics that are not ready yet, so QoS 1 devices retry instead of losing data

## Boundaries

- **MQTT runs only in `danube up edge`.** `danube up cluster` and `danube up standalone` never open an MQTT listener, and cluster brokers never parse MQTT.
- **An edge node is not a cluster member.** It never joins the cloud Raft group and owns no cloud topics. It reaches the cluster only through outbound, authenticated gRPC (`EdgeReplicatorService`), like any other client.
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

## Rejected alternatives

- **MQTT listener inside cluster brokers** (a `--mqtt-listen` flag on `up cluster`): mixes untrusted device traffic with consensus and topic ownership, and every broker becomes a device-facing endpoint.
- **Full MQTT broker semantics** (subscriptions, retained messages, sessions): duplicates Mosquitto and EMQX, and needs per-subscriber state Danube does not keep for MQTT.

## Known gaps (do not paper over them in docs)

- **QoS 1 PUBACK can precede the WAL write.** `MqttIngester::ingest` buffers in memory and returns before `append_batch`; the session then sends PUBACK. A crash before the batch flush loses acknowledged messages. The target is PUBACK only after the batch is on disk (group commit).
- **Per-batch Raft write on the cloud side.** `EdgeReplicationStorage::ingest_batch` (`danube-broker/src/edge_service/storage.rs`) writes the `/edge/replicated/...` dedup marker to Raft for every replicated batch, against 0001. The marker should live with the data (an attribute or batch header) or in memory, rebuilt from the topic.

## Rules for changes

- Anything that creates cloud topics per device or per MQTT topic needs a new decision record.
- Do not add an MQTT listener, MQTT parsing or `mqtt-frame` to the cluster or standalone boot path. Changing this needs a new decision record that supersedes this one.
- Do not add MQTT subscriptions, retained messages or QoS 2 to the gateway.
- New edge features reach the cluster only through `EdgeReplicatorService` or the admin API, never through Raft membership.
- The cloud namespace for the edge must exist (`danube namespace create <edge-name>`) before replication.

## Revisit if

- Users need device commands (cloud to device) over MQTT at scale, and pairing with an external MQTT broker proves unworkable.
