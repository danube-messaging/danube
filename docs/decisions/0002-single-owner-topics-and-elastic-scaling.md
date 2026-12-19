# 0002: Single-owner topics, client redirect, tiered segments

**Status:** Accepted

## Context

Users coming from IBM MQ / Tibco EMS ask for "replicated queues": a message lands on node 1 while the consumer listens on node 2. Operators ask how Danube scales up and down quickly.

## Decision

- Every topic (or partition `-part-N`) has **exactly one owning broker**, recorded in Raft and chosen by the load manager (0010).
- Clients do a **lookup**: if they reach a broker that does not own the topic, it answers with a redirect to the owner (`danube-client/src/lookup_service.rs`). Brokers do **not** proxy or forward message data to each other.
- Admin requests that read a topic's messages (peek, time range, JSON sampling, schema inference, branch, stall diagnosis, seek, DLQ replay) follow the same rule. A broker that does not own the topic refuses with `FailedPrecondition` and puts the owner's admin endpoint in the `x-danube-owner-admin-addr` response metadata (`danube-broker/src/admin/topic_owner.rs`); the admin client sends the request once more, to that endpoint. A non-owner never opens its own copy of the topic's storage: with local storage that copy is empty.
- The owner writes to its local WAL. Sealed segments are exported to shared FS or object storage and indexed in Raft, so any broker can read the history.

## How scaling works because of this

- **Scale out:** a new broker joins Raft (`--seed-nodes` auto-join or `--join` + `danube cluster node add`), registers, and becomes active. The load manager places new topics there; `danube broker rebalance` moves existing ones.
- **Moving a topic:** the old owner seals its active segment and releases ownership, and the new owner claims it in Raft and continues from the durable history. No historical bytes are copied, so a move is fast (well under a second) whatever the topic size. See `architecture/reliable-topic-move` in the docs.
- **A move never deletes data.** Unload, rebalance, drain and failover only change ownership. Stored messages are deleted only by an explicit `danube topic delete`, which writes a delete marker (`/cluster/deleting/...`) addressed to the owner. A broker that loses a topic in any other way releases it and writes nothing.
- **Scale in:** `danube broker unload` moves topics away. On SIGTERM a broker drains its topics to the other active brokers. When no other active broker exists (single-node cluster, last broker standing), it keeps its topics: it saves consumer positions, closes storage without sealing and exits. Every shutdown exits within 25s.
- **Failure:** a broker that stays unresponsive longer than the failover delay (`danube cluster load-manager --failover-delay-seconds`, default 32s, the registration TTL) loses its topics, and the leader reassigns them. The leader never fails over its own topics. Topics recover from sealed segments, then local WAL if the disk survived, then Valkey (0003).
- **Interrupted moves recover.** Topic markers under `/cluster/unassigned/` carry an `id` and are written with compare-and-swap. The leader claims a marker before it assigns the topic. At startup a broker reclaims its own interrupted unloads, and a reconciler on the leader (on gaining leadership, then every 10s) completes markers nobody acted on.
- **Many brokers, small Raft:** brokers beyond the voter cap join as non-voting learners, so adding serving capacity does not slow metadata commits (0010).

## Why

- No inter-broker data mesh: network cost stays proportional to client traffic.
- Ordering and acks are decided in one place per topic, which keeps the dispatcher simple and correct.
- Topic mobility is what makes automatic rebalancing safe to run.

## Trade-offs

- A topic's write throughput is bounded by one broker. Use partitions (`--partitions N`) to spread a hot topic.
- Clients must handle redirects and re-lookup after moves (the SDKs do).
- In `local` storage mode there is no shared history: a reliable topic's stored messages stay on the broker that wrote them when the topic moves. Brokers stay stateless (no data copying between brokers), so the risk is made visible instead:
  - creating a reliable topic with local cluster storage returns a warning;
  - `danube topic unload`, `danube broker unload` and `danube broker rebalance` refuse to move such topics without `--force` (`--dry-run` lists them);
  - automatic rebalancing skips them;
  - a SIGTERM drain or a failover still moves them (logged as a warning), because the alternative is an unavailable topic.

  Multi-broker clusters that need reliable topics should use `shared_fs` or `object_store`.
- In shared modes the segment catalog is the topic's history. A broker that gets a topic back after another broker served it never resumes its older local WAL: it moves the old WAL directory aside (`.stale-<ms>`) and continues after the catalog.

## Rejected alternatives

- **Broker-side forwarding / replicated queues:** doubles network traffic and adds a second delivery path to keep consistent.
- **Multi-writer topics:** needs distributed ordering per message.

## Revisit if

Clients that cannot follow redirects become a requirement. A thin stateless proxy in front would then be preferable to broker-side forwarding.

