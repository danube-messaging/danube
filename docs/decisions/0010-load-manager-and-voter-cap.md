# 0010: Load manager placement and the Raft voter cap

**Status:** Accepted

## Load manager

- The Raft leader runs the load manager. Brokers publish small periodic load reports (about every 30s) into metadata.
- **What a report says.** CPU and memory against the container's limits (without the page cache), disk and network rates, and the traffic of the topics: bytes in, bytes out and messages, smoothed over about a minute. It names the 50 most expensive topics and sums up the rest, so its size does not grow with the number of topics.
- **Cost.** A topic costs its traffic plus a small fixed amount, so the number of topics evens out when they are idle. A new topic counts as an average one until its broker reports it.
- **Placement** gives a topic to the active broker with the lowest cost. Brokers near their CPU or memory limit come last. Partitions of one topic go to different brokers when costs are similar.
- **One planner.** `plan(view) -> moves` is a pure function. The dry run, manual and automatic rebalancing all use it, so the dry run shows what runs. It relieves brokers over 80% CPU or 85% memory first, then evens out the cost. It picks the topic that fits the gap best, not the lightest, and moves a topic at most once per plan.
- **Hot topics.** A topic too expensive for any broker is reported, not moved around.
- **One run at a time**, in memory on the leader, with several moves in parallel. The profile is the pace: `conservative` 1 at a time and 2 per minute, `balanced` 4 and 20, `aggressive` 16 without a limit. It stops after repeated failures. The plan is not stored in Raft: after a leader change the reconciler finishes the moves in progress and the rest is dropped.
- **Automatic rebalancing** is **off by default**. It acts when an imbalance lasts three load reports, or when a broker joins or is activated. A topic it moved stays for 10 minutes.
- **A silent broker** (no report for three intervals) neither gives nor gets topics, and does not block the others. A new leader waits up to two report intervals for reports.
- **Reliable topics on local cluster storage stay.** Moving them would leave their stored messages behind (0002). Automatic rebalancing never moves them. `broker rebalance` leaves them out and names them, unless `--force` is given. `broker unload` and `topic unload` refuse without `--force`.
- **Pinned topics** (`--blacklist-topics`, exact topic or `/ns/*`) never move.
- Manual tools: `danube broker balance`, `danube broker rebalance [--dry-run] [--max-moves] [--force]`, `danube broker rebalance status`, `danube broker rebalance cancel`.
- **Clients follow a move.** The old broker ends the streams of the consumers and answers `Unavailable` to their producers, so every SDK looks up the new owner and goes on. `NotFound` is only for a producer whose topic was deleted.
- **One view, built from Raft.** Every decision starts from a fresh view of the metadata: registrations say which brokers exist, assignments say who owns which topic. Load reports only add numbers, so an old report or a dead broker never changes who owns what. The leader deletes the reports of brokers that are gone.
- **Only the leader answers** `broker balance` and `broker rebalance`, also `status` and `cancel`. Another broker refuses and names the leader's admin endpoint; the CLI follows it, so the admin can ask any broker.

## Broker state

`/cluster/brokers/{id}/state` stores decisions, not a status:

```json
{"desired": "drained", "reason": "admin_unload", "stopping": false, "lakehouse": false}
```

- `desired` is what the operator asked for. Only `broker unload` and `broker activate` change it, so a drained broker **stays drained after a restart**.
- `stopping` is set on SIGTERM and cleared at the next start, so a rolling restart brings brokers back as active.
- `lakehouse` is set by `--role lakehouse`. Client topics are never placed there, and `broker activate` refuses.
- What admins see is computed: `active`, `draining` (topics left to hand over) or `drained`. It cannot go stale.
- A drain filtered by namespace moves those topics and leaves the broker active.

## Assignment and recovery

- **Claim, then assign.** Before writing an assignment, the leader swaps the topic's marker to `{"reason": "assigning", ...}` with compare-and-swap and checks ownership again, so two leaders or two events never assign the same topic twice. When no broker has reported yet, the number of topics decides.
- **Failover delay.** A broker whose registration has expired keeps its topics until `failover_delay_seconds` (default 32, the registration TTL) has passed, then the leader moves them. The leader never fails over its own topics.
- **Reconciler.** The leader runs a reconciler on gaining leadership (after a linearizable read) and then every 10s. It completes unassigned markers nobody acted on, applies the failover delay, gives a marker to topics with neither owner nor marker, removes `done` markers, and finishes deletions whose broker never came back (after 10 minutes, at once when the topic had no owner).
- **Assignment resync.** Each broker compares its loaded topics with its assignments every 30s and after a lost watch, so a missed event never leaves a topic unloaded, or loaded in two places.
- **Reclaim at startup.** A restarting broker swaps its own pending unload or rebalance markers to `reclaim` (an unload cannot survive a restart) and finishes deletions addressed to it, confirming each marker through Raft before deleting storage.

Rebalancing is only safe because topic moves are metadata operations (0002). Keep it conservative by default: moves are cheap but not free (clients reconnect).

## Voter cap

- Raft voters are capped (`/cluster/config/target_voter_count`, default 5). Extra brokers join as **non-voting learners**: they serve topics and replicate metadata but do not slow commits or affect quorum.
- `danube cluster node promote` refuses to exceed the cap.
- SIGTERM drains a broker's topics instead of changing Raft membership, so rolling restarts do not churn quorum. When no other active broker could take the topics, the broker keeps them and exits (0002).

## Why

- Serving capacity (brokers) and consensus size (voters) scale independently: 3 or 5 voters with 50 brokers is fine.
- Scale-in and restarts do not risk quorum.

## Rules for changes

- Ownership and broker state come from Raft, never from load reports or a copy kept in memory.
- New placement inputs must come from load reports, not from per-message hooks.
- Every move comes from the planner, so that `--dry-run` stays exact.
- When a topic leaves a broker, its clients must get `Unavailable` or the end of their stream, never an error they give up on.

