# 0010: Load manager placement and the Raft voter cap

**Status:** Accepted

## Load manager

- The Raft leader runs the load manager. Brokers publish small periodic load reports (about every 30s) into metadata.
- **What a report says.** CPU and memory against the container's limits (without the page cache), disk and network rates, and the traffic of the topics: bytes in, bytes out and messages, smoothed over about a minute. It names the 50 most expensive topics and sums up the rest, so its size does not grow with the number of topics.
- **Placement** of new topics uses an assignment strategy: `fair` (topic count), `balanced` (topic count and traffic, CPU and memory; the default) or `weighted_load` (adaptive bottleneck weighting).
- **Rebalancing** is **off by default**. When enabled (`danube cluster load-manager ...`), it uses profiles (conservative, balanced, aggressive) that bound the CV threshold, check interval, moves per hour and cooldowns. Topics younger than `min_topic_age_seconds` or blacklisted (exact topic or `/ns/*`) never move.
- **Automatic rebalancing skips reliable topics on local cluster storage**: moving them would leave their stored messages behind (0002).
- Manual tools: `danube broker balance` (report), `danube broker rebalance [--dry-run] [--max-moves] [--force]`, `danube broker unload [--force]`, `danube topic unload [--force]`. With local cluster storage they refuse to move reliable topics unless `--force` is given; `rebalance` refuses only when it plans a move and such a topic could be picked (blacklisted topics do not count). `--dry-run` lists them as warnings.
- **One view, built from Raft.** Every decision starts from a fresh view of the metadata: registrations say which brokers exist, assignments say who owns which topic. Load reports only add numbers, so an old report or a dead broker never changes who owns what. The leader deletes the reports of brokers that are gone.
- **Only the leader answers** `broker balance` and `broker rebalance`. Another broker refuses and names the leader's admin endpoint; the CLI follows it, so the admin can ask any broker.
- **One manual rebalance at a time.** A run waits for each move to finish, tries a topic at most once, and stops when the leader changes.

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

- **Claim, then assign.** Before writing an assignment, the leader swaps the topic's marker to `{"reason": "assigning", ...}` with compare-and-swap and checks ownership again, so two leaders or two events never assign the same topic twice. Among brokers with similar scores, and when no broker has reported yet, it picks the one with the fewest topics.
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
- Any automatic action must respect the cooldowns and support `--dry-run`.

