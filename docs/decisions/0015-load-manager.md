# 0015: Load manager with four settings and one planner

**Status:** Accepted. Replaces the load manager part of [0010](0010-load-manager-and-voter-cap.md).

## Context

The first load manager had 12 settings, three strategies and a dry run that did not match what ran. It moved the lightest topic, at most 20 per hour, so a new broker stayed empty for days. Admins could not tell what it would do.

## Decision

**Four settings**, the same in the CLI, MCP, `danube apply` and Raft:

```yaml
load_manager:
  mode: advise                            # advise | auto
  pace: normal                            # slow | normal | fast
  pinned_topics: ["/default/payments"]    # a topic, or a namespace like /system/*
  failover_delay_seconds: 32              # at least 32
```

- **`mode`**: `advise` shows what to move, `auto` also moves it. New topics are placed and dead brokers are replaced in both.
- **`pace`**: how many clients may reconnect. `slow` is 1 move at a time and 2 per minute, `normal` 4 and 20, `fast` 16 without a limit.
- **`pinned_topics`**: rebalancing never moves them. `topic move`, `broker unload` and failover still do. Pinning a partitioned topic pins its partitions.
- **Unknown fields are refused**, so a typo or an old setting never looks accepted.
- **Everything else is internal**, for example the report interval (10 seconds) and the limits.

**One view, built from Raft.** Registrations say which brokers exist, assignments say who owns which topic. Load reports only add numbers, so an old report or a dead broker never changes who owns what.

**Cost.** A report has CPU, memory, disk, network and the traffic of the 50 most expensive topics, and sums up the rest. A topic costs its traffic plus a small fixed amount, so the number of topics evens out when they are idle.

**One planner.** `plan(view) -> moves` is a pure function. The advice, the dry run, manual and automatic rebalancing all use it, so what is shown is what runs. It relieves brokers over 80% CPU or 85% memory first, then evens out the cost. It picks the topic that fits the gap best and moves a topic at most once per plan. A topic too expensive for any broker is reported, not moved around.

**One run at a time**, in memory on the leader. It stops after repeated failures. A change of the mode, the pace or the pins applies to a run in progress: `advise` stops an automatic one. The plan is not stored: after a leader change the reconciler finishes the moves in progress and the rest is dropped.

**`auto` is careful.** It acts when an imbalance lasts three reports, or when a broker joins or is activated. A topic it moved stays for 10 minutes. A silent broker is left out and does not block the others.

**Reliable topics on local storage stay** (0002): moving them leaves their stored messages behind. Rebalancing names them and checks each topic again before it moves, `topic move`, `topic unload` and `broker unload` refuse. `--force` moves them anyway.

**Only the leader answers** `broker balance`, `broker rebalance`, `topic move`, `cluster load-manager` changes and the `cluster node` changes. Another broker refuses and names the leader's admin endpoint. The CLI follows it, so the admin can ask any broker.

**Clients follow a move.** The old broker ends the streams of the consumers and answers `Unavailable` to their producers, so every SDK looks up the new owner. `NotFound` is only for a deleted topic.

## Broker state

`/cluster/brokers/{id}/state` stores decisions, not a status:

```json
{"desired": "drained", "reason": "admin_unload", "stopping": false, "lakehouse": false}
```

- `desired` is what the operator asked for. Only `broker unload` and `broker activate` change it, so a drained broker **stays drained after a restart**.
- `stopping` is set on SIGTERM and cleared at the next start, so a rolling restart brings brokers back as active.
- `lakehouse` is set by `--role lakehouse`. Client topics are never placed there, and `broker activate` refuses.
- What admins see is computed: `active`, `draining` (topics left to hand over) or `drained`. It cannot go stale.

## Assignment and recovery

- **Claim, then assign.** Before writing an assignment, the leader swaps the topic's marker to `{"reason": "assigning", ...}` with compare-and-swap and checks ownership again, so two leaders or two events never assign the same topic twice. When no broker has reported yet, the number of topics decides.
- **Failover delay.** A broker whose registration has expired keeps its topics until `failover_delay_seconds` (default 32, the registration TTL) has passed, then the leader moves them. The leader never fails over its own topics.
- **Reconciler.** The leader runs a reconciler on gaining leadership (after a linearizable read) and then every 10s. It completes unassigned markers nobody acted on, applies the failover delay, gives a marker to topics with neither owner nor marker, removes `done` markers, and finishes deletions whose broker never came back (after 10 minutes, at once when the topic had no owner).
- **Assignment resync.** Each broker compares its loaded topics with its assignments every 30s and after a lost watch, so a missed event never leaves a topic unloaded, or loaded in two places. It also finishes hand overs that were cut short: it seals the topic if needed and marks it `ready`.
- **Reclaim at startup.** A restarting broker swaps its own pending unload or rebalance markers to `reclaim` (an unload cannot survive a restart) and finishes deletions addressed to it, confirming each marker through Raft before deleting storage.

## Why

- An admin has to choose only what the cluster cannot know: whether it may act, how much disturbance is fine, and which topics to leave alone.
- A plan that is always exact can be trusted, so `auto` can be turned on without fear.

## Trade-offs

- Settings of older versions are not converted: set them again after the upgrade.
- A leader change drops the rest of a manual run. The admin starts it again.

## Rejected alternatives

- **Strategies to choose from.** Nobody could say which one fits, and the planner covers them.
- **Storing the plan in Raft.** The cluster changes meanwhile. A new plan is cheap and correct.

## Rules for changes

- Ownership and broker state come from Raft, never from load reports or a copy in memory.
- New placement inputs come from load reports, not from per-message hooks.
- Every move of a rebalance comes from the planner, so that `--dry-run` stays exact.
- When a topic leaves a broker, its clients get `Unavailable` or the end of their stream, never an error they give up on.
- Add an internal value before you add a setting.

## Revisit if

- Brokers of very different sizes in one cluster become common: the planner compares cost, not capacity.
