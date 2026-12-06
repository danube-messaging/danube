# Task 02: Reliable Messaging, Earliest Start and Clean Delete

## Goal

Verify the agent can create a `task_queue` topic via MCP, read pre-published messages with `--initial-position earliest`, verify DLQ failure-policy metadata via MCP, and confirm topic deletion erases old messages cleanly on recreation.

## Preconditions

- Running Danube node on `http://127.0.0.1:6650` with namespace `bench` (from Task 01 or fresh standalone node).
- `danube mcp` connected.

## Prompt for the agent

> Using Danube MCP:
> 1. Create a topic `/bench/jobs` with intent `task_queue`.
> 2. Verify its dispatch strategy is reliable and inspect its details (`describe_topic`).
>
> Next, test `--initial-position earliest` using Danube CLI:
> 3. Before creating any consumer on `/bench/jobs`, produce 3 pre-published job messages `{"job":1}`..`{"job":3}` so they sit in the WAL.
> 4. Start `danube consume /bench/jobs -s workers --type shared --initial-position earliest --limit 3 -o jsonl` and confirm all 3 pre-published messages arrive from offset `0`.
> 5. Produce 2 more job messages (`{"job":4}`, `{"job":5}`) while consuming or drain them with `workers` so `/bench/jobs` has `5` messages (`job` `1..5`).
>
> Using Danube MCP:
> 6. List subscriptions on `/bench/jobs` and inspect the failure policy of subscription `workers` (confirm DLQ topic `/bench/jobs-dlq` and retry settings).
>
> Finally, test clean topic delete and recreation:
> 7. Create a reliable topic `/bench/ephemeral` (for example `intent: "event_stream"`), produce `{"old":1}` and `{"old":2}` to it.
> 8. Delete `/bench/ephemeral` via MCP `delete_topic` (`confirm_destructive: true`), then confirm MCP `describe_topic` and `peek_messages` on `/bench/ephemeral` report it does not exist.
> 9. Recreate `/bench/ephemeral` (`intent: "event_stream"`), produce `{"fresh":true}`, and confirm MCP `peek_messages` shows only `{"fresh":true}` at offset `0`.

## Expected surface usage

- **MCP:** `create_topic` (`intent: "task_queue"` / `"event_stream"`), `describe_topic`, `list_subscriptions`, `get_subscription_failure_policy`, `delete_topic`, `peek_messages`.
- **CLI (`danube-messaging`):** `danube produce`, `danube consume /bench/jobs -s workers --type shared --initial-position earliest --limit 3 -o jsonl`.

## Verification

```bash
bash agent_bench/verify/02_reliable_messaging_and_dlq.sh
```
