# Agent Benchmark Report - `<version>`

- **Date:** `YYYY-MM-DD`
- **Danube build:** `<e.g. danube 0.19.0 / commit abcdef1>`
- **Agent / Harness:** `<e.g. Antigravity / Claude Code / Codex>`
- **MCP protocol & transport:** `<e.g. MCP 2026-07-28 via stdio and HTTP /mcp>`
- **Overall verdict:** `READY` | `READY WITH MINOR FRICTION` | `NEEDS FIXES`

## At a glance

> `<2-3 plain-English sentences answering: Can an AI agent operate Danube end to end on this build? Highlight the headline win and any blocker or rough edge in terms a non-specialist can follow immediately.>`

### Scorecard

| Scenario | What it proves | Result | Key takeaway |
| :--- | :--- | :--- | :--- |
| 01 - Bootstrap & Discovery | Start node, discover MCP `2026-07-28` tools/prompts/metrics, inspect logs | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 02 - Queues, Earliest & Delete | Reliable queues, `earliest` start position, DLQ policy, clean delete/recreate | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 03 - Schema Registry | Register JSON Schema, block breaking change, enforce on publish, infer schema | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 04 - Replay & Restart | Peek WAL, zero-copy branch, seek/replay, survive clean SIGTERM restart | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 05 - Diagnostics & Lag | Detect offline backlog with MCP diagnostics, drain messages, verify lag clears | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 06 - Security & Guardrails | TLS + JWT auth, least-privilege RBAC, secret redaction, destructive confirmations | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 07 - Agent SDK Primitives | Leases, checkpoints, `delivery_count`, `Earliest`, DLQ replay, task cancel, RPC | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |
| 08 - Multi-Node Cluster Ops | Form 2-node Raft cluster, shared storage, declarative apply, move topics safely | `PASS \| PARTIAL \| FAIL` | `<1 short sentence>` |

## What worked well

- **`<Headline 1>`:** `<Plain-English explanation of what succeeded smoothly.>`
- **`<Headline 2>`:** `<Plain-English explanation.>`
- **`<Headline 3>`:** `<Plain-English explanation.>`

## Issues & friction to review

Use one entry per issue so maintainers know immediately what needs fixing before release vs what is working as designed:

- **[`Blocker / Bug` | `MCP Gap` | `UX Friction` | `Expected Guardrail`] `<Short title>`**
  - **What happened:** `<Clear description of what the agent tried and what Danube returned.>`
  - **Impact:** `<Why this matters for a real user or AI agent.>`
  - **Suggested fix / status:** `<Concrete next step, or "Working as intended" if it is a safety guardrail.>`

## Scenario walkthroughs

### 01 - Bootstrap, Discovery & Observability (`PASS | PARTIAL | FAIL`)
- **Goal:** Start a fresh standalone node and verify MCP `2026-07-28` discovery, safety annotations, metrics, prompts, and HTTP `/mcp`.
- **What the agent did:** `<2-3 concise bullets in plain English>`
- **Outcome:** `<1 sentence summary>`

### 02 - Reliable Queues, Earliest Start & Clean Delete (`PASS | PARTIAL | FAIL`)
- **Goal:** Run a reliable `task_queue`, read pre-published messages with `earliest`, and confirm deleting a topic erases old data.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 03 - Schema Registry & Enforcement (`PASS | PARTIAL | FAIL`)
- **Goal:** Evolve a JSON Schema safely, block invalid payloads at publish time, and infer a schema from raw events.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 04 - Replay, Branching & Restart Durability (`PASS | PARTIAL | FAIL`)
- **Goal:** Inspect stored offsets, fork a topic, rewind/replay a subscription, and survive a clean broker restart.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 05 - Lag Diagnostics & Stall Recovery (`PASS | PARTIAL | FAIL`)
- **Goal:** Spot a stalled consumer backlog using MCP diagnostics, drain the queue, and confirm reported lag drops to zero.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 06 - Security, RBAC & AI Guardrails (`PASS | PARTIAL | FAIL`)
- **Goal:** Lock down a node with TLS and scoped RBAC roles while verifying MCP protects secrets and destructive actions.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 07 - Agent SDK Primitives & DLQ Replay (`PASS | PARTIAL | FAIL`)
- **Goal:** Exercise Danube's native Rust SDK features for AI workers (`delivery_count`, checkpoints, DLQ replay, task cancellation, RPC).
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

### 08 - Multi-Node Cluster Ops, Desired State & Rebalancing (`PASS | PARTIAL | FAIL`)
- **Goal:** Bootstrap a 2-node Raft cluster via MCP, apply a declarative manifest, move topics across brokers, and confirm zero data loss.
- **What the agent did:** `<2-3 concise bullets>`
- **Outcome:** `<1 sentence summary>`

## Audit trail

<details>
<summary>Verification script results and environment details</summary>

- **Binary:** `<./target/debug/danube --version output>`
- **Commit:** `<git rev-parse --short HEAD>`
- **Verify script outcomes:**
  - `01_bootstrap_and_cluster_ops.sh`: `<exit code and summary>`
  - `02_reliable_messaging_and_dlq.sh`: `<exit code and summary>`
  - `03_schemas.sh`: `<exit code and summary>`
  - `04_replay_and_branching.sh`: `<exit code and summary>`
  - `05_troubleshooting_and_lag.sh`: `<exit code and summary>`
  - `06_security_and_guardrails.sh`: `<exit code and summary>`
  - `07_agent_primitives_sdk.sh`: `<exit code and summary>`
  - `08_multi_node_cluster_ops.sh`: `<exit code and summary>`

</details>
