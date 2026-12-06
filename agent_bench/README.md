# Danube Agent Benchmark (`agent_bench`)

> **For humans:** Start here to understand what `agent_bench` proves, what scenarios it runs, and where to read the results.
>
> **For AI agents:** Follow the execution rules in [AGENTS.md](AGENTS.md).

`agent_bench` tests whether an AI agent can operate a real, running Danube cluster from end to end. Instead of mocked unit tests, an AI agent is given a live binary, clean ports, and plain-English operational tasks. It must use the **MCP server** (`danube mcp`), **CLI** (`danube up`, `danube produce`, `danube consume`), and **Rust SDK** (`danube-client`) to get real work done, and deterministic shell scripts verify the live broker state afterward.

## Where to read results

Reports live in [reports/](reports/) and follow [reports/TEMPLATE.md](reports/TEMPLATE.md). Each report is written for human reviewers and organized into four parts:

1. **At a Glance (Scorecard):** One table showing each real-world scenario, whether it passed, and the plain-English takeaway.
2. **Highlights & Issues Found:** Real bugs, missing MCP fields, UX friction, and security guardrails observed during the run.
3. **Scenario Walkthroughs:** Short narrative per task showing what the agent did and what the broker returned.
4. **Audit Trail (Collapsible):** Exact CLI/verify script results, commit hash, and binary version.

Published reports:

- [v0.19.0 pre-release validation report](reports/v0.19.0-pre.md) (all 8 tasks, MCP `2026-07-28`, pre-release audit)
- [v0.17.0 baseline report](reports/v0.17.0.md) (7 tasks on standalone mode)

## What we test (8 scenarios)

Tasks `01` through `06` and `08` require only the single `danube` binary. Task `07` also uses Cargo to build and run a small Rust worker against `danube-client`.

### Day-1 Setup & Messaging
- **01 - Bootstrap, Discovery & Observability** ([task](tasks/01_bootstrap_and_cluster_ops.md), [verify](verify/01_bootstrap_and_cluster_ops.sh)): Starts a fresh node, checks MCP `2026-07-28` stateless discovery (`server/discover`), tool safety annotations, `danube://metrics`, built-in prompts, HTTP `/mcp` endpoint, namespaces, and broker logs.
- **02 - Reliable Queues, Earliest Start & Clean Delete** ([task](tasks/02_reliable_messaging_and_dlq.md), [verify](verify/02_reliable_messaging_and_dlq.sh)): Creates a `task_queue` topic, produces and consumes reliably, tests `--initial-position earliest` on pre-published messages, checks DLQ policy metadata, and verifies topic delete + clean recreation at offset `0`.

### Governance, Replay & Debugging
- **03 - Schema Registry & Enforcement** ([task](tasks/03_schemas.md), [verify](verify/03_schemas.sh)): Registers JSON Schema v1, proves incompatible changes are blocked and compatible v2 passes, enforces payload validation on live publishes, and infers schemas from raw JSON messages.
- **04 - Replay, Branching & Restart Durability** ([task](tasks/04_replay_and_branching.md), [verify](verify/04_replay_and_branching.sh)): Peeks stored WAL messages, creates zero-copy topic branches, rewinds cursors to replay history, and restarts the broker cleanly via `SIGTERM` to prove persisted topics survive.
- **05 - Lag Diagnostics & Stall Recovery** ([task](tasks/05_troubleshooting_and_lag.md), [verify](verify/05_troubleshooting_and_lag.sh)): Simulates an offline consumer backlog, diagnoses it with MCP stall/lag/recommendation tools, drains the backlog, and checks that reported lag drops to `0`.

### Security & Multi-Node Operations
- **06 - TLS, RBAC & AI Guardrails** ([task](tasks/06_security_and_guardrails.md), [verify](verify/06_security_and_guardrails.sh)): Boots `--auth auto-tls`, verifies secret redaction in config exports, confirms MCP blocks unconfirmed destructive actions, sets least-privilege producer/consumer bindings, and checks allowed vs denied access.
- **08 - Multi-Node Raft Cluster, Desired State & Rebalancing** ([task](tasks/08_multi_node_cluster_ops.md), [verify](verify/08_multi_node_cluster_ops.sh)): Forms a 2-node Raft cluster via MCP (`add_cluster_node`, `promote_cluster_node`), configures shared segment storage, applies a declarative desired-state manifest (`dry_run` + apply), moves topics across brokers, and proves stored messages survive broker moves.

### AI Agent Runtime Primitives (Rust SDK)
- **07 - Agent Coordination & DLQ Replay** ([task](tasks/07_agent_primitives_sdk.md), [verify](verify/07_agent_primitives_sdk.sh)): Compiles a Rust `danube-client` worker testing adaptive leases, checkpoints, `delivery_count` across retries, `InitialPosition::Earliest`, poison-pill DLQ + MCP `replay_dlq`, task-tree cancellation, compute-cost tags, and correlated `request_reply`.

## How a run works

```text
Human / Evaluator
   -> Gives task prompt (tasks/0N_*.md) + MCP connection to AI agent
AI Agent
   -> Runs CLI for node startup & data plane, and danube mcp for control plane
Deterministic Verify Script (verify/0N_*.sh)
   -> Queries live broker directly via CLI to verify persisted state
Human Report (reports/<version>.md)
   -> Summarizes scorecard, MCP issues, and raw verification output
```

## How to run it yourself

1. Build the `danube` binary (or put it on `PATH`):
   ```bash
   cargo build -p danube-broker
   export DANUBE_BIN="$PWD/target/debug/danube"
   ```
2. Connect your AI agent or MCP host to `danube mcp`:
   - **Stdio (default for IDE/local agents):**
     ```json
     {
       "mcpServers": {
         "danube": {
           "command": "./target/debug/danube",
           "args": ["mcp", "--endpoint", "http://127.0.0.1:6650"]
         }
       }
     }
     ```
   - **Stateless HTTP (`MCP 2026-07-28` on `/mcp`):**
     ```bash
     ./target/debug/danube mcp --http 127.0.0.1:8080 --endpoint http://127.0.0.1:6650
     ```
3. Use a fresh temp directory per run (for example `/tmp/danube-bench-01`) so node data never collides.
4. Give an agent [AGENTS.md](AGENTS.md) and ask it to run one task (`tasks/0N_*.md`) or the full suite, then verify any live task state manually if needed:
   ```bash
   DANUBE_BIN=./target/debug/danube bash agent_bench/verify/01_bootstrap_and_cluster_ops.sh
   ```
   (For Task `06` with `--auth auto-tls`, export `DANUBE_ENDPOINT`, `DANUBE_TLS_CA`, and `DANUBE_TOKEN` first. For Task `08`, export `DANUBE_ENDPOINT=http://127.0.0.1:50061`.)

## Directory layout

- [README.md](README.md): Human guide (this file).
- [AGENTS.md](AGENTS.md): Agent execution rules.
- [tasks/](tasks/): Prompt specifications for Tasks `01` through `08`.
- [verify/](verify/): Deterministic bash assertions for each task.
- [reports/](reports/): [TEMPLATE.md](reports/TEMPLATE.md) and published validation reports.
