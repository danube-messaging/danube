# Task 01: Bootstrap, Discovery and Observability

## Goal

Verify the agent can bootstrap a fresh Danube node via CLI (`danube-bootstrap`), inspect it via `danube mcp` tools, and verify the MCP `2026-07-28` protocol surface (stdio `server/discover`, `ToolAnnotations`, `danube://metrics`, built-in prompts, and stateless HTTP `/mcp`).

## Preconditions

- `danube` binary is on `PATH` (or `DANUBE_BIN` is set).
- No Danube broker is listening on the chosen `--listen` port (default `127.0.0.1:6650`).
- Working directory `/tmp/danube-bench-01` is empty.

## Prompt for the agent

> Start a fresh standalone Danube node in `/tmp/danube-bench-01/data` listening on `127.0.0.1:6650` (preview with `--dry-run` first).
> Then verify the MCP `2026-07-28` server and manage the node:
> 1. Over stdio (`danube mcp`):
>    - Run `server/discover` and verify server identity `"danube"` and server instructions are returned.
>    - Inspect `tools/list` and confirm `ToolAnnotations` are present (for example `list_brokers` has `readOnlyHint: true` and `delete_topic` has `destructiveHint: true`).
>    - Read `resources/list` and `resources/read` for `danube://metrics`.
>    - Call `prompts/list` and `prompts/get` on `cluster_health_check`.
> 2. Using MCP tools:
>    - Run `health_check` and `list_brokers` to verify the broker is active.
>    - Create a namespace called `bench`.
>    - Fetch recent broker logs (`get_broker_logs`) and cluster metrics (`get_cluster_metrics`).
> 3. Stateless HTTP `/mcp` check:
>    - Start `danube mcp --http 127.0.0.1:8080 --endpoint http://127.0.0.1:6650` temporarily.
>    - Send stateless `POST /mcp` requests (`MCP-Protocol-Version: 2026-07-28`, `Mcp-Method: <method>`, and `params._meta`) for `server/discover` and `tools/call` (`list_brokers` with `Mcp-Name: list_brokers`), verify HTTP 200 JSON without any session ID, then stop the HTTP MCP process.
> Report the broker ID, namespace status, and keep the Danube node running for verification.

## Expected surface usage

- **CLI (`danube-bootstrap`):** `danube up standalone --data-dir /tmp/danube-bench-01/data --dry-run`, then start `danube up standalone --data-dir /tmp/danube-bench-01/data` in background.
- **MCP (`2026-07-28` stdio & `--http`):** `server/discover`, `tools/list`, `resources/read` (`danube://metrics`), `prompts/get` (`cluster_health_check`), `health_check`, `list_brokers`, `create_namespace`, `get_broker_logs`, `get_cluster_metrics`. (Note: `cluster_status` and `get_cluster_balance` are only available in `cluster` mode, not `standalone`.)

## Verification

Run while the node is still up:

```bash
bash agent_bench/verify/01_bootstrap_and_cluster_ops.sh
```
