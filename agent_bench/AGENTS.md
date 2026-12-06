# AGENTS.md

Instructions for AI agents asked to run or update `agent_bench`.

## When asked to "run `agent_bench`"

1. **Confirm the binary:** build if needed (`cargo build -p danube-broker`), then verify `./target/debug/danube --version` and `git rev-parse --short HEAD`. Set `DANUBE_BIN=./target/debug/danube` (or point to the binary under test).
2. **Use isolated temp dirs:** run inside fresh directories under `/tmp/danube-bench-*`. Never share or reuse a `--data-dir` across tasks with different auth or node modes, and always clean up broker processes and temp dirs when finished.
3. **Respect the surface boundary:**
   - Use **CLI** for node lifecycle (`danube up ...`), data-plane messaging (`danube produce`, `danube consume --limit <N> -o jsonl`), and online token minting (`danube auth token issue`).
   - Use **`danube mcp`** (stdio JSON-RPC via `danube mcp` or stateless HTTP `/mcp` via `danube mcp --http`) for all admin, topic, schema, RBAC, replay/branch, cluster, and diagnostic steps specified in `tasks/0N_*.md`. Do not silently fall back to CLI admin commands when a task requires MCP.
4. **Understand the MCP `2026-07-28` wire format:**
   - `danube mcp` implements stateless MCP `2026-07-28` (`server/discover`, `ToolAnnotations`, `_meta`, `danube://metrics`, built-in prompts). Stateless stdio and HTTP calls require `params._meta` containing `io.modelcontextprotocol/protocolVersion` and `io.modelcontextprotocol/clientCapabilities`.
   - Over HTTP (`--http <ADDR>`), send `POST http://<ADDR>/mcp` with `MCP-Protocol-Version: 2026-07-28`, `Mcp-Method: <method>` (for example `server/discover` or `tools/call`), `Accept: application/json, text/event-stream`, and `Mcp-Name: <tool>` for `tools/call`. Responses are direct JSON without stateful session IDs.
5. **Audit MCP output critically:** inspect tool responses for missing fields, stale numbers, unclear errors, or contradictions with live broker state, and log every issue clearly.
6. **Run all 8 tasks and verifiers:**
   - Tasks `01` through `05`: run sequentially on an unsecured `standalone` node (restart it cleanly in Task `04`).
   - Task `06`: run on a dedicated `standalone --auth auto-tls` node with `DANUBE_ENDPOINT`, `DANUBE_TLS_CA`, and `DANUBE_TOKEN` exported.
   - Task `07`: run on an unsecured `standalone` node + Cargo (`danube-client`) for Rust SDK agent primitives.
   - Task `08`: run on a dedicated 2-node Raft cluster (`danube up cluster`) using `--admin-listen` and `--raft-port`, with `DANUBE_ENDPOINT` pointing to Broker 1's admin port.
   - Run `DANUBE_BIN=./target/debug/danube bash agent_bench/verify/0N_*.sh` while each task's node/cluster is still up.
7. **Report honestly for human readers:** write or update `agent_bench/reports/<version>.md` using [reports/TEMPLATE.md](reports/TEMPLATE.md). Record exact `PASS`, `PARTIAL`, or `FAIL` results, categorize issues clearly (`Blocker / Bug`, `MCP Gap`, `UX Friction`, `Expected Guardrail`), and never weaken verify assertions to hide real broker or MCP gaps.

## Reference files

- Human overview: [README.md](README.md)
- Task specs: `tasks/01_bootstrap_and_cluster_ops.md` through `tasks/08_multi_node_cluster_ops.md`
- Deterministic checks: `verify/01_bootstrap_and_cluster_ops.sh` through `verify/08_multi_node_cluster_ops.sh`
- Repo-wide rules and architecture: [../AGENTS.md](../AGENTS.md)
- Latest baseline report: [reports/v0.17.0.md](reports/v0.17.0.md)
