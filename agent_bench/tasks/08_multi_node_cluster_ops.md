# Task 08: Multi-Node Cluster Ops, Desired State and Rebalancing

## Goal

Verify the agent can form a 2-node Raft cluster via MCP (`add_cluster_node`, `promote_cluster_node`), configure shared cluster storage, apply a declarative desired-state manifest (`dry_run` + apply), move topics across brokers (`trigger_rebalance` / `unload_broker`), and confirm stored messages survive broker moves.

## Preconditions

- `danube` binary is on `PATH` (or `DANUBE_BIN` is set).
- Ports `6660`, `50061`, `7660`, `6661`, `50062`, `7661` are free on `127.0.0.1`.
- Working directory `/tmp/danube-bench-08` is empty.

## Prompt for the agent

> 1. Start two cluster nodes in `/tmp/danube-bench-08`:
>    - Broker 1 (seed): `danube up cluster --single-node --listen 127.0.0.1:6660 --admin-listen 127.0.0.1:50061 --raft-port 7660 --data-dir /tmp/danube-bench-08/broker-1`
>    - Broker 2 (join): `danube up cluster --join --listen 127.0.0.1:6661 --admin-listen 127.0.0.1:50062 --raft-port 7661 --data-dir /tmp/danube-bench-08/broker-2`
> 2. Connect `danube mcp` to Broker 1 (`--endpoint http://127.0.0.1:50061`).
> 3. Using Danube MCP:
>    - Call `cluster_status` on Broker 1 and inspect the initial 1-node voter cluster.
>    - Call `add_cluster_node` with `node_addr: "http://127.0.0.1:50062"` (Broker 2's admin endpoint) to add Broker 2 as a Raft learner, then call `promote_cluster_node` (`confirm_destructive: true`) to make it a voter.
>    - Call `list_brokers` and `cluster_status` to confirm 2 active brokers and 2 Raft voters.
> 4. Using Danube MCP, configure shared segment storage (`cluster_configure_storage` with `mode: "shared_fs"`, `root: "/tmp/danube-bench-08/shared-segments"`) and confirm `cluster_configure_load_manager` accepts a rebalancing strategy update.
> 5. Using Danube MCP `apply_desired_state`:
>    - First preview with `dry_run: true` for namespace `clusterbench` and 4 reliable topics (`/clusterbench/orders`, `/clusterbench/payments`, `/clusterbench/inventory`, `/clusterbench/shipping`).
>    - Then apply with `dry_run: false` and verify all 4 topics exist.
> 6. Produce 3 messages (`order-1`, `order-2`, `order-3`) to `/clusterbench/orders` via CLI (`DANUBE_ENDPOINT=http://127.0.0.1:6660` or `http://127.0.0.1:50061`).
> 7. Using Danube MCP:
>    - Inspect `get_cluster_balance` and preview `trigger_rebalance` (`dry_run: true`).
>    - Identify which broker owns `/clusterbench/orders`, preview `unload_broker` (`dry_run: true`), then execute `unload_broker` (`dry_run: false`, `confirm_destructive: true`) to move its topics to the other broker, and reactivate the drained broker with `activate_broker`.
>    - Call `peek_messages` on `/clusterbench/orders` and confirm all 3 messages (`offset=0..2`) survived the broker move.

## Expected surface usage

- **CLI (`danube-bootstrap`, `danube-messaging`):** `danube up cluster --single-node`, `danube up cluster --join`, `danube produce`.
- **MCP:** `cluster_status`, `add_cluster_node`, `promote_cluster_node`, `list_brokers`, `cluster_configure_storage`, `cluster_configure_load_manager`, `apply_desired_state` (`dry_run` + apply), `get_cluster_balance`, `trigger_rebalance`, `unload_broker`, `activate_broker`, `describe_topic`, `peek_messages`.

## Verification

Run while both cluster nodes are up:

```bash
DANUBE_ENDPOINT=http://127.0.0.1:50061 \
bash agent_bench/verify/08_multi_node_cluster_ops.sh
```
