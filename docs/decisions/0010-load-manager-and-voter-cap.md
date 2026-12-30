# 0010: Raft voter cap

**Status:** Accepted. The load manager part is replaced by [0015](0015-load-manager.md).

## Voter cap

- Raft voters are capped (`/cluster/config/target_voter_count`, default 5). Extra brokers join as **non-voting learners**: they serve topics and replicate metadata but do not slow commits or affect quorum.
- `danube cluster node promote` refuses to exceed the cap.
- SIGTERM drains a broker's topics instead of changing Raft membership, so rolling restarts do not churn quorum. When no other active broker could take the topics, the broker keeps them and exits (0002).

## Why

- Serving capacity (brokers) and consensus size (voters) scale independently: 3 or 5 voters with 50 brokers is fine.
- Scale-in and restarts do not risk quorum.
