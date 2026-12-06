#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/common.sh"

export DANUBE_ENDPOINT="${DANUBE_ENDPOINT:-http://127.0.0.1:50061}"

echo "=== Verifying Task 08: Multi-Node Cluster Ops, Desired State and Rebalancing ==="

status_out="$("$DANUBE_BIN" cluster status)"
voters_line="$(echo "$status_out" | grep 'Voters:' || true)"
if echo "$voters_line" | grep -qE '\[[0-9]+,\s*[0-9]+\]'; then
  pass "Cluster status reports 2 Raft voters ($voters_line)"
else
  echo "$status_out" >&2
  fail "Cluster status did not report 2 Raft voters"
fi

brokers_out="$("$DANUBE_BIN" broker list --output json)"
active_count="$(echo "$brokers_out" | grep -c '"broker_status": "active"' || true)"
if [ "$active_count" -ge 2 ]; then
  pass "At least 2 active brokers are registered ($active_count)"
else
  echo "$brokers_out" >&2
  fail "Expected at least 2 active brokers, found $active_count"
fi

topics_out="$("$DANUBE_BIN" namespace topics clusterbench --output json)"
assert_contains "$topics_out" '/clusterbench/orders' "Topic /clusterbench/orders exists"
assert_contains "$topics_out" '/clusterbench/payments' "Topic /clusterbench/payments exists"
assert_contains "$topics_out" '/clusterbench/inventory' "Topic /clusterbench/inventory exists"
assert_contains "$topics_out" '/clusterbench/shipping' "Topic /clusterbench/shipping exists"

peek_out="$("$DANUBE_BIN" topic peek /clusterbench/orders --start-offset 0 --count 5)"
assert_contains "$peek_out" "offset=2" "Stored messages (offset=0..2) survived broker move on /clusterbench/orders"

export_out="$("$DANUBE_BIN" cluster export-config)"
assert_contains "$export_out" "shared_fs" "Cluster storage export reflects shared_fs configuration"

echo "Task 08 verification passed."

