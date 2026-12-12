#!/usr/bin/env bash
# Lakehouse end-to-end test: a 3-broker cluster exports a partitioned topic to an
# Iceberg REST catalog on S3 (versitygw), and the export follows topic moves and restarts.
#
# Usage (from the repo root):
#   scripts/lakehouse-e2e/lakehouse-e2e.sh all        # services, cluster, test, cleanup
#   scripts/lakehouse-e2e/lakehouse-e2e.sh services   # S3 (versitygw) + Iceberg REST catalog
#   scripts/lakehouse-e2e/lakehouse-e2e.sh cluster    # 3 brokers, S3 cluster storage
#   scripts/lakehouse-e2e/lakehouse-e2e.sh test       # the scenario
#   scripts/lakehouse-e2e/lakehouse-e2e.sh logs       # broker and catalog logs
#   scripts/lakehouse-e2e/lakehouse-e2e.sh cleanup    # stop brokers, remove containers
#
# Needs: a danube binary built with --features lakehouse (DANUBE_BIN, default
# ./target/release/danube), docker, nc, curl, python3 with duckdb
# (scripts/lakehouse-e2e/requirements.txt).
#
# Ports: brokers 6650-6652, admin 50051-50053, Raft 7650-7652, S3 9000,
# Iceberg REST 8181.

set -euo pipefail

BIN=${DANUBE_BIN:-./target/release/danube}
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
DATA=./danube-data/lakehouse-e2e
LOGS=./temp/lakehouse-e2e
NET=danube-lakehouse-e2e

# MinIO no longer publishes images; versitygw is a small S3 gateway over a
# local directory.
S3_IMAGE=${S3_IMAGE:-versity/versitygw:v1.12.0}
S3_KEY=e2e-access-key
S3_SECRET=e2e-secret-key
REST_IMAGE=${ICEBERG_REST_IMAGE:-apache/iceberg-rest-fixture:1.10.0}

export DANUBE_ENDPOINT=http://127.0.0.1:50051
TOPIC=/default/orders

log() { echo "=== $*"; }
fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# jpy <python expression over d>: d is the JSON read from stdin. Prints the
# value; exits 1 when it is False or None, 0 (silently) when it is True.
jpy() {
  python3 -c '
import json, sys
d = json.load(sys.stdin)
v = eval("(" + sys.argv[1] + ")")
if v is True: sys.exit(0)
if v is False or v is None: sys.exit(1)
print(v)' "$1"
}

brokers() { "$BIN" broker list --output json; }
active_brokers_are_3() { brokers | jpy 'sum(b["broker_status"] == "active" for b in d) == 3'; }
brokers_are_3() { brokers | jpy 'len(d) == 3'; }

wait_for() { # wait_for <description> <seconds> <command...>
  local what=$1 secs=$2
  shift 2
  for _ in $(seq 1 "$secs"); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  fail "timed out after ${secs}s waiting for $what"
}

# ---------------------------------------------------------------- services

cmd_services() {
  log "starting S3 (versitygw) and the Iceberg REST catalog"
  docker network create "$NET" >/dev/null 2>&1 || true

  docker rm -f lh-e2e-s3 lh-e2e-rest >/dev/null 2>&1 || true
  docker run -d --name lh-e2e-s3 --network "$NET" -p 9000:9000 \
    --tmpfs /data --entrypoint /bin/sh "$S3_IMAGE" -c \
    "exec versitygw --port :9000 --access $S3_KEY --secret $S3_SECRET --health /health posix /data" >/dev/null
  wait_for "S3" 60 curl -sf http://127.0.0.1:9000/health

  local bucket
  for bucket in danube warehouse; do
    curl -sf -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_KEY:$S3_SECRET" \
      "http://127.0.0.1:9000/$bucket" >/dev/null || fail "could not create bucket $bucket"
  done

  docker run -d --name lh-e2e-rest --network "$NET" -p 8181:8181 \
    -e AWS_ACCESS_KEY_ID=$S3_KEY -e AWS_SECRET_ACCESS_KEY=$S3_SECRET \
    -e AWS_REGION=us-east-1 \
    -e CATALOG_WAREHOUSE=s3://warehouse/ \
    -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO \
    -e CATALOG_S3_ENDPOINT=http://lh-e2e-s3:9000 \
    -e CATALOG_S3_PATH__STYLE__ACCESS=true \
    "$REST_IMAGE" >/dev/null
  wait_for "Iceberg REST catalog" 90 curl -sf http://127.0.0.1:8181/v1/config
  log "services ready"
}

# ----------------------------------------------------------------- cluster

start_broker() { # start_broker <index>
  local i=$1
  nohup "$BIN" up cluster \
    --listen 0.0.0.0:$((6650 + i)) \
    --admin-listen 0.0.0.0:$((50051 + i)) \
    --raft-port $((7650 + i)) \
    --data-dir "$DATA/broker-$i" \
    --seed-nodes "0.0.0.0:7650,0.0.0.0:7651,0.0.0.0:7652" \
    >>"$LOGS/broker-$i.log" 2>&1 &
  echo $! >"$LOGS/broker-$i.pid"
}

cmd_cluster() {
  log "starting 3 brokers ($BIN)"
  "$BIN" cluster lakehouse --help >/dev/null || fail "$BIN has no lakehouse commands"
  rm -rf "$DATA"
  mkdir -p "$DATA" "$LOGS"
  : >"$LOGS/broker-0.log"
  : >"$LOGS/broker-1.log"
  : >"$LOGS/broker-2.log"
  export RUST_LOG=${RUST_LOG:-info,openraft::replication=off,openraft=error,danube_iceberg=info}
  for i in 0 1 2; do start_broker "$i"; done
  for i in 0 1 2; do
    wait_for "broker $i" 90 nc -z 127.0.0.1 $((50051 + i))
    wait_for "broker $i client port" 30 nc -z 127.0.0.1 $((6650 + i))
  done
  wait_for "3 registered brokers" 60 brokers_are_3

  for id in $(brokers | jpy '" ".join(b["broker_id"] for b in d if b["broker_status"] != "active")'); do
    "$BIN" broker activate --broker-id "$id" --reason lakehouse-e2e
  done

  log "S3 cluster storage"
  "$BIN" cluster storage object-store --backend s3 --root s3://danube/segments \
    --option endpoint=http://127.0.0.1:9000 --option region=us-east-1 \
    --option access_key="$S3_KEY" --option secret_key="$S3_SECRET"
  log "cluster ready"
}

# -------------------------------------------------------------------- test

status_json() { "$BIN" cluster lakehouse status --output json; }

# Total messages sealed and exported across the partitions of $TOPIC.
exported_total() {
  status_json | jpy "(lambda p: sum(t['durable_offset'] + 1 for t in p)
    if len(p) == 2 and all(t['durable_offset'] is not None
                           and t['exported_offset'] == t['durable_offset'] for t in p)
    else -1)([t for t in d['topics'] if t['topic'].startswith('$TOPIC-part-')])"
}

wait_exported() { # wait_exported <expected total>
  local want=$1 got=-1
  for _ in $(seq 1 120); do
    got=$(exported_total)
    if [ "$got" = "$want" ]; then
      log "exported $got messages"
      return 0
    fi
    sleep 2
  done
  status_json || true
  fail "expected $want exported messages, status reports $got"
}

owners() { status_json | jpy '",".join(t["broker_id"] for t in d["topics"])'; }

produce() { # produce <count> <tag>
  RUST_LOG=warn "$BIN" produce "$TOPIC" --endpoint http://127.0.0.1:6650 \
    -m "{\"tag\":\"$2\",\"item\":\"widget\"}" --count "$1" --interval 10 >/dev/null
}

# Seal and upload the partitions' segments now (instead of the 300s export
# interval) by moving them to another broker.
move_partitions() {
  for p in 0 1; do
    "$BIN" topic unload "$TOPIC-part-$p" >/dev/null
  done
}

verify() { # verify <expected rows>
  S3_KEY=$S3_KEY S3_SECRET=$S3_SECRET python3 "$HERE/verify.py" --expected "$1" --table default.orders
}

cmd_test() {
  local manifest="$LOGS/lakehouse.yaml"
  mkdir -p "$LOGS"
  sed -e 's|http://iceberg-rest:8181|http://127.0.0.1:8181|' \
    -e 's|flush_interval_seconds: 30|flush_interval_seconds: 3|' \
    -e 's|poll_interval_seconds: 5|poll_interval_seconds: 2|' \
    -e '/schema_subject:/d' \
    docker/lakehouse/lakehouse.yaml >"$manifest"

  log "1. settings: invalid catalog is rejected, manifest is applied"
  if "$BIN" cluster lakehouse catalog --type rest >"$LOGS/bad-catalog.out" 2>&1; then
    fail "a rest catalog without uri was accepted"
  fi
  grep -q "uri" "$LOGS/bad-catalog.out" || fail "missing-uri error does not name 'uri'"
  "$BIN" apply -f "$manifest"
  "$BIN" cluster lakehouse show --output json | jpy '
d["config"]["catalog"]["type"] == "rest"
  and d["config"]["topics"]["/default/orders"]["table"] == "orders"' ||
    fail "lakehouse settings not stored"

  log "2. first export: 200 messages, moved to seal the segments"
  produce 200 first
  local before
  before=$(owners)
  move_partitions
  wait_exported 200
  verify 200

  log "3. hand-over: export continues on the new owners"
  local after
  after=$(owners)
  echo "owners before: $before, after: $after"
  [ "$before" != "$after" ] || fail "partitions did not move"
  produce 100 second
  move_partitions
  wait_exported 300
  verify 300

  log "4. partition path status"
  "$BIN" topic lakehouse status "$TOPIC-part-0" --output json |
    jpy 'len(d["topics"]) == 1 and d["topics"][0]["topic"] == "/default/orders-part-0"' ||
    fail "status for a partition path"

  log "5. restart: kill the owner of part-0 and start it again"
  local owner port i
  owner=$(status_json | jpy 'next(t["broker_id"] for t in d["topics"] if t["topic"] == "/default/orders-part-0")')
  port=$(brokers | jpy "next(b['broker_addr'].rsplit(':', 1)[1] for b in d if b['broker_id'] == '$owner')")
  i=$((port - 6650))
  log "owner $owner is broker-$i"
  kill -9 "$(cat "$LOGS/broker-$i.pid")"
  sleep 2
  start_broker "$i"
  wait_for "broker $i after restart" 90 nc -z 127.0.0.1 $((50051 + i))
  wait_for "3 active brokers after restart" 90 active_brokers_are_3
  produce 100 third
  move_partitions
  wait_exported 400
  verify 400

  log "6. disable: new messages are no longer exported"
  "$BIN" topic lakehouse disable "$TOPIC"
  if "$BIN" topic lakehouse status "$TOPIC" >/dev/null 2>&1; then
    fail "status still lists a disabled topic"
  fi
  sleep 12 # supervisors stop the workers (5s reconcile)
  produce 50 fourth
  move_partitions
  sleep 20 # long enough for an export to happen if a worker were still running
  verify 400

  log "PASS: lakehouse e2e"
}

# -------------------------------------------------------------------- logs

cmd_logs() {
  for i in 0 1 2; do
    echo "----- broker-$i (lakehouse lines, last 80) -----"
    grep -aE "danube_iceberg|danube::lakehouse|ERROR|WARN|panicked" "$LOGS/broker-$i.log" 2>/dev/null | tail -n 80 || true
  done
  echo "----- iceberg REST catalog (last 60) -----"
  docker logs --tail 60 lh-e2e-rest 2>&1 || true
}

# ----------------------------------------------------------------- cleanup

cmd_cleanup() {
  for i in 0 1 2; do
    if [ -f "$LOGS/broker-$i.pid" ]; then
      kill -9 "$(cat "$LOGS/broker-$i.pid")" 2>/dev/null || true
      rm -f "$LOGS/broker-$i.pid"
    fi
  done
  docker rm -f lh-e2e-s3 lh-e2e-rest >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$DATA"
}

case "${1:-}" in
services) cmd_services ;;
cluster) cmd_cluster ;;
test) cmd_test ;;
logs) cmd_logs ;;
cleanup) cmd_cleanup ;;
all)
  trap 'status=$?; [ $status -ne 0 ] && cmd_logs; cmd_cleanup; exit $status' EXIT
  cmd_services
  cmd_cluster
  cmd_test
  ;;
*)
  sed -n '2,20p' "$0"
  exit 2
  ;;
esac
