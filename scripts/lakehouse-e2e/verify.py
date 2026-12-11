"""Check an exported Iceberg table through DuckDB and the REST catalog.

Asserts that the table holds exactly the expected number of rows, that no
(partition_id, offset) pair appears twice, that it is partitioned by
day(publish_ts), and that every snapshot records the exported offset of the
partition it came from.

    python3 scripts/lakehouse-e2e/verify.py --expected 300 --table default.orders
"""

import argparse
import json
import os
import sys
import urllib.request

import duckdb

REST = "http://127.0.0.1:8181"


def fail(msg: str) -> None:
    print(f"FAIL: {msg}", file=sys.stderr)
    sys.exit(1)


def table_metadata(namespace: str, table: str) -> dict:
    with urllib.request.urlopen(f"{REST}/v1/namespaces/{namespace}/tables/{table}") as r:
        return json.load(r)["metadata"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", type=int, required=True)
    parser.add_argument("--table", default="default.orders")
    args = parser.parse_args()
    namespace, table = args.table.split(".", 1)

    meta = table_metadata(namespace, table)
    spec = meta["partition-specs"][-1]["fields"]
    if [(f["name"], f["transform"]) for f in spec] != [("publish_ts_day", "day")]:
        fail(f"unexpected partition spec: {spec}")
    for snap in meta.get("snapshots", []):
        keys = [k for k in snap["summary"] if k.startswith("danube.offset.")]
        if len(keys) != 1:
            fail(f"snapshot {snap['snapshot-id']} has offset keys {keys}")

    con = duckdb.connect()
    for stmt in [
        "INSTALL iceberg",
        "LOAD iceberg",
        "INSTALL httpfs",
        "LOAD httpfs",
        f"CREATE SECRET (TYPE s3, KEY_ID '{os.environ['S3_KEY']}', SECRET '{os.environ['S3_SECRET']}', "
        "ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')",
        f"ATTACH 'warehouse' AS lake (TYPE iceberg, ENDPOINT '{REST}', "
        "AUTHORIZATION_TYPE 'none')",
    ]:
        con.execute(stmt)

    rows, distinct, partitions = con.execute(
        f'SELECT count(*), count(DISTINCT (partition_id, "offset")), '
        f"count(DISTINCT partition_id) FROM lake.{namespace}.{table}"
    ).fetchone()
    print(f"rows={rows} distinct={distinct} partitions={partitions} "
          f"snapshots={len(meta.get('snapshots', []))}")
    if distinct != rows:
        fail(f"{rows - distinct} duplicate rows")
    if rows != args.expected:
        fail(f"expected {args.expected} rows, found {rows}")
    if partitions != 2:
        fail(f"expected rows from 2 partitions, found {partitions}")
    print("ok")


if __name__ == "__main__":
    main()
