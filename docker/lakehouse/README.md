# Lakehouse quickstart

Stream into Danube, query the same data as an Iceberg table.

```bash
cd docker/lakehouse
docker compose up -d --build
docker exec lakehouse-danube danube produce /default/orders \
  -m '{"id":1,"item":"book","qty":2}' --count 1000 --interval 10
docker exec lakehouse-danube danube cluster lakehouse status
```

What runs:

- `s3`: S3 storage on http://localhost:9000 ([versitygw](https://github.com/versity/versitygw), keys `lakehouse` / `lakehouse-secret`). Bucket `danube` holds Danube segments, bucket `warehouse` the Iceberg tables.
- `iceberg-rest`: an Iceberg REST catalog on http://localhost:8181.
- `danube`: a standalone node built with `--features lakehouse`.
- `danube-setup`: runs once. It sets object-store cluster storage and applies [`lakehouse.yaml`](lakehouse.yaml): the partitioned topic `/default/orders` and its export to the table `default.orders`.

All settings live in Raft. No YAML is mounted into the broker.

## When do rows appear?

Export reads sealed segments from object storage:

1. The WAL rolls a segment (64 KiB in this demo, `danube cluster wal --rotate-max-bytes`).
2. Sealed segments are uploaded every 300s.
3. The export flushes every 30s (`flush_interval_seconds` in `lakehouse.yaml`).

So the first rows show up about 5 minutes after the first messages. `status` shows the progress per partition:

```
/default/orders-part-0  table=orders  broker=…  exported=499  durable=499  lag=0
/default/orders-part-1  table=orders  broker=…  exported=499  durable=499  lag=0
```

## Query with DuckDB

```sql
INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE s3, KEY_ID 'lakehouse', SECRET 'lakehouse-secret',
               ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1');
ATTACH 'warehouse' AS lake (TYPE iceberg, ENDPOINT 'http://localhost:8181', AUTHORIZATION_TYPE 'none');

SELECT partition_id, count(*), min(publish_ts), max(publish_ts)
FROM lake.default.orders GROUP BY partition_id;
```

Schema-less topics land in an envelope: `offset`, `publish_time`, `producer_name`, `routing_key`, `payload`, `attributes_json`, plus `publish_ts` and `partition_id`. Register a JSON Schema or Avro subject for the topic to get typed columns.

## Change what is exported

```bash
docker exec lakehouse-danube danube topic create /default/clicks --dispatch-strategy reliable
docker exec lakehouse-danube danube topic lakehouse enable /default/clicks --partition hour
docker exec lakehouse-danube danube topic lakehouse disable /default/orders
docker exec lakehouse-danube danube cluster lakehouse show
```

## Clean up

```bash
docker compose down -v
```
