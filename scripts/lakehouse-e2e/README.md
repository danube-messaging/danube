# Lakehouse end-to-end test

A 3-broker cluster exports the partitioned topic `/default/orders` to an Iceberg REST catalog on S3 ([versitygw](https://github.com/versity/versitygw), since MinIO no longer publishes images), then checks the result with DuckDB. Same scenario as the `lakehouse-e2e.yml` workflow.

```bash
cargo build --release -p danube-broker --features lakehouse
pip install -r scripts/lakehouse-e2e/requirements.txt
scripts/lakehouse-e2e/lakehouse-e2e.sh all
```

`all` runs `services`, `cluster` and `test`, prints logs on failure and always cleans up. Run the phases one by one to keep the cluster up:

```bash
scripts/lakehouse-e2e/lakehouse-e2e.sh services   # S3 (versitygw) + Iceberg REST catalog (docker)
scripts/lakehouse-e2e/lakehouse-e2e.sh cluster    # 3 brokers, S3 cluster storage
scripts/lakehouse-e2e/lakehouse-e2e.sh test
scripts/lakehouse-e2e/lakehouse-e2e.sh logs
scripts/lakehouse-e2e/lakehouse-e2e.sh cleanup
```

What `test` checks:

1. A rest catalog without `uri` is rejected; `danube apply` of [`docker/lakehouse/lakehouse.yaml`](../../docker/lakehouse/lakehouse.yaml) stores the settings and creates the topic.
2. 200 messages are exported. Partitions are moved (`danube topic unload`) to seal their segments at once instead of waiting for the 300s segment upload.
3. After the move, the new owners export 100 more.
4. `danube topic lakehouse status` accepts a partition path.
5. The owner of `part-0` is killed (`kill -9`) and restarted; export resumes from the committed offset.
6. After `danube topic lakehouse disable`, new messages are not exported.

After steps 2, 3, 5 and 6, [`verify.py`](verify.py) checks through DuckDB that the table has exactly the expected rows, no duplicate `(partition_id, offset)`, rows from both partitions, a `day(publish_ts)` partition spec and one `danube.offset.*` key per snapshot.

Needs docker, `nc`, `curl` and Python 3 with `duckdb`. Uses ports 6650-6652, 50051-50053, 7650-7652, 9000 and 8181; data goes to `./danube-data/lakehouse-e2e` and logs to `./temp/lakehouse-e2e`. Set `DANUBE_BIN` to use another binary.
