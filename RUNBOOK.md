 # FinCore daily pipeline — on-call runbook

DAG `fincore_daily_pipeline`, schedule `30 0 * * *` UTC. The 00:30 run on calendar day D processes trading day **D−1**. `ds` is that trading day, and the logical date is `<ds>T00:30:00Z` (the 7 Oct run processes `2026-10-06`). One run at a time. The 6-hour SLA sits on `dbt.dbt_test`: finish by **06:30 UTC**.

Re-running a `ds` replaces that day. `load.delete_today_partition` deletes `raw.*` for that `source_dt`, and each COPY deletes and reloads its own table. Other dates stay.

## Pipeline overview

```
wait_for_{trades,market_data,portfolio}  →  extract_*  →  extract_complete
        →  spark_etl  →  quality_gate
              ├── abort_for_quality
              └── load.delete_today_partition
                    → copy_clean_trades → copy_market_data
                    → copy_portfolio → copy_portfolio_pnl
                    → dbt.dbt_run → dbt.dbt_test   (SLA ends here)
```

`s3://fincore-raw/` holds the arrival files. `s3://fincore-processed/` holds clean parquet plus `portfolio_pnl/dt=<ds>/<ds>_metrics.json`. Rejects go to `s3://fincore-quarantine/`. COPY lands in warehouse `raw` (`trades`, `market_data`, `portfolio`, `portfolio_pnl`). dbt builds `staging` views and `marts` tables, including `marts.agg_portfolio_pnl`.

Object storage is MinIO. Sensors use connection `minio_s3`. Spark and COPY use `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, and `MINIO_SECRET_KEY`. `spark_etl` is `spark-submit --master local[*]` inside the Airflow container, not the Spark master on port 8081.

Raw keys: `trades/dt=<ds>/<ds>_fix_trades.txt`, `market_data/dt=<ds>/<ds>_{equity,fx,fixed_income,futures}.csv`, `portfolio/dt=<ds>/<ds>_portfolio.json`.

## How to check pipeline status

Airflow grid: [http://localhost:8080/dags/fincore_daily_pipeline/grid](http://localhost:8080/dags/fincore_daily_pipeline/grid). MinIO console: [http://localhost:9001](http://localhost:9001). Log dashboard: `python monitoring/serve.py`, then [http://127.0.0.1:8765](http://127.0.0.1:8765).

Failed tasks post to Slack when `SLACK_WEBHOOK_URL` is set. Otherwise the text is only in the task log. `dbt.dbt_test` posts on failure and stays **success**. Treat that Slack message as an incident.

On the grid, the three sensors, three extracts, `spark_etl`, `quality_gate`, four `load.copy_*` tasks, `dbt.dbt_run`, and `dbt.dbt_test` should be green. Then check:

1. `quality_gate` log: `Quality gate PASS`, reject rate under 2%, `pnl_unresolvable_count` under 100. Same file: `s3://fincore-processed/portfolio_pnl/dt=<ds>/<ds>_metrics.json`.
2. `SELECT source_dt, count(*) FROM raw.trades GROUP BY 1` (repeat for `market_data`, `portfolio`, `portfolio_pnl`).
3. `SELECT max(pnl_date) FROM marts.agg_portfolio_pnl` equals `ds`.
4. If `dbt.dbt_test` is still open at 06:30 UTC, the SLA callback has fired.

## Common failures

### Market data sensor timed out

`wait_for_market_data` pokes every 10 minutes and fails after 4 hours (`retries=0`). Slack says `Source missing: market_data`.

1. Read `ds` from the task log.
2. In MinIO, bucket `fincore-raw`, prefix `market_data/dt=<ds>/`, confirm four non-empty files: `<ds>_equity.csv`, `<ds>_fx.csv`, `<ds>_fixed_income.csv`, `<ds>_futures.csv`. A zero-byte file fails the next extract.
3. If a file is missing, page Market Data Ops. Do not clear yet. A clear before the files exist burns another 4 hours.
4. When all four objects are present, clear `wait_for_market_data` with downstream. The other sensors can stay success.

### Spark job failed with OutOfMemoryError

`spark_etl` already retries 3 times, 15 minutes apart, and times out at 2 hours. `Java heap space` or `GC overhead` will repeat until the heap changes. The driver is the Airflow container. `SPARK_WORKER_MEMORY` applies to the unused Spark worker, not this job.

1. Confirm the OOM is on the `spark-submit` process and note `ds`.
2. `docker stats airflow-scheduler-fincore --no-stream`.
3. In `dags/fincore_daily_pipeline.py`, add `--driver-memory 2g --conf spark.driver.maxResultSize=512m` to the `spark-submit` line, then recreate the scheduler so it loads the DAG. Keep the driver smaller than free host memory.
4. Clear `spark_etl` and downstream only. Extracts are read-only.
5. A second OOM on the same day stops here. Note the log stage (`cleaning FIX trades`, `cleaning market data`, `cleaning portfolio`, or the P&L write) and page the secondary. Do not raise retries while the heap is exhausted.

### dbt test failure on `agg_portfolio_pnl`

`assert_agg_portfolio_pnl_matches_trades` fails when `marts.agg_portfolio_pnl.total_pnl` is distinct from `sum(marts.fct_daily_trades.realized_pnl)` for the same portfolio and date. Both sides null (no trades) passes. One side null fails. The Airflow task stays green. Start from the Slack tail or the `dbt.dbt_test` log (`exit=1`).

1. Re-run the test inside the scheduler:

   ```bash
   docker compose exec airflow-scheduler-fincore dbt test \
     --select assert_agg_portfolio_pnl_matches_trades \
     --project-dir /opt/airflow/dbt/fincore_analytics \
     --profiles-dir /opt/airflow/dbt/fincore_analytics
   ```

2. On the warehouse (`localhost:5433`), list the mismatches:

   ```sql
   SELECT portfolio_id, pnl_date, agg_total_pnl, trade_total_pnl
   FROM (
     SELECT coalesce(a.portfolio_id, t.portfolio_id) AS portfolio_id,
            coalesce(a.pnl_date, t.pnl_date) AS pnl_date,
            a.total_pnl AS agg_total_pnl, t.total_pnl AS trade_total_pnl
     FROM marts.agg_portfolio_pnl a
     FULL OUTER JOIN (
       SELECT portfolio_id, trade_date AS pnl_date, sum(realized_pnl) AS total_pnl
       FROM marts.fct_daily_trades
       WHERE portfolio_id IS NOT NULL AND trade_date IS NOT NULL
       GROUP BY 1, 2
     ) t ON a.portfolio_id = t.portfolio_id AND a.pnl_date = t.pnl_date
   ) c
   WHERE agg_total_pnl IS DISTINCT FROM trade_total_pnl;
   ```

3. A null on one side means that portfolio-date is missing from `fct_daily_trades` or came only from `stg_portfolio`. Compare `raw.trades` and `raw.portfolio` for that `source_dt`. Two different numbers means the mart sum does not match trade-level realized P&L. After `raw` for `ds` is right, clear `dbt.dbt_run` downstream. Marts are full tables, so this rebuilds every date in `raw`.
4. `marts.agg_portfolio_pnl` for the bad `pnl_date` is not signed off until this test is green.

### S3 COPY failed with an S3 permissions error

`load.copy_*` reads `s3a://fincore-processed/<dataset>/dt=<ds>/`, writes a CSV, then PostgreSQL `COPY FROM STDIN`. `AccessDenied`, `InvalidAccessKeyId`, `SignatureDoesNotMatch`, or HTTP 403 is an object-storage denial. An earlier task may already have deleted that `source_dt`.

1. Note the dataset: `trades`, `market_data`, `portfolio`, or `portfolio_pnl/dt=<ds>/<ds>_pnl.parquet`.
2. `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` on the scheduler must match the MinIO root user. After a rotation, recreate the scheduler: `docker compose up -d airflow-scheduler`.
3. Prove list works before any clear (replace `<ds>`):

   ```bash
   docker compose exec airflow-scheduler-fincore python -c "import os,boto3; c=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY']); print(c.list_objects_v2(Bucket='fincore-processed',Prefix='trades/dt=<ds>/',MaxKeys=5).get('KeyCount'))"
   ```

   An exception is the same denial. `KeyCount` 0 with no exception means the prefix is empty.
4. After list succeeds, clear from `load.delete_today_partition` downstream so the day is deleted once and copied again.

## Re-run a specific date

The logical date is `<ds>T00:30:00`, not midnight. A window of `YYYY-MM-DD` to `YYYY-MM-DD` matches nothing.

```bash
docker compose exec airflow-scheduler-fincore airflow tasks clear fincore_daily_pipeline \
  -s <ds>T00:30:00+00:00 -e <ds>T00:30:00+00:00 -d -y
```

`-d` includes downstream. Add `-t spark_etl` (or another task id) to start there. Confirm no run is active first. `catchup` is off, so clearing this logical date is the re-run. Watch until `dbt.dbt_test` is success. For a dbt incident, also confirm the custom test log says `PASS`.

## Escalation and SLA breach

Acknowledge the first Slack alert within 15 minutes.

| Situation | Page |
| --- | --- |
| File still missing after the 4-hour sensor | Market Data Ops, Trade Capture, or Portfolio Systems, matching the sensor |
| HTTP 403, MinIO down, or warehouse unreachable | Platform on-call |
| OOM after the driver-memory change, or the quality gate still failing | Data platform secondary |
| Not recovered by 06:00 UTC, or the 06:30 SLA miss | Data platform secondary, then mart consumers in `#fincore-alerts` |

SLA breach:

1. The callback posts `SLA miss on fincore_daily_pipeline` and the tasks still open. Acknowledge in `#fincore-alerts` within 15 minutes, or at once at 06:30 UTC.
2. State which `ds` is late and whether `max(pnl_date)` is still the previous trading day.
3. If the run is still moving and none of the failures above apply, let it finish and post when `dbt.dbt_test` completes.
4. If it is failed or idle, use the matching recovery and clear from the failed task with downstream.
5. At 06:30 UTC with the mart still stale, page the secondary. Include the run id, task, `ds`, and the last log line. Do not start a second run while one is active.
