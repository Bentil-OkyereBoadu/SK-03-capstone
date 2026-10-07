# SK-03 FinCore

Daily batch pipeline for a synthetic trading book. Airflow waits for one trading day's files in MinIO, Spark cleans them and prices realized P&L, a quality gate decides whether the day may load, and dbt builds the warehouse marts in Postgres.

The scheduled run starts at 00:30 UTC and processes the previous trading day. It must finish by 06:30 UTC. Behavior, thresholds, and package versions are in [REQUIREMENTS.md](REQUIREMENTS.md). What to do when a run fails is in [RUNBOOK.md](RUNBOOK.md).

```
MinIO fincore-raw
  trades FIX log, four market-data CSVs, portfolio JSON
        │  Airflow sensors (4 hour timeout)
        ▼
Spark  clean → fincore-processed, rejects → fincore-quarantine, price P&L
        │  quality gate: reject rate < 2%, unresolved P&L < 100
        ▼
Postgres raw.*     delete that source_dt, then COPY the clean parquet
        ▼
dbt    staging views → fct_daily_trades, agg_portfolio_pnl
```

## Requirements

You need Docker with Compose v2 and about 8 GB of RAM for a full 500,000-trade file. A smaller `--records` value is enough for a local pass. Airflow, Spark, Postgres, MinIO, Java 17, and the pinned Python packages are installed by Compose. See [REQUIREMENTS.md](REQUIREMENTS.md) for versions, buckets, quality gates, and environment variables.

Python 3.11 and a JDK are needed on the host only when the smoke tests below are run outside the Airflow container.

## Configure

From the repo root:

```bash
cp .env.example .env
python -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Put the printed value in `.env` as `AIRFLOW_FERNET_KEY`. Leave `MINIO_ENDPOINT=http://minio:9000` for containers. Set `SLACK_WEBHOOK_URL` if alerts should leave the task log. The Airflow UI login is `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env`.

## Run

```bash
docker compose up -d --build
```

The first build installs PySpark, dbt 1.8, boto3, and the Amazon provider into the Airflow image. Wait until `airflow-init` has exited successfully, then open:

| Service | URL |
| --- | --- |
| Airflow | http://localhost:8080 |
| MinIO console | http://localhost:9001 |
| Warehouse | `localhost:5433` (database, user, and password from `.env`) |
| Run dashboard | `python monitoring/serve.py`, then http://127.0.0.1:8765 |

`docker compose down` stops the stack and keeps volumes. `docker compose down -v` deletes MinIO, Airflow metadata, and the warehouse.

The DAG does not generate source files. Create the buckets, write one trading day, then trigger the run whose logical date is that day at 00:30 UTC. Example for 6 Oct 2026, with a short trade file:

```bash
docker compose exec airflow-scheduler python /opt/airflow/jobs/setup_buckets.py
docker compose exec airflow-scheduler python /opt/airflow/jobs/generate_data/protocol_trade.py --date 2026-10-06 --records 5000
docker compose exec airflow-scheduler python /opt/airflow/jobs/generate_data/market_data.py --date 2026-10-06
docker compose exec airflow-scheduler python /opt/airflow/jobs/generate_data/internal_portfolio.py --date 2026-10-06
docker compose exec airflow-scheduler airflow dags trigger fincore_daily_pipeline --logical-date 2026-10-06T00:30:00+00:00
```

Omit `--records` on the trade generator to write the default 500,000 lines. All three generators must use the same `--date`. The sensors look for that date and will wait up to 4 hours if a file is missing.

Install dbt packages once, from the mounted project, before the first `dbt.dbt_run`:

```bash
docker compose exec airflow-scheduler dbt deps \
  --project-dir /opt/airflow/dbt/fincore_analytics \
  --profiles-dir /opt/airflow/dbt/fincore_analytics
```

Watch the grid at http://localhost:8080/dags/fincore_daily_pipeline/grid. A good run is green through `dbt.dbt_test`. `dbt.dbt_test` stays green even when a test fails, and posts the failure to Slack (or the task log). Confirm the test output before treating the mart as signed off.

To run the same day again, clear that logical date. A midnight-to-midnight window does not match this schedule:

```bash
docker compose exec airflow-scheduler airflow tasks clear fincore_daily_pipeline \
  -s 2026-10-06T00:30:00+00:00 -e 2026-10-06T00:30:00+00:00 -d -y
```

## Test

Smoke tests use a local Spark session and in-memory rows. They do not need MinIO or Postgres. From the repo root, with Java on `PATH` and `pyspark==3.5.1` installed:

```bash
python test/clean/smoke_clean_protocol_trade.py
python test/clean/smoke_clean_market_data.py
python test/clean/smoke_clean_portfolio.py
python test/clean/smoke_etl_pnl.py
```

Each script prints `ok` or `etl pnl smoke passed` and exits non-zero on a failed assert.

dbt tests run inside the scheduler after a load has filled `raw`. `dbt deps` must already have succeeded.

```bash
docker compose exec airflow-scheduler dbt test \
  --project-dir /opt/airflow/dbt/fincore_analytics \
  --profiles-dir /opt/airflow/dbt/fincore_analytics \
  --select stg_trades stg_market_data stg_portfolio fct_daily_trades agg_portfolio_pnl assert_agg_portfolio_pnl_matches_trades
```

`dim_instrument` is not in that selection. Build it with `dbt seed` and `dbt run --select dim_instrument`, then test it the same way. From the host, point dbt at `WAREHOUSE_HOST=localhost` and `WAREHOUSE_PORT=5433`. Inside Compose those variables are already `warehouse` and `5432`.

## Layout

| Path | Role |
| --- | --- |
| `dags/fincore_daily_pipeline.py` | Schedule, sensors, Spark submit, quality branch, COPY, dbt |
| `jobs/generate_data/` | Synthetic FIX trades, market data, and portfolio |
| `jobs/clean_data/` | Clean and quarantine rules |
| `jobs/etl_job.py` | Clean, price, and write the daily P&L outputs |
| `jobs/warehouse_load.py` | Delete `source_dt` and COPY parquet into `raw` |
| `jobs/quality_metrics.py` | Reject-rate and unresolved-P&L limits |
| `fincore_analytics/` | dbt project, seed, and singular P&L test |
| `monitoring/` | Local page over Airflow logs and the metrics JSON |
| `docker-compose.yaml`, `docker/Dockerfile` | Local platform |
| `RUNBOOK.md` | On-call checks and recovery |
