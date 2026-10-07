# Requirements

FinCore is a local daily batch platform. It lands synthetic trades, market data, and portfolio snapshots in object storage, cleans them with Spark, loads one trading day into Postgres, and builds dbt marts. These are the conditions the pipeline is built to meet.

## Functional requirements

1. The DAG `fincore_daily_pipeline` is scheduled at 00:30 UTC (`30 0 * * *`). The run that starts on calendar day D processes trading day D−1. Airflow `ds` is that trading day.
2. Three sources must land in `s3://fincore-raw` before extract starts:
   - `trades/dt=<ds>/<ds>_fix_trades.txt` — FIX 4.4 execution reports, `|`-delimited
   - `market_data/dt=<ds>/<ds>_{equity,fx,fixed_income,futures}.csv`
   - `portfolio/dt=<ds>/<ds>_portfolio.json`
3. Arrival sensors poll every 10 minutes and fail the run after 4 hours if an object is missing. Extract only checks that each object exists and is non-empty. It does not write a second copy.
4. Spark cleans each source into `s3://fincore-processed` and writes rejects to `s3://fincore-quarantine`. The scheduled task runs `etl_job.py --date <ds> --skip-load`, so it prices files that have already landed and does not generate them again.
5. Realized P&L for a trade is `(close_price - average_cost) × quantity × side_multiplier × fx_rate_to_usd`. BUY is +1 and SELL is −1. A trade with no same-day close is `pnl_unresolvable` and is left out of the portfolio total.
6. Spark writes, for that date:
   - `portfolio_pnl/dt=<ds>/<ds>_pnl.parquet`
   - `portfolio_pnl/dt=<ds>/<ds>_pnl_unresolvable.parquet`
   - `portfolio_pnl/dt=<ds>/<ds>_metrics.json`
7. The quality gate passes only when the trade reject rate is under 2% and `pnl_unresolvable_count` is under 100. A failure stops the run at `abort_for_quality` and does not load the warehouse.
8. A passing day is loaded into Postgres schema `raw` (`trades`, `market_data`, `portfolio`, `portfolio_pnl`). Each load deletes that `source_dt` and copies it again, so a re-run replaces the day.
9. dbt then builds `stg_trades`, `stg_market_data`, `stg_portfolio`, `fct_daily_trades`, and `agg_portfolio_pnl`. Staging models are views. Marts are tables. `agg_portfolio_pnl.total_pnl` is the sum of `fct_daily_trades.realized_pnl` for the same portfolio and date.
10. `dim_instrument` and the `instrument_metadata` seed are part of the dbt project. The daily DAG does not select them.
11. One DAG run is active at a time. `dbt.dbt_test` carries a 6-hour SLA, so the 00:30 run must finish by 06:30 UTC. Task failures and SLA misses post to Slack when `SLACK_WEBHOOK_URL` is set. A failing dbt test alerts and leaves the task successful.
12. Incident steps for sensors, Spark memory, the P&L test, S3 permissions, and a date re-run are in [RUNBOOK.md](RUNBOOK.md).

## Data requirements

| Input | Default volume | Notes |
| --- | --- | --- |
| FIX trades | 500,000 lines | About 2% of lines are deliberately invalid so the clean step has rejects and a normal day still passes the gate. `--records` and `--seed` override the generator. |
| Market data | 50,000 quotes | Split evenly across equity, FX, fixed income, and futures. Equity symbols match the trade log. |
| Portfolio | 8,000 positions | 250 accounts. Instruments match the trade and market-data universe. |

Generators create `fincore-raw` if needed. `jobs/setup_buckets.py` also creates `fincore-processed` and `fincore-quarantine`. All three buckets must exist before a full run.

## Quality and test requirements

The warehouse load is blocked unless both gates hold:

- reject rate = `(total_trade_count - clean_trade_count) / total_trade_count` and must be `< 0.02`
- `pnl_unresolvable_count` must be `< 100`

dbt tests on the daily models:

- `fct_daily_trades.order_id` is unique and not null
- `symbol`, `trade_date`, `quantity`, and `price` are not null
- `quantity` and `price` are greater than 0
- `side` is `BUY` or `SELL`
- `stg_market_data.close_price` is greater than 0
- `agg_portfolio_pnl.portfolio_id` and `pnl_date` are not null
- `assert_agg_portfolio_pnl_matches_trades` fails when the mart total is distinct from the sum of trade-level realized P&L

`dim_instrument` additionally requires a unique `instrument_key` and a unique `(asset_class, symbol)` pair. That needs `dbt seed` first.

Spark smoke checks (no warehouse) cover FIX cleaning, market-data close rules, portfolio mark-to-market, and the P&L formula. Commands are in [README.md](README.md).

## Runtime requirements

| Component | Requirement |
| --- | --- |
| Host | Docker Engine with Compose v2. Give Docker at least 8 GB RAM for a full 500,000-trade day. A smaller `--records` value is enough to exercise the DAG. |
| Orchestration | Airflow 2.9.3, Python 3.11, `LocalExecutor`. UI on port 8080. |
| Java | OpenJDK 17 JRE inside the Airflow image (`JAVA_HOME` set in `docker/Dockerfile`). Required on the host only if smoke tests run outside Docker. |
| Spark | PySpark 3.5.1. The DAG submits `--master local[*]` in the Airflow container. The Compose Spark master (UI on port 8081) is not used by that task. |
| Warehouse | Postgres 16. In the Compose network the host name is `warehouse` on port 5432. From the machine running Docker it is `localhost:5433`. |
| Object storage | MinIO, API on port 9000, console on port 9001. Clients use path-style access. |
| dbt | `dbt-core` 1.8.7 and `dbt-postgres` 1.8.2, with `dbt-adapters` 1.7.0 and `dbt-common` 1.10.0. Project requires dbt `>=1.8.0,<1.9.0`. Package `dbt-labs/dbt_utils` 1.3.0 (`dbt deps` before the first run). |
| AWS client | `boto3` 1.34.131 and `apache-airflow-providers-amazon` 8.24.0. Slack provider 8.7.1 is installed for the alert callback. |
| Host Python | Python 3.11 only if generators or smoke tests run outside the Airflow image. Those need `pyspark==3.5.1`. Generators also need `boto3==1.34.131`. |

Python packages for the Airflow image are pinned in `docker/Dockerfile`. Do not upgrade `dbt-core` past the 1.8 line in that image: a newer dbt pulls a protobuf that conflicts with Airflow 2.9.

## Environment

Copy `.env.example` to `.env`. Compose reads it. Values that must be set:

| Variable | Role |
| --- | --- |
| `AIRFLOW_FERNET_KEY` | Required by Airflow. The example leaves it blank. Generate one before the first start (see the README). |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | UI login created by `airflow-init`. |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO console and API. |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | Must match the MinIO root credentials. Used by sensors, Spark, generators, and COPY. |
| `MINIO_ENDPOINT` | `http://minio:9000` inside Compose. Use `http://localhost:9000` only for a client on the host. |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Warehouse login. dbt reads them as `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`, and `WAREHOUSE_DB`. |
| `WAREHOUSE_HOST`, `WAREHOUSE_PORT` | `warehouse` and `5432` inside Compose. Host-side dbt uses `localhost` and `5433` (`WAREHOUSE_HOST_PORT`). |
| `SLACK_WEBHOOK_URL` | Optional. Blank means alerts are written to the task log only. |

`.env` is gitignored. Do not commit it.
