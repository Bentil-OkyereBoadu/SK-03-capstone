"""Daily fincore pipeline.

Starts at 00:30 UTC. ``ds`` is the trading day: the run that begins at
00:30 on the 7th processes the 6th, and the 6-hour SLA on the last task
means that run must finish by 06:30 UTC.

Arrival sensors wait on the raw MinIO objects. Extract only checks those
objects. Spark cleans and prices them (``--skip-load`` so it does not
generate a second copy). The load task group deletes that ``source_dt``
from the warehouse and COPYs the clean MinIO parquet in again, so a
re-run of the same day replaces rows instead of duplicating them.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import textwrap
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.task_group import TaskGroup

JOBS_DIR = Path(__file__).resolve().parents[1] / "jobs"
if str(JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(JOBS_DIR)) 

from quality_metrics import quality_passes, quality_summary
from warehouse_load import (
    copy_dataset,
    delete_today_partition,
    landed_objects,
    read_quality_metrics,
)

log = logging.getLogger(__name__)

RAW_BUCKET = "fincore-raw"
MINIO_CONN_ID = "minio_s3"
DBT_DIR = "/opt/airflow/dbt/fincore_analytics"
# stg_portfolio is not in the published model list, but agg_portfolio_pnl
# reads it, so the run selects it with the models that were requested.
DBT_MODELS = (
    "stg_trades stg_market_data stg_portfolio fct_daily_trades agg_portfolio_pnl"
)
DBT_TESTS = f"{DBT_MODELS} assert_agg_portfolio_pnl_matches_trades"
LOAD_ENTRY = "load.delete_today_partition"
QUALITY_FAIL = "abort_for_quality"
SENSOR_SOURCES = {
    "wait_for_trades": "trades",
    "wait_for_market_data": "market_data",
    "wait_for_portfolio": "portfolio",
}

SPARK_ETL_COMMAND = textwrap.dedent(
    """
    set -euo pipefail
    command -v spark-submit >/dev/null
    spark-submit \\
      --master 'local[*]' \\
      --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
      /opt/airflow/jobs/etl_job.py --date '{{ ds }}' --skip-load
    """
).strip()


def source_keys(day: str) -> dict[str, list[str]]:
    """Raw object keys for one trading day. ``day`` may be a Jinja expression."""
    return {
        "trades": [f"trades/dt={day}/{day}_fix_trades.txt"],
        "market_data": [
            f"market_data/dt={day}/{day}_{asset_class}.csv"
            for asset_class in ("equity", "fx", "fixed_income", "futures")
        ],
        "portfolio": [f"portfolio/dt={day}/{day}_portfolio.json"],
    }


def _trade_date(context) -> datetime.date:
    return datetime.strptime(context["ds"], "%Y-%m-%d").date()


def _log_url(task_instance) -> str:
    try:
        return task_instance.log_url
    except Exception:
        return ""


def _post_slack(text: str) -> None:
    log.info("slack alert: %s", text)
    url = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
    if not url:
        log.info("SLACK_WEBHOOK_URL is unset; alert was logged only")
        return
    request = urllib.request.Request(
        url,
        data=json.dumps({"text": text}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            response.read()
    except urllib.error.URLError:
        log.exception("slack webhook post failed")


def notify_task_failure(context) -> None:
    """Slack for every failed task: name, trading day, and log URL."""
    task_instance = context["task_instance"]
    task_name = task_instance.task_id
    when = context.get("ds") or ""
    detail = str(context.get("exception") or "").strip()
    log_url = _log_url(task_instance)
    source = SENSOR_SOURCES.get(task_name)
    if source:
        text = (
            f"Task {task_name} failed for {when}. "
            f"Source missing: {source}. "
            f"The arrival sensor did not succeed within 4 hours, so the run was aborted. "
            f"{detail} Log: {log_url}"
        )
    else:
        text = f"Task {task_name} failed for {when}. {detail} Log: {log_url}"
    try:
        _post_slack(" ".join(text.split()))
    except Exception:
        log.exception("failure callback could not send slack")


def notify_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    """Slack when the 00:30 run is still open at 06:30 UTC."""
    del blocking_task_list, slas, blocking_tis
    try:
        _post_slack(
            f"SLA miss on {dag.dag_id}. "
            f"The daily run started at 00:30 UTC and has not finished within 6 hours "
            f"(deadline 06:30 UTC). Still open: {task_list}."
        )
    except Exception:
        log.exception("sla callback could not send slack")


def extract_source(source: str, **context) -> list[dict]:
    """Confirm the landed raw objects for this source. Does not write a second copy."""
    found = landed_objects(source_keys(context["ds"])[source])
    log.info("extract %s ok: %s", source, found)
    return found


def choose_after_quality(**context) -> str:
    metrics = read_quality_metrics(_trade_date(context))
    summary = quality_summary(metrics)
    log.info(summary)
    context["ti"].xcom_push(key="quality_summary", value=summary)
    context["ti"].xcom_push(key="quality_metrics", value=metrics)
    if quality_passes(metrics):
        return LOAD_ENTRY
    return QUALITY_FAIL


def abort_for_quality(**context) -> None:
    summary = context["ti"].xcom_pull(task_ids="quality_gate", key="quality_summary")
    raise AirflowFailException(summary or "Quality gate failed. Run aborted.")


def delete_partition(**context) -> None:
    delete_today_partition(_trade_date(context))


def copy_one(dataset: str, **context) -> int:
    return copy_dataset(_trade_date(context), dataset)


def run_dbt_test(**context) -> int:
    """Run dbt tests. A failing test alerts and still lets the task succeed."""
    command = [
        "dbt",
        "test",
        "--project-dir",
        DBT_DIR,
        "--profiles-dir",
        DBT_DIR,
        "--select",
        *DBT_TESTS.split(),
        "--no-use-colors",
    ]
    env = os.environ.copy()
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    completed = subprocess.run(
        command,
        cwd=DBT_DIR,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    output = "\n".join(part for part in (completed.stdout, completed.stderr) if part)
    log.info(output)
    if completed.returncode == 0:
        return 0
    tail = output[-1500:]
    when = context.get("ds") or ""
    _post_slack(
        f"dbt test failed for {when} (advisory, run not aborted). "
        f"exit={completed.returncode}. Log: {_log_url(context['task_instance'])} "
        f"{tail}"
    )
    return completed.returncode


default_args = {
    "owner": "fincore",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="fincore_daily_pipeline",
    description="Wait for the trading-day files, clean them, gate on quality, load, and build marts.",
    doc_md=__doc__,
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=notify_sla_miss,
    default_args=default_args,
    tags=["fincore", "daily"],
) as dag:
    sensors = []
    templated_keys = source_keys("{{ ds }}")
    for source, keys in templated_keys.items():
        sensors.append(
            S3KeySensor(
                task_id=f"wait_for_{source}",
                bucket_name=RAW_BUCKET,
                bucket_key=keys,
                aws_conn_id=MINIO_CONN_ID,
                wildcard_match=False,
                poke_interval=10 * 60,
                timeout=4 * 60 * 60,
                mode="reschedule",
                deferrable=False,
                verify=False,
                retries=0,
            )
        )

    extract_tasks = [
        PythonOperator(
            task_id=f"extract_{source}",
            python_callable=extract_source,
            op_kwargs={"source": source},
        )
        for source in templated_keys
    ]
    extract_complete = EmptyOperator(task_id="extract_complete")

    spark_etl = BashOperator(
        task_id="spark_etl",
        bash_command=SPARK_ETL_COMMAND,
        retries=3,
        retry_delay=timedelta(minutes=15),
        retry_exponential_backoff=False,
        execution_timeout=timedelta(hours=2),
    )

    quality_gate = BranchPythonOperator(
        task_id="quality_gate",
        python_callable=choose_after_quality,
    )
    quality_abort = PythonOperator(
        task_id=QUALITY_FAIL,
        python_callable=abort_for_quality,
    )

    with TaskGroup(group_id="load") as load:
        delete_today = PythonOperator(
            task_id="delete_today_partition",
            python_callable=delete_partition,
        )
        copy_trades = PythonOperator(
            task_id="copy_clean_trades",
            python_callable=copy_one,
            op_kwargs={"dataset": "trades"},
        )
        # stg_market_data and stg_portfolio are in the dbt run, so their
        # clean parquet is loaded with the trades and the account P&L.
        copy_market = PythonOperator(
            task_id="copy_market_data",
            python_callable=copy_one,
            op_kwargs={"dataset": "market_data"},
        )
        copy_portfolio = PythonOperator(
            task_id="copy_portfolio",
            python_callable=copy_one,
            op_kwargs={"dataset": "portfolio"},
        )
        copy_pnl = PythonOperator(
            task_id="copy_portfolio_pnl",
            python_callable=copy_one,
            op_kwargs={"dataset": "portfolio_pnl"},
        )
        delete_today >> copy_trades >> copy_market >> copy_portfolio >> copy_pnl

    with TaskGroup(group_id="dbt") as dbt:
        dbt_run = BashOperator(
            task_id="dbt_run",
            bash_command=(
                "dbt run "
                f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
                f"--select {DBT_MODELS} --no-use-colors"
            ),
            append_env=True,
            env={"DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
        )
        dbt_test = PythonOperator(
            task_id="dbt_test",
            python_callable=run_dbt_test,
            sla=timedelta(hours=6),
        )
        dbt_run >> dbt_test

    for sensor in sensors:
        for extract in extract_tasks:
            sensor >> extract
    for extract in extract_tasks:
        extract >> extract_complete

    extract_complete >> spark_etl >> quality_gate
    quality_gate >> delete_today
    quality_gate >> quality_abort
    copy_pnl >> dbt_run
