"""Build dashboard runs from Airflow task logs and the metrics JSON.

Each directory under ``logs/dag_id=fincore_daily_pipeline`` is one DAG run.
Spark duration and the run's finish time come from the ``Marking task as``
lines. Trade counts come from the ``clean_trades`` / ``total_trades`` line
the Spark job logs when it writes the metrics file. If that line is missing,
counts are read from
``s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_metrics.json``.
dbt pass rate comes from the ``Done. PASS=`` summary in ``dbt.dbt_test``.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOG_ROOT = ROOT / "logs" / "dag_id=fincore_daily_pipeline"
PROCESSED_BUCKET = "fincore-processed"
WINDOW = 30

MARK = re.compile(
    r"Marking task as (?P<state>SUCCESS|FAILED)\. "
    r"dag_id=[^,]+, task_id=(?P<task>[^,]+), run_id=(?P<run_id>[^,]+), "
    r"execution_date=(?P<execution>\d{8}T\d{6}), "
    r"start_date=(?P<start>\d{8}T\d{6}), end_date=(?P<end>\d{8}T\d{6})"
)
ETL_DATE = re.compile(r"starting fincore ETL for (\d{4}-\d{2}-\d{2})")
DATE_FLAG = re.compile(r"--date '(\d{4}-\d{2}-\d{2})'")
ON_DATE = re.compile(r"Executing <Task\(.+?\)> on (\d{4}-\d{2}-\d{2})")
COUNTS = re.compile(r"clean_trades=(\d+) total_trades=(\d+)")
DBT_DONE = re.compile(
    r"Done\. PASS=(\d+) WARN=(\d+) ERROR=(\d+) SKIP=(\d+) TOTAL=(\d+)"
)


def collect() -> dict:
    runs, from_metrics = _runs_from_logs()
    metrics = _metrics_by_date()
    filled = _fill_counts_from_metrics(runs, metrics)
    from_metrics += filled
    runs.sort(key=lambda row: (row["finished_at"] or "", row["trade_date"], row["run_id"]))
    runs = runs[-WINDOW:]
    note = (
        f"{len(runs)} runs from Airflow logs. "
        "Spark duration is the spark_etl task. "
        "Trade counts are the clean_trades and total_trades line written with the metrics file. "
        "dbt pass rate is PASS+WARN over tests that ran in dbt.dbt_test. "
        "Finish time is the last task end in the run, compared with 06:30 UTC."
    )
    if from_metrics:
        note += f" {from_metrics} run counts were read from the MinIO metrics JSON."
    elif metrics:
        note += " MinIO metrics JSON was reachable."
    return {
        "collected_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "runs": runs,
        "note": note,
    }


def _runs_from_logs() -> tuple[list[dict], int]:
    if not LOG_ROOT.is_dir():
        return [], 0
    runs = []
    for run_dir in LOG_ROOT.iterdir():
        if not run_dir.is_dir() or not run_dir.name.startswith("run_id="):
            continue
        tasks = {}
        for task_dir in run_dir.iterdir():
            if not task_dir.is_dir() or not task_dir.name.startswith("task_id="):
                continue
            task_id = task_dir.name[len("task_id=") :]
            log_path = _latest_attempt(task_dir)
            if log_path is None:
                continue
            text = log_path.read_text(encoding="utf-8", errors="replace")
            parsed = _parse_task(task_id, text)
            if parsed:
                tasks[task_id] = parsed
        row = _build_run(tasks)
        if row:
            runs.append(row)
    return runs, 0


def _latest_attempt(task_dir: Path) -> Path | None:
    attempts = list(task_dir.glob("attempt=*.log"))
    if not attempts:
        return None

    def attempt_number(path: Path) -> int:
        match = re.search(r"attempt=(\d+)", path.name)
        return int(match.group(1)) if match else 0

    return max(attempts, key=attempt_number)


def _parse_task(task_id: str, text: str) -> dict | None:
    marks = list(MARK.finditer(text))
    if not marks:
        return None
    mark = marks[-1]
    record = {
        "task_id": task_id,
        "state": mark.group("state"),
        "run_id": mark.group("run_id"),
        "start": _stamp(mark.group("start")),
        "end": _stamp(mark.group("end")),
        "execution_date": _stamp(mark.group("execution")).strftime("%Y-%m-%d"),
        "trade_date": _trade_date(text),
        "clean": None,
        "total": None,
        "dbt_passed": None,
        "dbt_executed": None,
    }
    counts = list(COUNTS.finditer(text))
    if counts:
        clean, total = counts[-1].groups()
        record["clean"] = int(clean)
        record["total"] = int(total)
    done = list(DBT_DONE.finditer(text))
    if done:
        passed, warned, errors, skipped, total = (int(part) for part in done[-1].groups())
        executed = total - skipped
        record["dbt_passed"] = passed + warned
        record["dbt_executed"] = executed if executed > 0 else None
        del errors
    return record


def _trade_date(text: str) -> str | None:
    for pattern in (ETL_DATE, DATE_FLAG, ON_DATE):
        found = list(pattern.finditer(text))
        if found:
            return found[-1].group(1)
    return None


def _stamp(compact: str) -> datetime:
    return datetime.strptime(compact, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)


def _build_run(tasks: dict[str, dict]) -> dict | None:
    if not tasks:
        return None
    spark = tasks.get("spark_etl")
    dbt = tasks.get("dbt.dbt_test")
    trade_date = None
    if spark and spark["trade_date"]:
        trade_date = spark["trade_date"]
    if trade_date is None:
        for task in tasks.values():
            if task["trade_date"]:
                trade_date = task["trade_date"]
                break
    if trade_date is None:
        for task in tasks.values():
            if task["execution_date"]:
                trade_date = task["execution_date"]
                break
    if trade_date is None:
        return None
    finished = max(task["end"] for task in tasks.values())
    duration = None
    if spark and spark["start"] and spark["end"]:
        duration = max(int((spark["end"] - spark["start"]).total_seconds()), 0)
    total = spark["total"] if spark else None
    clean = spark["clean"] if spark else None
    run_id = next(iter(tasks.values()))["run_id"]
    return {
        "run_id": run_id,
        "trade_date": trade_date,
        "spark_duration_seconds": duration,
        "total_trade_count": total,
        "clean_trade_count": clean,
        "finished_at": finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dbt_tests_passed": None if dbt is None else dbt["dbt_passed"],
        "dbt_tests_total": None if dbt is None else dbt["dbt_executed"],
        "status": _status(tasks),
    }


def _status(tasks: dict[str, dict]) -> str:
    dbt = tasks.get("dbt.dbt_test")
    if dbt and dbt["state"] == "SUCCESS" and dbt["dbt_executed"]:
        return "success"
    if any(task["state"] == "FAILED" for task in tasks.values()):
        return "failed"
    return "incomplete"


def _fill_counts_from_metrics(runs: list[dict], metrics: dict[str, dict]) -> int:
    filled = 0
    dates = {}
    for run in runs:
        dates.setdefault(run["trade_date"], []).append(run)
    for day, rows in dates.items():
        payload = metrics.get(day)
        if not payload:
            continue
        needing = [row for row in rows if row["total_trade_count"] is None]
        if len(rows) != 1 or not needing:
            continue
        total = payload.get("total_trade_count")
        clean = payload.get("clean_trade_count")
        if total is None or clean is None:
            continue
        needing[0]["total_trade_count"] = int(total)
        needing[0]["clean_trade_count"] = int(clean)
        filled += 1
    return filled


def _metrics_by_date() -> dict[str, dict]:
    try:
        import boto3
        from botocore.client import Config
    except ImportError:
        return {}
    _load_env(ROOT / ".env")
    configured = os.environ.get("MINIO_ENDPOINT", "http://127.0.0.1:9000")
    endpoints = [configured]
    rewritten = configured.replace("://minio", "://127.0.0.1")
    if rewritten not in endpoints:
        endpoints.append(rewritten)
    for endpoint in endpoints:
        found = _read_metrics(boto3, Config, endpoint)
        if found is not None:
            return found
    return {}


def _read_metrics(boto3, config_cls, endpoint: str) -> dict[str, dict] | None:
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin123"),
        config=config_cls(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=2,
            read_timeout=5,
            retries={"max_attempts": 1},
        ),
    )
    found = {}
    try:
        paginator = client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=PROCESSED_BUCKET, Prefix="portfolio_pnl/")
        for page in pages:
            for item in page.get("Contents") or []:
                key = item["Key"]
                if not key.endswith("_metrics.json"):
                    continue
                body = client.get_object(Bucket=PROCESSED_BUCKET, Key=key)["Body"].read()
                payload = json.loads(body)
                day = str(payload.get("trade_date") or "")
                if not day and "/dt=" in key:
                    day = key.split("/dt=", 1)[1].split("/", 1)[0]
                if day:
                    found[day] = payload
    except Exception:
        return None
    return found


def _load_env(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


if __name__ == "__main__":
    print(json.dumps(collect(), indent=2))
