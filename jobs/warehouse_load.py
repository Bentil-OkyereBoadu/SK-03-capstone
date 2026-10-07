"""Replace one trading day's warehouse partition with the MinIO clean outputs.

dbt reads ``raw.trades``, ``raw.market_data``, and ``raw.portfolio``.
``raw.portfolio_pnl`` is the account-level P&L parquet. Each copy deletes
that date's ``source_dt`` rows and loads them again in the same transaction,
so a retry replaces the day instead of appending it.

MinIO paths (written by the Spark ETL):

    s3://fincore-processed/trades/dt=YYYY-MM-DD/
    s3://fincore-processed/market_data/dt=YYYY-MM-DD/
    s3://fincore-processed/portfolio/dt=YYYY-MM-DD/
    s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_pnl.parquet
"""

from __future__ import annotations

import logging
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

from botocore.client import Config
from botocore.exceptions import ClientError

log = logging.getLogger("fincore_warehouse_load")

RAW_BUCKET = "fincore-raw"
PROCESSED_BUCKET = "fincore-processed"
# Order is the load order. portfolio positions feed agg_portfolio_pnl;
# portfolio_pnl is the account aggregate published by the Spark job.
DATASETS = (
    "trades",
    "market_data",
    "portfolio",
    "portfolio_pnl",
)
TYPED_COLUMNS = {
    "source_dt": "date",
    "loaded_at": "timestamptz",
}


def _s3_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _connect():
    import psycopg2

    return psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.environ["WAREHOUSE_PORT"],
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        options="-c timezone=UTC",
    )


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _processed_uri(dataset: str, trade_date: date) -> str:
    day = trade_date.isoformat()
    if dataset == "portfolio_pnl":
        return f"s3a://{PROCESSED_BUCKET}/portfolio_pnl/dt={day}/{day}_pnl.parquet"
    if dataset not in DATASETS:
        raise ValueError(f"unknown dataset {dataset}")
    return f"s3a://{PROCESSED_BUCKET}/{dataset}/dt={day}"


def landed_objects(keys: list[str]) -> list[dict]:
    """Confirm each raw object exists and is non-empty. Read-only, so a re-run changes nothing."""
    client = _s3_client()
    found = []
    for key in keys:
        try:
            response = client.head_object(Bucket=RAW_BUCKET, Key=key)
        except ClientError as exc:
            raise RuntimeError(f"s3://{RAW_BUCKET}/{key} is not readable") from exc
        size = int(response.get("ContentLength") or 0)
        if size <= 0:
            raise RuntimeError(f"s3://{RAW_BUCKET}/{key} is empty")
        found.append({"key": key, "bytes": size})
        log.info("landed s3://%s/%s bytes=%s", RAW_BUCKET, key, size)
    return found


def read_quality_metrics(trade_date: date) -> dict:
    import json

    day = trade_date.isoformat()
    key = f"portfolio_pnl/dt={day}/{day}_metrics.json"
    try:
        body = _s3_client().get_object(Bucket=PROCESSED_BUCKET, Key=key)["Body"].read()
    except ClientError as exc:
        raise RuntimeError(f"s3://{PROCESSED_BUCKET}/{key} is not readable") from exc
    return json.loads(body)


def delete_today_partition(trade_date: date) -> None:
    """Drop this date's warehouse rows for every dataset the load will replace."""
    connection = _connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
                for dataset in DATASETS:
                    _ensure_table(cursor, dataset, [])
                    cursor.execute(
                        f"DELETE FROM raw.{_quote(dataset)} WHERE source_dt = %s",
                        (trade_date,),
                    )
                    log.info(
                        "deleted raw.%s rows for source_dt=%s (%s)",
                        dataset,
                        trade_date.isoformat(),
                        cursor.rowcount,
                    )
    finally:
        connection.close()


def copy_dataset(trade_date: date, dataset: str) -> int:
    """Delete this date from one raw table and COPY the MinIO parquet back in."""
    if dataset not in DATASETS:
        raise ValueError(f"unknown dataset {dataset}")
    frame_columns, csv_path, scratch = _parquet_to_csv(trade_date, dataset)
    try:
        connection = _connect()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
                    _ensure_table(cursor, dataset, frame_columns)
                    cursor.execute(
                        f"DELETE FROM raw.{_quote(dataset)} WHERE source_dt = %s",
                        (trade_date,),
                    )
                    if csv_path is None:
                        log.info("raw.%s has no rows for %s", dataset, trade_date.isoformat())
                        return 0
                    column_list = ", ".join(_quote(column) for column in frame_columns)
                    copy_sql = (
                        f"COPY raw.{_quote(dataset)} ({column_list}) "
                        "FROM STDIN WITH (FORMAT csv, HEADER true)"
                    )
                    with csv_path.open("r", encoding="utf-8", newline="") as handle:
                        cursor.copy_expert(copy_sql, handle)
                    log.info(
                        "copied %s rows into raw.%s for %s",
                        cursor.rowcount,
                        dataset,
                        trade_date.isoformat(),
                    )
                    return int(cursor.rowcount)
        finally:
            connection.close()
    finally:
        _remove_tree(scratch)


def _ensure_table(cursor, dataset: str, columns: list[str]) -> None:
    """Create the raw table, and add source_dt when an older table lacks it.

    CREATE TABLE IF NOT EXISTS does nothing once the table exists. A table
    built before the partition column was added still has to grow source_dt,
    or the date delete fails. Rows already in that table have no date, so
    they are removed once; the following COPY loads the day being replaced.
    """
    table = f"raw.{_quote(dataset)}"
    cursor.execute(
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "source_dt date, loaded_at timestamptz)"
    )
    cursor.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'raw' AND table_name = %s
        """,
        (dataset,),
    )
    existing = {row[0] for row in cursor.fetchall()}
    added_source_dt = "source_dt" not in existing
    for column in ("source_dt", "loaded_at", *columns):
        if column in existing:
            continue
        sql_type = TYPED_COLUMNS.get(column, "text")
        cursor.execute(f"ALTER TABLE {table} ADD COLUMN {_quote(column)} {sql_type}")
        existing.add(column)
    if added_source_dt:
        cursor.execute(f"DELETE FROM {table} WHERE source_dt IS NULL")
        log.warning(
            "raw.%s had no source_dt; removed %s undated rows before the partitioned load",
            dataset,
            cursor.rowcount,
        )


def _parquet_to_csv(trade_date: date, dataset: str) -> tuple[list[str], Path | None, Path]:
    """Write one CSV part and leave it on disk until the caller finishes COPY."""
    from pyspark.sql import functions as F

    from spark_common import get_spark

    scratch = Path(tempfile.mkdtemp(prefix=f"fincore_{dataset}_"))
    spark = None
    try:
        try:
            spark = get_spark(f"load_{dataset}")
            _configure_s3a(spark)
            uri = _processed_uri(dataset, trade_date)
            log.info("reading %s", uri)
            frame = spark.read.parquet(uri)
            loaded_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00:00")
            for reserved in ("source_dt", "loaded_at"):
                if reserved in frame.columns:
                    frame = frame.drop(reserved)
            frame = (
                frame
                .withColumn("source_dt", F.lit(trade_date.isoformat()))
                .withColumn("loaded_at", F.lit(loaded_at))
            )
            columns = list(frame.columns)
            for column in columns:
                frame = frame.withColumn(column, F.col(column).cast("string"))
            if frame.limit(1).count() == 0:
                return columns, None, scratch
            frame.coalesce(1).write.mode("overwrite").option("header", True).csv(str(scratch))
            parts = sorted(scratch.glob("part-*.csv"))
            if not parts:
                raise RuntimeError(f"no csv part written for {dataset} under {scratch}")
            return columns, parts[0], scratch
        finally:
            if spark is not None:
                try:
                    spark.stop()
                except Exception:
                    log.exception("spark stop failed after %s", dataset)
    except Exception:
        _remove_tree(scratch)
        raise


def _configure_s3a(spark) -> None:
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    conf.set("fs.s3a.connection.ssl.enabled", "false")
    conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    conf.set("fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    conf.set("fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
    conf.set("fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
    conf.set("fs.s3a.path.style.access", "true")


def _remove_tree(path: Path) -> None:
    if not path.exists():
        return
    for child in path.iterdir():
        if child.is_dir():
            _remove_tree(child)
        else:
            child.unlink(missing_ok=True)
    path.rmdir()
