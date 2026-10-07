"""Clean FIX 4.4 pipe-delimited trade logs into Parquet.

Reads:
    s3://fincore-raw/trades/dt=YYYY-MM-DD/YYYY-MM-DD_fix_trades.txt

Each FIX tag is a column. Tag 54 (Side) is also mapped to BUY/SELL, and tag 60
(TransactTime) is parsed from YYYYMMDD-HH:MM:SS with optional milliseconds.
Malformed lines are parsed in PERMISSIVE mode. Those rows, plus rows whose
side or timestamp does not conform, are written to fincore-quarantine.
Clean rows are written to fincore-processed as one Parquet file.

Requires MINIO_ENDPOINT, MINIO_ACCESS_KEY, and MINIO_SECRET_KEY.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

JOBS_DIR = Path(__file__).resolve().parents[1]
if str(JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(JOBS_DIR))

RAW_BUCKET = "fincore-raw"
PROCESSED_BUCKET = "fincore-processed"
QUARANTINE_BUCKET = "fincore-quarantine"

# Tag order produced by jobs/generate_data/protocol_trade.py. The file ends
# each record with '|', which is stripped before the CSV parse.
TAGS = (
    "8", "9", "35", "49", "56", "34", "52", "1", "6", "11", "14", "15", "17",
    "30", "31", "32", "37", "38", "39", "40", "44", "54", "55", "59", "60",
    "75", "150", "151", "167", "207", "10",
)
CSV_OPTIONS = {
    "sep": "|",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
}
TRANSACT_TIME_FORMATS = ("yyyyMMdd-HH:mm:ss.SSS", "yyyyMMdd-HH:mm:ss")

log = logging.getLogger("clean_protocol_trade")


def _csv_ddl() -> str:
    columns = ",".join(f"`{tag}` STRING" for tag in TAGS)
    return f"{columns},`_corrupt_record` STRING"


def _tag_values():
    return [
        F.regexp_extract(F.col(f"`{tag}`"), rf"^{tag}=(.*)$", 1).alias(tag)
        for tag in TAGS
    ]


def transform(raw: DataFrame) -> DataFrame:
    """Parse FIX lines into tag columns, side, transact_time, and reject_reason.

    ``raw`` has ``raw_line`` and ``source_file``. A null ``reject_reason`` is a
    clean row. Anything else is a dead-letter reason.
    """
    spark = raw.sparkSession
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    line = F.regexp_replace(F.trim(F.col("raw_line")), r"\|+$", "")
    parsed = raw.withColumn("rec", F.from_csv(line, _csv_ddl(), CSV_OPTIONS))
    flat = parsed.select("raw_line", "source_file", "rec.*")
    extracted = flat.select("raw_line", "source_file", "_corrupt_record", *_tag_values())

    layout_ok = F.lit(True)
    for tag in TAGS:
        layout_ok = layout_ok & (F.length(F.col(f"`{tag}`")) > 0)

    side = (
        F.when(F.col("`54`") == "1", F.lit("BUY"))
        .when(F.col("`54`") == "2", F.lit("SELL"))
    )
    transact_time = F.coalesce(
        *[F.to_timestamp(F.col("`60`"), pattern) for pattern in TRANSACT_TIME_FORMATS]
    )
    detail = F.concat_ws(
        ";",
        F.when(~layout_ok, F.lit("unexpected_tag_layout")),
        F.when(side.isNull(), F.lit("invalid_side")),
        F.when(transact_time.isNull(), F.lit("invalid_transact_time")),
    )
    is_malformed = (
        (F.length(F.trim(F.col("raw_line"))) == 0)
        | F.col("_corrupt_record").isNotNull()
    )
    reject_reason = F.when(is_malformed, F.lit("malformed_line")).otherwise(
        F.when(F.length(detail) > 0, detail)
    )
    return extracted.select(
        "raw_line",
        "source_file",
        *TAGS,
        side.alias("side"),
        transact_time.alias("transact_time"),
        reject_reason.alias("reject_reason"),
    )


def _partition_uri(bucket: str, trade_date: date) -> str:
    return f"s3a://{bucket}/trades/dt={trade_date.isoformat()}"


def _write_parquet(frame: DataFrame, uri: str) -> None:
    frame.coalesce(1).write.mode("overwrite").parquet(uri)


def clean(spark: SparkSession, trade_date: date) -> None:
    source = f"{_partition_uri(RAW_BUCKET, trade_date)}/{trade_date.isoformat()}_fix_trades.txt"
    processed = _partition_uri(PROCESSED_BUCKET, trade_date)
    quarantine = _partition_uri(QUARANTINE_BUCKET, trade_date)
    log.info("reading raw FIX trades from %s", source)
    log.info(
        "parsing pipe-delimited FIX with mode=%s and dead-letter column %s",
        CSV_OPTIONS["mode"],
        CSV_OPTIONS["columnNameOfCorruptRecord"],
    )

    raw = (
        spark.read.text(source)
        .select(
            F.col("value").alias("raw_line"),
            F.input_file_name().alias("source_file"),
        )
    )
    classified = transform(raw).cache()
    raw_count = classified.count()
    good = classified.filter(F.col("reject_reason").isNull()).select(*TAGS, "side", "transact_time")
    bad = classified.filter(F.col("reject_reason").isNotNull()).select(
        "raw_line", "reject_reason", "source_file"
    )
    good_count = good.count()
    bad_count = bad.count()
    if raw_count != good_count + bad_count:
        raise RuntimeError(
            f"row split failed: raw={raw_count} processed={good_count} quarantined={bad_count}"
        )

    log.info("raw rows=%s", raw_count)
    _write_parquet(good, processed)
    log.info("wrote %s clean rows to %s", good_count, processed)
    _write_parquet(bad, quarantine)
    log.info("wrote %s non-conforming rows to %s", bad_count, quarantine)
    if bad_count:
        breakdown = bad.groupBy("reject_reason").count().orderBy(F.desc("count")).collect()
        for row in breakdown:
            log.warning("quarantine rows=%s reason=%s", row["count"], row["reject_reason"])
    else:
        log.info("no rows quarantined")
    classified.unpersist()


def _parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must be YYYY-MM-DD") from exc


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        type=_parse_date,
        default=datetime.now(timezone.utc).date(),
        help="Partition date to clean (default: today, UTC)",
    )
    args = parser.parse_args(argv)

    from spark_common import get_spark

    spark = get_spark("clean_protocol_trade")
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    log.info("cleaning FIX trades for %s", args.date.isoformat())
    try:
        clean(spark, args.date)
    except Exception:
        log.exception("FIX trade clean failed for %s", args.date.isoformat())
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
