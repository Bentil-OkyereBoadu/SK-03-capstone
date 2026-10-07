"""Clean raw market-data CSVs into one Parquet dataset.

Reads every asset-class file for the date and unions them:

    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_equity.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_fx.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_fixed_income.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_futures.csv

close_price comes from the current print on that row only: equity and futures
use last, FX uses mid, and bonds use the mid of bid_price and ask_price when
both are present. A null close is dead-lettered. A previous close is never
carried forward. A non-null close must be greater than zero.

Clean rows land in fincore-processed. Rejected rows land in fincore-quarantine.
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
from pyspark.sql.types import DecimalType

JOBS_DIR = Path(__file__).resolve().parents[1]
if str(JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(JOBS_DIR))

RAW_BUCKET = "fincore-raw"
PROCESSED_BUCKET = "fincore-processed"
QUARANTINE_BUCKET = "fincore-quarantine"
ASSET_CLASSES = ("equity", "fx", "fixed_income", "futures")
PRICE_TYPE = DecimalType(18, 8)
OUTPUT_COLUMNS = (
    "asset_class", "quote_id", "quote_ts", "close_price", "source_file",
    "symbol", "exchange", "currency", "bid", "ask", "last", "bid_size", "ask_size", "volume",
    "pair", "base_ccy", "quote_ccy", "mid",
    "isin", "ticker", "issuer", "coupon_pct", "maturity", "bid_yield", "ask_yield", "bid_price", "ask_price",
    "underlying", "expiry", "open_interest",
)

log = logging.getLogger("clean_market_data")


def _blank_number(column: str):
    """Return (is_blank, number) for a string price column. Invalid text stays null."""
    text = F.trim(F.col(column).cast("string"))
    blank = text.isNull() | (text == "")
    number = F.when(~blank, text.cast(PRICE_TYPE))
    return blank, number


def transform(quotes: DataFrame) -> DataFrame:
    """Union-ready quotes in, close_price and reject_reason out.

    A null reject_reason is a keeper. Null closes are not replaced with another
    column or with an earlier row.
    """
    spark = quotes.sparkSession
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    frame = quotes
    for name in ("last", "mid", "bid_price", "ask_price", "_corrupt_record"):
        if name not in frame.columns:
            frame = frame.withColumn(name, F.lit(None).cast("string"))

    last_blank, last_px = _blank_number("last")
    mid_blank, mid_px = _blank_number("mid")
    bid_blank, bid_px = _blank_number("bid_price")
    ask_blank, ask_px = _blank_number("ask_price")

    uses_last = F.col("asset_class").isin("equity", "futures")
    uses_mid = F.col("asset_class") == "fx"
    uses_bond = F.col("asset_class") == "fixed_income"
    bond_close = F.when(bid_px.isNotNull() & ask_px.isNotNull(), (bid_px + ask_px) / 2)
    close_price = (
        F.when(uses_last, last_px)
        .when(uses_mid, mid_px)
        .when(uses_bond, bond_close)
    )
    null_close = (uses_last & last_blank) | (uses_mid & mid_blank) | (uses_bond & (bid_blank | ask_blank))
    invalid_close = (
        (uses_last & ~last_blank & last_px.isNull())
        | (uses_mid & ~mid_blank & mid_px.isNull())
        | (uses_bond & ((~bid_blank & bid_px.isNull()) | (~ask_blank & ask_px.isNull())))
    )
    reject_reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_line"))
        .when(invalid_close, F.lit("invalid_close_price"))
        .when(null_close | close_price.isNull(), F.lit("null_close_price"))
        .when(close_price <= 0, F.lit("non_positive_close_price"))
    )
    return frame.withColumn("close_price", close_price).withColumn("reject_reason", reject_reason)


def _select_known(frame: DataFrame, extra: tuple[str, ...] = ()) -> DataFrame:
    names = [name for name in (*OUTPUT_COLUMNS, *extra) if name in frame.columns]
    return frame.select(*names)


def _read_class(spark: SparkSession, trade_date: date, asset_class: str) -> DataFrame:
    day = trade_date.isoformat()
    uri = f"s3a://{RAW_BUCKET}/market_data/dt={day}/{day}_{asset_class}.csv"
    log.info("reading %s", uri)
    try:
        frame = (
            spark.read
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .csv(uri)
            .withColumn("asset_class", F.lit(asset_class))
            .withColumn("source_file", F.input_file_name())
        )
        count = frame.count()
    except Exception:
        log.exception("failed to read %s", uri)
        raise
    log.info("read %s rows from %s", count, uri)
    return frame


def _write_parquet(frame: DataFrame, uri: str) -> None:
    frame.coalesce(1).write.mode("overwrite").parquet(uri)


def clean(spark: SparkSession, trade_date: date) -> None:
    day = trade_date.isoformat()
    processed = f"s3a://{PROCESSED_BUCKET}/market_data/dt={day}"
    quarantine = f"s3a://{QUARANTINE_BUCKET}/market_data/dt={day}"
    log.info(
        "null close_price is dead-lettered for %s; previous closes are not carried forward",
        day,
    )
    frames = [_read_class(spark, trade_date, asset_class) for asset_class in ASSET_CLASSES]
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    log.info("unioned %s asset-class files", len(frames))

    classified = transform(combined).cache()
    raw_count = classified.count()
    good = _select_known(classified.filter(F.col("reject_reason").isNull()))
    bad = _select_known(
        classified.filter(F.col("reject_reason").isNotNull()),
        extra=("reject_reason",),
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

    spark = get_spark("clean_market_data")
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    log.info("cleaning market data for %s", args.date.isoformat())
    try:
        clean(spark, args.date)
    except Exception:
        log.exception("market-data clean failed for %s", args.date.isoformat())
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
