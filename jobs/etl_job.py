"""Load, clean, and mark the fincore day to market.

Order for one partition date:
1. Load raw portfolio, FIX trades, and market data into fincore-raw.
2. Clean each source into fincore-processed, with rejects in fincore-quarantine.
3. Price each clean trade with that date's market close and aggregate realized
   P&L by portfolio account.

Realized P&L for a trade is

    (close_price - average_cost) × quantity × side_multiplier × fx_rate_to_usd

BUY uses side_multiplier +1 and SELL uses -1. average_cost is FIX tag 6 and
quantity is tag 32. A trade with no close for its symbol is flagged
pnl_unresolvable and written apart from the portfolio total.

Outputs:
    s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_pnl.parquet
    s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_pnl_unresolvable.parquet
    s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_metrics.json
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import boto3
from botocore.client import Config
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

JOBS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(JOBS_DIR / "clean_data"))
sys.path.insert(0, str(JOBS_DIR / "generate_data"))
sys.path.insert(0, str(JOBS_DIR))

from clean_market_data import clean as clean_market_data
from clean_portfolio import _fx_legs
from clean_portfolio import clean as clean_portfolio
from clean_portfolio import latest_closes
from clean_protocol_trade import clean as clean_trades
from internal_portfolio import generate_and_upload as load_portfolio
from market_data import generate_and_upload as load_market_data
from protocol_trade import generate_and_upload as load_trades

PROCESSED_BUCKET = "fincore-processed"
QUARANTINE_BUCKET = "fincore-quarantine"
PRICE = DecimalType(28, 8)
TRADE_RULES = (
    "malformed_line",
    "unexpected_tag_layout",
    "invalid_side",
    "invalid_transact_time",
)

log = logging.getLogger("fincore_etl")


def _configure_s3a(spark: SparkSession) -> None:
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    conf.set("fs.s3a.connection.ssl.enabled", "false")
    conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    conf.set("fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    conf.set("fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
    conf.set("fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
    conf.set("fs.s3a.path.style.access", "true")


def load_sources(trade_date: date) -> None:
    log.info("loading raw portfolio for %s", trade_date.isoformat())
    log.info("loaded %s", load_portfolio(trade_date))
    log.info("loading raw FIX trades for %s", trade_date.isoformat())
    log.info("loaded %s", load_trades(trade_date))
    log.info("loading raw market data for %s", trade_date.isoformat())
    for uri in load_market_data(trade_date):
        log.info("loaded %s", uri)


def clean_sources(spark: SparkSession, trade_date: date) -> None:
    log.info("cleaning FIX trades")
    clean_trades(spark, trade_date)
    log.info("cleaning market data")
    clean_market_data(spark, trade_date)
    log.info("cleaning portfolio")
    clean_portfolio(spark, trade_date)


def _normalize(column: str):
    return F.regexp_replace(F.upper(F.trim(F.col(column).cast("string"))), r"[^A-Z0-9]", "")


def attribute_trades(trades: DataFrame, closes: DataFrame) -> DataFrame:
    """Join each trade to the same-day close and price realized P&L in USD.

    ``trades`` uses the cleaned FIX columns. ``closes`` is one row per asset
    class and normalized symbol. Missing closes are flagged, not dropped.
    """
    one = F.lit(1).cast(DecimalType(38, 18))
    equity = closes.filter(F.col("asset_class") == "equity").select(
        "symbol_norm",
        F.col("close_price"),
    )
    ccy_usd, usd_ccy = _fx_legs(closes)

    prepared = trades.select(
        F.col("`1`").alias("account_id"),
        F.col("`55`").alias("symbol"),
        _normalize("`55`").alias("symbol_norm"),
        F.col("side"),
        F.col("`32`").cast(PRICE).alias("quantity"),
        F.col("`6`").cast(PRICE).alias("average_cost"),
        F.upper(F.trim(F.col("`15`"))).alias("currency"),
    )
    joined = (
        prepared
        .join(F.broadcast(equity), on="symbol_norm", how="left")
        .join(F.broadcast(ccy_usd), on="currency", how="left")
        .join(F.broadcast(usd_ccy), on="currency", how="left")
    )
    side_multiplier = (
        F.when(F.col("side") == "BUY", one)
        .when(F.col("side") == "SELL", -one)
    )
    local_pnl = (F.col("close_price") - F.col("average_cost")) * F.col("quantity") * side_multiplier
    has_fx = (
        (F.col("currency") == "USD")
        | F.col("ccy_usd_rate").isNotNull()
        | (F.col("usd_ccy_rate").isNotNull() & (F.col("usd_ccy_rate") != 0))
    )
    # Divide the local amount by a USDCCY quote. Rounding 1/rate first
    # (Spark keeps six decimal places) turns an exact 7,500 JPY into 50.0025 USD.
    realized = (
        F.when(F.col("currency") == "USD", local_pnl)
        .when(F.col("ccy_usd_rate").isNotNull(), local_pnl * F.col("ccy_usd_rate"))
        .when(
            F.col("usd_ccy_rate").isNotNull() & (F.col("usd_ccy_rate") != 0),
            local_pnl / F.col("usd_ccy_rate"),
        )
    ).cast(PRICE)
    priced = (
        F.col("close_price").isNotNull()
        & F.col("quantity").isNotNull()
        & F.col("average_cost").isNotNull()
        & side_multiplier.isNotNull()
        & has_fx
    )
    fx_rate = F.when(local_pnl == 0, one).otherwise((realized / local_pnl).cast(DecimalType(38, 18)))
    return (
        joined
        .withColumn("side_multiplier", side_multiplier)
        .withColumn("fx_rate_to_usd", fx_rate)
        .withColumn("pnl_unresolvable", ~priced)
        .withColumn("realized_pnl_usd", F.when(priced, realized))
        .drop("ccy_usd_rate", "usd_ccy_rate")
    )


def portfolio_pnl(attributed: DataFrame, trade_date: date) -> DataFrame:
    """Sum resolvable trade P&L to one row per portfolio account."""
    return (
        attributed.filter(~F.col("pnl_unresolvable"))
        .groupBy("account_id")
        .agg(
            F.sum("realized_pnl_usd").cast(PRICE).alias("realized_pnl_usd"),
            F.count("*").alias("trade_count"),
        )
        .withColumn("trade_date", F.lit(trade_date.isoformat()))
        .withColumn("pnl_unresolvable", F.lit(False))
        .select("trade_date", "account_id", "trade_count", "realized_pnl_usd", "pnl_unresolvable")
    )


def _write_named_parquet(spark: SparkSession, frame: DataFrame, folder: str, filename: str) -> str:
    staging = f"{folder}/.staging_{filename.replace('.', '_')}"
    frame.coalesce(1).write.mode("overwrite").parquet(staging)
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    staging_path = spark._jvm.org.apache.hadoop.fs.Path(staging)
    filesystem = staging_path.getFileSystem(conf)
    part = None
    for status in filesystem.listStatus(staging_path):
        name = status.getPath().getName()
        if name.startswith("part-") and name.endswith(".parquet"):
            part = status.getPath()
            break
    if part is None:
        raise RuntimeError(f"no parquet part file written under {staging}")
    destination = spark._jvm.org.apache.hadoop.fs.Path(f"{folder}/{filename}")
    if filesystem.exists(destination):
        filesystem.delete(destination, False)
    if not filesystem.rename(part, destination):
        raise RuntimeError(f"could not publish {destination}")
    filesystem.delete(staging_path, True)
    log.info("wrote %s", f"{folder}/{filename}")
    return f"{folder}/{filename}"


def _rejection_counts(spark: SparkSession, trade_date: date) -> tuple[int, int, dict[str, int]]:
    day = trade_date.isoformat()
    clean_path = f"s3a://{PROCESSED_BUCKET}/trades/dt={day}"
    quarantine_path = f"s3a://{QUARANTINE_BUCKET}/trades/dt={day}"
    clean_count = spark.read.parquet(clean_path).count()
    rejected = spark.read.parquet(quarantine_path)
    rejected_count = rejected.count()
    counts = {rule: 0 for rule in TRADE_RULES}
    if rejected_count:
        breakdown = rejected.groupBy("reject_reason").count().collect()
        for row in breakdown:
            reason = row["reject_reason"] or ""
            for rule in reason.split(";"):
                if rule:
                    counts[rule] = counts.get(rule, 0) + int(row["count"])
    return clean_count + rejected_count, clean_count, counts


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _write_metrics(trade_date: date, metrics: dict) -> str:
    day = trade_date.isoformat()
    key = f"portfolio_pnl/dt={day}/{day}_metrics.json"
    body = json.dumps(metrics, indent=2).encode("utf-8")
    _s3_client().put_object(
        Bucket=PROCESSED_BUCKET,
        Key=key,
        Body=body,
        ContentType="application/json",
    )
    uri = f"s3://{PROCESSED_BUCKET}/{key}"
    log.info("wrote %s", uri)
    return uri


def _money(value) -> float:
    if value is None:
        return 0.0
    quantized = Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return float(quantized)


def publish_pnl(spark: SparkSession, trade_date: date) -> dict:
    day = trade_date.isoformat()
    trades = spark.read.parquet(f"s3a://{PROCESSED_BUCKET}/trades/dt={day}")
    market = spark.read.parquet(f"s3a://{PROCESSED_BUCKET}/market_data/dt={day}")
    closes = latest_closes(market)
    log.info("pricing trades for %s against %s market symbols", day, closes.count())

    attributed = attribute_trades(trades, closes).cache()
    resolved = portfolio_pnl(attributed, trade_date)
    unresolved = (
        attributed.filter(F.col("pnl_unresolvable"))
        .withColumn("trade_date", F.lit(day))
        .select(
            "trade_date", "account_id", "symbol", "side", "quantity", "average_cost",
            "close_price", "realized_pnl_usd", "pnl_unresolvable",
        )
    )
    folder = f"s3a://{PROCESSED_BUCKET}/portfolio_pnl/dt={day}"
    _write_named_parquet(spark, resolved, folder, f"{day}_pnl.parquet")
    _write_named_parquet(spark, unresolved, folder, f"{day}_pnl_unresolvable.parquet")

    unresolvable_count = unresolved.count()
    total_pnl = resolved.agg(F.sum("realized_pnl_usd").alias("total")).collect()[0]["total"]
    total_trades, clean_trades, rejections = _rejection_counts(spark, trade_date)
    metrics = {
        "trade_date": day,
        "total_trade_count": total_trades,
        "clean_trade_count": clean_trades,
        "rejection_count_per_rule": rejections,
        "unresolvable_pnl_count": unresolvable_count,
        "total_realized_pnl_usd": _money(total_pnl),
    }
    attributed.unpersist()
    log.info(
        "realized pnl usd=%s unresolvable=%s clean_trades=%s total_trades=%s",
        metrics["total_realized_pnl_usd"],
        unresolvable_count,
        clean_trades,
        total_trades,
    )
    _write_metrics(trade_date, metrics)
    return metrics


def run(trade_date: date, *, skip_load: bool = False) -> dict:
    log.info("starting fincore ETL for %s", trade_date.isoformat())
    if skip_load:
        log.info("skipping raw generation; cleaning files that have already landed")
    else:
        load_sources(trade_date)
    from spark_common import get_spark

    spark = get_spark("fincore_etl")
    _configure_s3a(spark)
    try:
        clean_sources(spark, trade_date)
        return publish_pnl(spark, trade_date)
    except Exception:
        log.exception("fincore ETL failed for %s", trade_date.isoformat())
        raise
    finally:
        spark.stop()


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
        help="Partition date to load, clean, and price (default: today, UTC)",
    )
    parser.add_argument(
        "--skip-load",
        action="store_true",
        help="Do not generate raw files. Clean and price the partition that has already landed.",
    )
    args = parser.parse_args(argv)
    run(args.date, skip_load=args.skip_load)


if __name__ == "__main__":
    main()
