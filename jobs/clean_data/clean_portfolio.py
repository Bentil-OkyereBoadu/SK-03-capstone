"""Mark portfolio positions to market and write Parquet.

Reads the raw snapshot with an explicit schema:
    s3://fincore-raw/portfolio/dt=YYYY-MM-DD/YYYY-MM-DD_portfolio.json

Flattens metadata.risk_limits, normalizes symbols, and joins the day's market
close on symbol plus asset class. Mark-to-market in USD is

    position_quantity × close_price × price_scale × fx_rate_to_usd

price_scale is the contract multiplier, or 0.01 when the price is percent of
par. Non-USD amounts are converted with the day's FX close (CCYUSD multiplies,
USDCCY divides). Rows with no close or no FX rate go to fincore-quarantine.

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
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

JOBS_DIR = Path(__file__).resolve().parents[1]
if str(JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(JOBS_DIR))

from clean_market_data import ASSET_CLASSES, transform as clean_quotes

RAW_BUCKET = "fincore-raw"
PROCESSED_BUCKET = "fincore-processed"
QUARANTINE_BUCKET = "fincore-quarantine"
PRICE = DecimalType(28, 8)

log = logging.getLogger("clean_portfolio")


def portfolio_schema() -> StructType:
    risk_limits = StructType([
        StructField("max_position_qty", LongType(), True),
        StructField("max_notional_usd", LongType(), True),
        StructField("var_limit_usd", LongType(), True),
    ])
    return StructType([
        StructField("position_id", StringType(), True),
        StructField("as_of_date", StringType(), True),
        StructField("snapshot_ts", StringType(), True),
        StructField("account_id", StringType(), True),
        StructField("book", StringType(), True),
        StructField("asset_class", StringType(), True),
        StructField("instrument_id", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("exchange", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("quantity", LongType(), True),
        StructField("cost_price", PRICE, True),
        StructField("market_price", PRICE, True),
        StructField("cost_value", PRICE, True),
        StructField("market_value", PRICE, True),
        StructField("unrealized_pnl", PRICE, True),
        StructField("contract_multiplier", LongType(), True),
        StructField("price_convention", StringType(), True),
        StructField("custodian", StringType(), True),
        StructField("metadata", StructType([
            StructField("risk_limits", risk_limits, True),
        ]), True),
        StructField("_corrupt_record", StringType(), True),
    ])


def normalize_symbol(column: str):
    """Uppercase and drop separators so EUR/USD and eur usd match EURUSD."""
    return F.regexp_replace(F.upper(F.trim(F.col(column).cast("string"))), r"[^A-Z0-9]", "")


def read_positions(spark: SparkSession, path: str) -> DataFrame:
    log.info("reading portfolio JSON with explicit schema from %s", path)
    return (
        spark.read
        .schema(portfolio_schema())
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )


def flatten_positions(positions: DataFrame) -> DataFrame:
    """Lift metadata.risk_limits onto the position and normalize the symbol."""
    return positions.select(
        "position_id",
        "as_of_date",
        "snapshot_ts",
        "account_id",
        "book",
        "asset_class",
        "instrument_id",
        "symbol",
        normalize_symbol("symbol").alias("symbol_norm"),
        "exchange",
        F.upper(F.trim(F.col("currency"))).alias("currency"),
        F.col("quantity").alias("position_quantity"),
        "cost_price",
        "market_price",
        "cost_value",
        "market_value",
        "unrealized_pnl",
        "contract_multiplier",
        "price_convention",
        "custodian",
        F.col("metadata.risk_limits.max_position_qty").alias("max_position_qty"),
        F.col("metadata.risk_limits.max_notional_usd").alias("max_notional_usd"),
        F.col("metadata.risk_limits.var_limit_usd").alias("var_limit_usd"),
        "_corrupt_record",
    )


def _market_symbol(quotes: DataFrame):
    symbol = F.col("symbol") if "symbol" in quotes.columns else F.lit(None).cast("string")
    pair = F.col("pair") if "pair" in quotes.columns else F.lit(None).cast("string")
    ticker = F.col("ticker") if "ticker" in quotes.columns else F.lit(None).cast("string")
    return (
        F.when(F.col("asset_class") == "fx", pair)
        .when(F.col("asset_class") == "fixed_income", ticker)
        .otherwise(symbol)
    )


def latest_closes(quotes: DataFrame) -> DataFrame:
    """One positive close per asset class and normalized symbol, latest quote first."""
    frame = quotes
    if "quote_ts" not in frame.columns:
        frame = frame.withColumn("quote_ts", F.lit(None).cast("string"))
    keyed = frame.withColumn("_market_symbol", _market_symbol(frame)).withColumn(
        "symbol_norm",
        F.regexp_replace(F.upper(F.trim(F.col("_market_symbol"))), r"[^A-Z0-9]", ""),
    )
    price = F.col("close_price").cast(PRICE)
    ranked = keyed.withColumn("_close_price", price).withColumn(
        "_rank",
        F.row_number().over(
            Window.partitionBy("asset_class", "symbol_norm").orderBy(F.desc_nulls_last("quote_ts"))
        ),
    )
    return (
        ranked.filter((F.col("_rank") == 1) & F.col("_close_price").isNotNull() & (F.col("_close_price") > 0))
        .select(
            "asset_class",
            "symbol_norm",
            F.col("_close_price").alias("close_price"),
        )
    )


def _fx_legs(closes: DataFrame) -> tuple[DataFrame, DataFrame]:
    fx = closes.filter(F.col("asset_class") == "fx")
    ccy_per_usd = fx.filter(F.substring("symbol_norm", 4, 3) == F.lit("USD")).select(
        F.substring("symbol_norm", 1, 3).alias("currency"),
        F.col("close_price").alias("ccy_usd_rate"),
    ).dropDuplicates(["currency"])
    usd_per_ccy = fx.filter(F.substring("symbol_norm", 1, 3) == F.lit("USD")).select(
        F.substring("symbol_norm", 4, 3).alias("currency"),
        F.col("close_price").alias("usd_ccy_rate"),
    ).dropDuplicates(["currency"])
    return ccy_per_usd, usd_per_ccy


def mark_to_market(positions: DataFrame, closes: DataFrame) -> DataFrame:
    """Left-join closes and convert quantity × close_price into USD."""
    one = F.lit(1).cast(PRICE)
    par_scale = F.lit("0.01").cast(PRICE)
    ccy_usd, usd_ccy = _fx_legs(closes)
    joined = (
        positions
        .join(F.broadcast(closes), on=["asset_class", "symbol_norm"], how="left")
        .join(F.broadcast(ccy_usd), on="currency", how="left")
        .join(F.broadcast(usd_ccy), on="currency", how="left")
    )
    fx_rate = (
        F.when(F.col("currency") == "USD", one)
        .when(F.col("ccy_usd_rate").isNotNull(), F.col("ccy_usd_rate").cast(PRICE))
        .when(
            F.col("usd_ccy_rate").isNotNull() & (F.col("usd_ccy_rate") != 0),
            (one / F.col("usd_ccy_rate").cast(PRICE)).cast(PRICE),
        )
    )
    multiplier = F.coalesce(F.col("contract_multiplier").cast(PRICE), one)
    price_scale = F.when(F.col("price_convention") == "percent_of_par", par_scale).otherwise(multiplier)
    mtm_usd = (
        F.col("position_quantity").cast(PRICE)
        * F.col("close_price")
        * price_scale
        * fx_rate
    ).cast(PRICE)
    reject_reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_position"))
        .when(F.col("position_quantity").isNull(), F.lit("null_quantity"))
        .when(F.col("symbol_norm").isNull() | (F.col("symbol_norm") == ""), F.lit("blank_symbol"))
        .when(F.col("close_price").isNull(), F.lit("missing_market_price"))
        .when(fx_rate.isNull(), F.lit("missing_fx_rate"))
    )
    return (
        joined
        .withColumn("fx_rate_to_usd", fx_rate)
        .withColumn("price_scale", price_scale)
        .withColumn("mtm_usd", F.when(reject_reason.isNull(), mtm_usd))
        .withColumn("reject_reason", reject_reason)
        .drop("ccy_usd_rate", "usd_ccy_rate", "_corrupt_record")
    )


def _path_exists(spark: SparkSession, uri: str) -> bool:
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(conf)
    return fs.exists(path)


def _raw_market(spark: SparkSession, trade_date: date) -> DataFrame:
    day = trade_date.isoformat()
    frames = []
    for asset_class in ASSET_CLASSES:
        uri = f"s3a://{RAW_BUCKET}/market_data/dt={day}/{day}_{asset_class}.csv"
        log.info("reading raw market data %s", uri)
        frame = (
            spark.read.option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .csv(uri)
            .withColumn("asset_class", F.lit(asset_class))
        )
        frames.append(frame)
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    return clean_quotes(combined).filter(F.col("reject_reason").isNull())


def load_market(spark: SparkSession, trade_date: date) -> DataFrame:
    day = trade_date.isoformat()
    processed = f"s3a://{PROCESSED_BUCKET}/market_data/dt={day}"
    if _path_exists(spark, processed):
        log.info("using processed market closes from %s", processed)
        return spark.read.parquet(processed)
    log.info("processed market data is not in %s; deriving closes from raw CSVs", processed)
    return _raw_market(spark, trade_date)


def _write_parquet(frame: DataFrame, uri: str) -> None:
    frame.coalesce(1).write.mode("overwrite").parquet(uri)


def clean(spark: SparkSession, trade_date: date) -> None:
    day = trade_date.isoformat()
    source = f"s3a://{RAW_BUCKET}/portfolio/dt={day}/{day}_portfolio.json"
    processed = f"s3a://{PROCESSED_BUCKET}/portfolio/dt={day}"
    quarantine = f"s3a://{QUARANTINE_BUCKET}/portfolio/dt={day}"
    log.info("normalizing symbols to uppercase alphanumeric before the market join")

    positions = flatten_positions(read_positions(spark, source))
    closes = latest_closes(load_market(spark, trade_date))
    log.info("market symbols available=%s", closes.count())
    classified = mark_to_market(positions, closes).cache()
    raw_count = classified.count()
    good = classified.filter(F.col("reject_reason").isNull())
    bad = classified.filter(F.col("reject_reason").isNotNull())
    good_count = good.count()
    bad_count = bad.count()
    if raw_count != good_count + bad_count:
        raise RuntimeError(
            f"row split failed: raw={raw_count} processed={good_count} quarantined={bad_count}"
        )

    log.info("portfolio rows=%s", raw_count)
    _write_parquet(good.drop("reject_reason"), processed)
    mtm_total = good.agg(F.sum("mtm_usd").alias("mtm_usd")).collect()[0]["mtm_usd"]
    log.info("wrote %s marked positions to %s mtm_usd=%s", good_count, processed, mtm_total)
    _write_parquet(bad, quarantine)
    log.info("wrote %s non-conforming positions to %s", bad_count, quarantine)
    if bad_count:
        breakdown = bad.groupBy("reject_reason").count().orderBy(F.desc("count")).collect()
        for row in breakdown:
            log.warning("quarantine rows=%s reason=%s", row["count"], row["reject_reason"])
    else:
        log.info("no positions quarantined")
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

    spark = get_spark("clean_portfolio")
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    log.info("cleaning portfolio for %s", args.date.isoformat())
    try:
        clean(spark, args.date)
    except Exception:
        log.exception("portfolio clean failed for %s", args.date.isoformat())
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
