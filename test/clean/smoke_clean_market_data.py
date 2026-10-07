"""Smoke check for market-data close_price rules."""
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "jobs" / "clean_data"))

from clean_market_data import transform

spark = (
    SparkSession.builder.master("local[1]")
    .appName("clean_market_data_smoke")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

equity = spark.createDataFrame(
    [
        ("EQ1", "2026-10-05T14:00:00.000Z", "AAPL", "189.50", "189.40", "189.60", "equity"),
        ("EQ2", "2026-10-05T14:00:01.000Z", "MSFT", None, "410.00", "410.20", "equity"),
        ("EQ3", "2026-10-05T14:00:02.000Z", "BAC", "0", "39.00", "39.10", "equity"),
        ("EQ4", "2026-10-05T14:00:03.000Z", "INTC", "-1.00", "23.00", "23.10", "equity"),
        ("EQ5", "2026-10-05T14:00:04.000Z", "XOM", "ABC", "118.00", "118.20", "equity"),
    ],
    ["quote_id", "quote_ts", "symbol", "last", "bid", "ask", "asset_class"],
)
fx = spark.createDataFrame(
    [
        ("FX1", "2026-10-05T14:00:00.000Z", "EURUSD", "1.08500", "1.08490", "fx"),
        ("FX2", "2026-10-05T14:00:01.000Z", "GBPUSD", None, "1.27000", "fx"),
    ],
    ["quote_id", "quote_ts", "pair", "mid", "bid", "asset_class"],
)
bonds = spark.createDataFrame(
    [
        ("FI1", "2026-10-05T14:00:00.000Z", "US10Y", "99.000", "101.000", "fixed_income"),
        ("FI2", "2026-10-05T14:00:01.000Z", "US2Y", "100.000", None, "fixed_income"),
    ],
    ["quote_id", "quote_ts", "ticker", "bid_price", "ask_price", "asset_class"],
)
futures = spark.createDataFrame(
    [
        ("FT1", "2026-10-05T14:00:00.000Z", "ESZ6", "5720.50", "futures"),
        ("FT2", "2026-10-05T14:00:01.000Z", "CLX6", "78.50", "futures"),
    ],
    ["quote_id", "quote_ts", "symbol", "last", "asset_class"],
).withColumn("_corrupt_record", F.when(F.col("quote_id") == "FT2", F.lit("bad,line")).otherwise(F.lit(None)))

combined = equity.unionByName(fx, allowMissingColumns=True)
combined = combined.unionByName(bonds, allowMissingColumns=True)
combined = combined.unionByName(futures, allowMissingColumns=True)
out = {row["quote_id"]: row for row in transform(combined).collect()}

assert out["EQ1"]["reject_reason"] is None
assert float(out["EQ1"]["close_price"]) == 189.50
assert out["EQ2"]["reject_reason"] == "null_close_price"
assert out["EQ2"]["close_price"] is None
assert out["EQ3"]["reject_reason"] == "non_positive_close_price"
assert out["EQ4"]["reject_reason"] == "non_positive_close_price"
assert out["EQ5"]["reject_reason"] == "invalid_close_price"
assert out["FX1"]["reject_reason"] is None
assert float(out["FX1"]["close_price"]) == 1.085
assert out["FX2"]["reject_reason"] == "null_close_price"
assert out["FI1"]["reject_reason"] is None
assert float(out["FI1"]["close_price"]) == 100.0
assert out["FI2"]["reject_reason"] == "null_close_price"
assert out["FT1"]["reject_reason"] is None
assert float(out["FT1"]["close_price"]) == 5720.50
assert out["FT2"]["reject_reason"] == "malformed_line"
print("ok")
spark.stop()
