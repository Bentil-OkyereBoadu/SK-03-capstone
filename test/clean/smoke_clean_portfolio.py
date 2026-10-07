"""Smoke check for portfolio mark-to-market."""
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "jobs" / "clean_data"))
sys.path.insert(0, str(ROOT / "jobs" / "generate_data"))

from clean_portfolio import flatten_positions, latest_closes, mark_to_market, normalize_symbol, read_positions
from internal_portfolio import _line, _risk_limits

spark = (
    SparkSession.builder.master("local[1]")
    .appName("clean_portfolio_smoke")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

sample = {
    "position_id": "POS1",
    "as_of_date": "2026-10-05",
    "snapshot_ts": "2026-10-05T21:00:00Z",
    "account_id": "ACCT0001",
    "book": "FX-SPOT",
    "asset_class": "fx",
    "instrument_id": "EURUSD",
    "symbol": "eur/usd",
    "exchange": "OTC",
    "currency": "USD",
    "quantity": 1000,
    "cost_price": 1.2,
    "market_price": 1.25,
    "cost_value": 1200,
    "market_value": 1250,
    "unrealized_pnl": 50,
    "contract_multiplier": 1,
    "price_convention": "per_unit",
    "custodian": "BRKR-GS",
    "metadata": {"risk_limits": _risk_limits("fx")},
}
path = "/tmp/portfolio_smoke.json"
with open(path, "w", encoding="ascii") as handle:
    handle.write("[\n" + _line(sample) + "\n]\n")
parsed = flatten_positions(read_positions(spark, path)).collect()[0]
assert parsed["symbol_norm"] == "EURUSD"
assert parsed["max_position_qty"] == 10_000_000
assert parsed["max_notional_usd"] == 20_000_000
assert parsed["var_limit_usd"] == 500_000
assert json.loads(_line(sample))["metadata"]["risk_limits"]["var_limit_usd"] == 500_000

quotes = spark.createDataFrame(
    [
        ("equity", "AAPL", None, None, "10", "2026-10-05T14:00:00Z"),
        ("equity", "AAPL", None, None, "9", "2026-10-05T13:00:00Z"),
        ("fx", None, "EURUSD", None, "1.25", "2026-10-05T14:00:00Z"),
        ("fx", None, "USDJPY", None, "150", "2026-10-05T14:00:00Z"),
        ("fx", None, "GBPUSD", None, "1.25", "2026-10-05T14:00:00Z"),
        ("fx", None, "EURGBP", None, "0.80", "2026-10-05T14:00:00Z"),
        ("fixed_income", None, None, "US10Y", "101", "2026-10-05T14:00:00Z"),
        ("futures", "ESZ6", None, None, "5000", "2026-10-05T14:00:00Z"),
    ],
    ["asset_class", "symbol", "pair", "ticker", "close_price", "quote_ts"],
)
closes = latest_closes(quotes)
assert closes.filter("symbol_norm = 'AAPL'").collect()[0]["close_price"] == 10

positions = spark.createDataFrame(
    [
        ("P1", "equity", "AAPL", "USD", 100, 1, "per_unit", None),
        ("P2", "fx", "eur/usd", "USD", 1000, 1, "per_unit", None),
        ("P3", "fx", "USDJPY", "JPY", 1000, 1, "per_unit", None),
        ("P4", "fx", "EURGBP", "GBP", 1000, 1, "per_unit", None),
        ("P5", "fixed_income", "US10Y", "USD", 100000, 1, "percent_of_par", None),
        ("P6", "futures", "ESZ6", "USD", 2, 50, "per_unit", None),
        ("P7", "equity", "MISSING", "USD", 10, 1, "per_unit", None),
        ("P8", "equity", "BAD", "USD", 10, 1, "per_unit", "corrupt"),
    ],
    [
        "position_id", "asset_class", "symbol", "currency",
        "position_quantity", "contract_multiplier", "price_convention", "_corrupt_record",
    ],
)
positions = positions.withColumn("symbol_norm", normalize_symbol("symbol"))
out = {row["position_id"]: row for row in mark_to_market(positions, closes).collect()}


def money(row):
    return round(float(row["mtm_usd"]), 2)


assert out["P1"]["reject_reason"] is None and money(out["P1"]) == 1000
assert out["P2"]["symbol_norm"] == "EURUSD" and money(out["P2"]) == 1250
assert money(out["P3"]) == 1000
assert money(out["P4"]) == 1000
assert money(out["P5"]) == 101000
assert money(out["P6"]) == 500000
assert out["P7"]["reject_reason"] == "missing_market_price"
assert out["P8"]["reject_reason"] == "malformed_position"
print("ok")
spark.stop()
