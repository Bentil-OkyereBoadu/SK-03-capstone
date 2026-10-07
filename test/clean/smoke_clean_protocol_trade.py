"""Smoke check for FIX trade cleaning."""
import random
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "jobs" / "generate_data"))
sys.path.insert(0, str(ROOT / "jobs" / "clean_data"))

from protocol_trade import build_trade
from clean_protocol_trade import TAGS, transform
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]")
    .appName("clean_protocol_trade_smoke")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
rng = random.Random(1)
good = [build_trade(i, "20261005", rng).rstrip("\n") for i in range(1, 4)]
truncated = good[0][:40]
bad_side = re.sub(r"\|54=[12]\|", "|54=9|", good[1], count=1)
bad_time = re.sub(r"\|60=[^|]+", "|60=NOT-A-TIME", good[2], count=1)
rows = (
    [(line, "good") for line in good]
    + [(truncated, "bad"), (bad_side, "bad"), (bad_time, "bad"), ("", "bad")]
)
frame = spark.createDataFrame(rows, ["raw_line", "source_file"])
out = transform(frame).collect()
clean = [row for row in out if row["reject_reason"] is None]
bad = [row for row in out if row["reject_reason"] is not None]
print("clean", len(clean), "bad", len(bad))
for row in clean:
    assert row["side"] in {"BUY", "SELL"}
    assert row["transact_time"] is not None
    assert row["54"] in {"1", "2"}
    assert row["8"] == "FIX.4.4"
    assert row["55"]
print("sample", clean[0]["55"], clean[0]["side"], clean[0]["transact_time"], clean[0]["60"])
for row in bad:
    print("reject", row["reject_reason"])
assert len(clean) == 3
assert len(bad) == 4
reasons = {row["reject_reason"] for row in bad}
assert "malformed_line" in reasons
assert any("invalid_side" in row["reject_reason"] for row in bad)
assert any("invalid_transact_time" in row["reject_reason"] for row in bad)
assert set(TAGS).issubset(set(clean[0].asDict()))
spark.stop()
print("ok")
