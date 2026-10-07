"""Check realized P&L: same-day close, side multiplier, and missing prices."""

from __future__ import annotations

import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

def _jobs_dir() -> Path:
    here = Path(__file__).resolve()
    if len(here.parents) > 2:
        repo_jobs = here.parents[2] / "jobs"
        if (repo_jobs / "etl_job.py").exists():
            return repo_jobs
    airflow_jobs = Path("/opt/airflow/jobs")
    if (airflow_jobs / "etl_job.py").exists():
        return airflow_jobs
    raise SystemExit("cannot find jobs/etl_job.py")


sys.path.insert(0, str(_jobs_dir()))

from pyspark.sql import SparkSession

from etl_job import attribute_trades, portfolio_pnl

TRADE_DATE = date(2026, 10, 5)


def _dec(value) -> Decimal:
    return Decimal(str(value))


def main() -> None:
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("smoke_etl_pnl")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    trades = spark.createDataFrame(
        [
            ("ACCT0001", "aapl", "BUY", "10", "8", "USD"),
            ("ACCT0001", "AAPL", "SELL", "5", "12", "USD"),
            ("ACCT0002", "AAPL", "SELL", "10", "8", "USD"),
            ("ACCT0003", "MISSING", "BUY", "4", "20", "USD"),
            ("ACCT0004", "7203", "BUY", "150", "100", "JPY"),
        ],
        ["1", "55", "side", "32", "6", "15"],
    )
    closes = spark.createDataFrame(
        [
            ("equity", "AAPL", Decimal("10")),
            ("equity", "7203", Decimal("150")),
            ("fx", "USDJPY", Decimal("150")),
        ],
        ["asset_class", "symbol_norm", "close_price"],
    )

    attributed = attribute_trades(trades, closes)
    rows = {row["account_id"]: row for row in attributed.collect() if row["account_id"] != "ACCT0001"}
    by_side = {row.side: row for row in attributed.filter("account_id = 'ACCT0001'").collect()}
    assert _dec(by_side["BUY"].realized_pnl_usd) == Decimal("20.00000000")
    assert by_side["BUY"].side_multiplier == Decimal("1.00000000")
    assert by_side["BUY"].pnl_unresolvable is False
    assert _dec(by_side["SELL"].realized_pnl_usd) == Decimal("10.00000000")
    assert _dec(rows["ACCT0002"].realized_pnl_usd) == Decimal("-20.00000000")
    assert rows["ACCT0002"].side_multiplier == Decimal("-1.00000000")
    assert rows["ACCT0003"].pnl_unresolvable is True
    assert rows["ACCT0003"].realized_pnl_usd is None
    assert rows["ACCT0003"].close_price is None
    assert _dec(rows["ACCT0004"].realized_pnl_usd) == Decimal("50.00000000")

    portfolio = {
        row.account_id: row
        for row in portfolio_pnl(attributed, TRADE_DATE).collect()
    }
    assert set(portfolio) == {"ACCT0001", "ACCT0002", "ACCT0004"}
    assert portfolio["ACCT0001"].trade_count == 2
    assert _dec(portfolio["ACCT0001"].realized_pnl_usd) == Decimal("30.00000000")
    assert portfolio["ACCT0001"].pnl_unresolvable is False
    assert portfolio["ACCT0001"].trade_date == "2026-10-05"
    total = sum(_dec(row.realized_pnl_usd) for row in portfolio.values())
    assert total == Decimal("60.00000000")
    spark.stop()
    print("etl pnl smoke passed")


if __name__ == "__main__":
    main()
