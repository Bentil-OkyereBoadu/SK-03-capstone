"""Generate an internal portfolio snapshot and upload it to MinIO.

The file is a JSON array of end-of-day positions. Each account holds an
instrument at most once. Accounts, equity symbols, FX pairs, bond ISINs, and
futures contracts match the trade log and market-data files.

Destination:
    s3://fincore-raw/portfolio/dt=YYYY-MM-DD/YYYY-MM-DD_portfolio.json

Requires MINIO_ENDPOINT, MINIO_ACCESS_KEY, and MINIO_SECRET_KEY.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import tempfile
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import NamedTuple

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKET = "fincore-raw"
DEFAULT_RECORDS = 8_000
ACCOUNT_COUNT = 250
BROKERS = ("BRKR-GS", "BRKR-MS", "BRKR-JPM", "BRKR-CITI")
FUTURES_MULTIPLIER = {
    "ES": 50,
    "NQ": 20,
    "CL": 1_000,
    "GC": 100,
    "ZN": 1_000,
    "NG": 10_000,
    "ZC": 50,
}

# symbol, reference price in cents, primary exchange (MIC)
EQUITIES = (
    ("AAPL", 18950, "XNAS"),
    ("MSFT", 41520, "XNAS"),
    ("NVDA", 11840, "XNAS"),
    ("AMZN", 18610, "XNAS"),
    ("GOOGL", 16430, "XNAS"),
    ("META", 57225, "XNAS"),
    ("AVGO", 17280, "XNAS"),
    ("TSLA", 24860, "XNAS"),
    ("AMD", 15640, "XNAS"),
    ("NFLX", 71015, "XNAS"),
    ("INTC", 2315, "XNAS"),
    ("QCOM", 16890, "XNAS"),
    ("JPM", 22340, "XNYS"),
    ("BAC", 3985, "XNYS"),
    ("GS", 51270, "XNYS"),
    ("V", 27540, "XNYS"),
    ("MA", 49320, "XNYS"),
    ("UNH", 58430, "XNYS"),
    ("JNJ", 16210, "XNYS"),
    ("XOM", 11875, "XNYS"),
    ("CVX", 14720, "XNYS"),
    ("WMT", 8125, "XNYS"),
    ("PG", 16840, "XNYS"),
    ("KO", 6840, "XNYS"),
    ("DIS", 9420, "XNYS"),
    ("BA", 15530, "XNYS"),
    ("CAT", 38810, "XNYS"),
    ("SPY", 57230, "ARCX"),
    ("QQQ", 48915, "XNAS"),
    ("IWM", 21840, "ARCX"),
)
# base, quote, reference scaled price, scale, one-pip width in that scale
FX_PAIRS = (
    ("EUR", "USD", 108500, 100_000, 10),
    ("GBP", "USD", 127200, 100_000, 10),
    ("AUD", "USD", 66200, 100_000, 10),
    ("NZD", "USD", 59800, 100_000, 10),
    ("USD", "CHF", 88200, 100_000, 10),
    ("USD", "CAD", 136200, 100_000, 10),
    ("EUR", "GBP", 85300, 100_000, 10),
    ("USD", "JPY", 149500, 1_000, 10),
    ("EUR", "JPY", 162300, 1_000, 10),
    ("GBP", "JPY", 190200, 1_000, 10),
)
# isin, ticker, issuer, coupon scaled by 1000, maturity, yield scaled by 1000, price scaled by 1000
BONDS = (
    ("US91282CJL54", "US10Y", "US TREASURY", 4250, "2034-11-15", 4180, 100550),
    ("US91282CKY65", "US2Y", "US TREASURY", 4125, "2027-06-30", 4050, 100120),
    ("US912810UH90", "US30Y", "US TREASURY", 4625, "2055-05-15", 4540, 101250),
    ("US91282CJR25", "US5Y", "US TREASURY", 4000, "2030-10-31", 4090, 99640),
    ("US037833EQ26", "AAPL", "APPLE INC", 4100, "2033-08-08", 4350, 98200),
    ("US594918CC23", "MSFT", "MICROSOFT CORP", 3500, "2035-02-12", 4280, 94800),
    ("US46647PCX36", "JPM", "JPMORGAN CHASE", 5000, "2032-01-15", 4910, 100650),
    ("US06051GJS25", "BAC", "BANK OF AMERICA", 4750, "2031-04-22", 4880, 99150),
    ("US38141GXL68", "GS", "GOLDMAN SACHS", 5150, "2034-05-22", 5020, 101050),
    ("US92826CAP62", "V", "VISA INC", 4150, "2035-12-14", 4400, 98050),
    ("US30231GBH16", "XOM", "EXXON MOBIL", 4900, "2036-03-01", 4760, 101200),
    ("US91324PEB34", "UNH", "UNITEDHEALTH", 5350, "2036-02-15", 5180, 101400),
)
# symbol, underlying, expiry, exchange, reference, scale, tick
FUTURES = (
    ("ESZ6", "ES", "2026-12-18", "XCME", 572050, 100, 25),
    ("NQZ6", "NQ", "2026-12-18", "XCME", 2015025, 100, 25),
    ("CLX6", "CL", "2026-10-20", "XNYM", 7850, 100, 1),
    ("CLZ6", "CL", "2026-11-20", "XNYM", 7780, 100, 1),
    ("GCZ6", "GC", "2026-12-29", "XCEC", 265040, 100, 10),
    ("ZNZ6", "ZN", "2026-12-21", "XCBT", 11025, 100, 1),
    ("NGX6", "NG", "2026-10-28", "XNYM", 2850, 1_000, 1),
    ("ZCZ6", "ZC", "2026-12-14", "XCBT", 46825, 100, 25),
)


class Instrument(NamedTuple):
    asset_class: str
    instrument_id: str
    symbol: str
    exchange: str
    currency: str
    ref_price: int
    scale: int
    multiplier: int
    par_divisor: int
    tick: int
    price_convention: str


def _instruments() -> tuple[Instrument, ...]:
    items: list[Instrument] = []
    for symbol, price, exchange in EQUITIES:
        items.append(Instrument("equity", symbol, symbol, exchange, "USD", price, 100, 1, 1, 1, "per_unit"))
    for base, quote, price, scale, pip in FX_PAIRS:
        items.append(Instrument(
            "fx", f"{base}{quote}", f"{base}{quote}", "OTC", quote, price, scale, 1, 1, pip, "per_unit",
        ))
    for isin, ticker, _issuer, _coupon, _maturity, _yield, price in BONDS:
        items.append(Instrument(
            "fixed_income", isin, ticker, "OTC", "USD", price, 1_000, 1, 100, 10, "percent_of_par",
        ))
    for symbol, underlying, _expiry, exchange, price, scale, tick in FUTURES:
        items.append(Instrument(
            "futures", symbol, symbol, exchange, "USD", price, scale,
            FUTURES_MULTIPLIER[underlying], 1, tick, "per_unit",
        ))
    return tuple(items)


def _scaled(value: int, scale: int) -> str:
    digits = len(str(scale)) - 1
    sign = "-" if value < 0 else ""
    value = abs(value)
    whole, frac = divmod(value, scale)
    return f"{sign}{whole}.{frac:0{digits}d}"


def _value_cents(qty: int, price: int, instrument: Instrument) -> int:
    """Signed currency amount in cents. Half rounds away from zero."""
    denom = instrument.scale * instrument.par_divisor
    num = qty * price * instrument.multiplier * 100
    sign = 1 if num >= 0 else -1
    return sign * ((abs(num) + denom // 2) // denom)


def _mark(ref_price: int, tick: int, rng: random.Random) -> tuple[int, int]:
    jitter_bps = rng.randint(-150, 150)
    market = max(tick, ref_price + (ref_price * jitter_bps) // 10_000)
    market = max(tick, ((market + tick // 2) // tick) * tick)
    cost_bps = rng.randint(-80, 80)
    cost = max(tick, market + (market * cost_bps) // 10_000)
    cost = max(tick, ((cost + tick // 2) // tick) * tick)
    return cost, market


def _quantity(asset_class: str, rng: random.Random) -> int:
    if asset_class == "equity":
        qty = rng.randrange(1, 51) * 100
    elif asset_class == "futures":
        qty = rng.randint(1, 50)
    else:
        qty = rng.randrange(1, 51) * 100_000
    if rng.randrange(5) == 0:
        qty = -qty
    return qty


def _risk_limits(asset_class: str) -> dict[str, int]:
    limits = {
        "equity": (50_000, 5_000_000, 250_000),
        "fx": (10_000_000, 20_000_000, 500_000),
        "fixed_income": (10_000_000, 15_000_000, 400_000),
        "futures": (500, 10_000_000, 750_000),
    }
    max_position_qty, max_notional_usd, var_limit_usd = limits[asset_class]
    return {
        "max_position_qty": max_position_qty,
        "max_notional_usd": max_notional_usd,
        "var_limit_usd": var_limit_usd,
    }


def _book(asset_class: str, qty: int) -> str:
    if asset_class == "equity":
        return "EQ-LONG" if qty > 0 else "EQ-SHORT"
    if asset_class == "fx":
        return "FX-SPOT"
    if asset_class == "fixed_income":
        return "FI-CORE"
    return "FUT-MACRO"


def _positions(trade_date: date, records: int, rng: random.Random) -> list[dict]:
    instruments = _instruments()
    accounts = [f"ACCT{number:04d}" for number in range(1, ACCOUNT_COUNT + 1)]
    slots = [(account, instrument) for account in accounts for instrument in instruments]
    if records > len(slots):
        raise RuntimeError(
            f"{records} positions were requested, but only {len(slots)} "
            "unique account and instrument pairs exist"
        )
    rng.shuffle(slots)
    chosen = sorted(slots[:records], key=lambda item: (item[0], item[1].asset_class, item[1].instrument_id))
    yyyymmdd = trade_date.strftime("%Y%m%d")
    as_of = trade_date.isoformat()
    snapshot_ts = f"{as_of}T21:00:00Z"
    rows: list[dict] = []
    for seq, (account, instrument) in enumerate(chosen, start=1):
        qty = _quantity(instrument.asset_class, rng)
        cost, market = _mark(instrument.ref_price, instrument.tick, rng)
        cost_value = _value_cents(qty, cost, instrument)
        market_value = _value_cents(qty, market, instrument)
        account_number = int(account[4:])
        rows.append({
            "position_id": f"POS{yyyymmdd}{seq:07d}",
            "as_of_date": as_of,
            "snapshot_ts": snapshot_ts,
            "account_id": account,
            "book": _book(instrument.asset_class, qty),
            "asset_class": instrument.asset_class,
            "instrument_id": instrument.instrument_id,
            "symbol": instrument.symbol,
            "exchange": instrument.exchange,
            "currency": instrument.currency,
            "quantity": qty,
            "cost_price": _scaled(cost, instrument.scale),
            "market_price": _scaled(market, instrument.scale),
            "cost_value": _scaled(cost_value, 100),
            "market_value": _scaled(market_value, 100),
            "unrealized_pnl": _scaled(market_value - cost_value, 100),
            "contract_multiplier": instrument.multiplier,
            "price_convention": instrument.price_convention,
            "custodian": BROKERS[(account_number - 1) % len(BROKERS)],
            "metadata": {"risk_limits": _risk_limits(instrument.asset_class)},
        })
    return rows


def _line(row: dict) -> str:
    return (
        "{"
        f'"position_id":{json.dumps(row["position_id"])},'
        f'"as_of_date":{json.dumps(row["as_of_date"])},'
        f'"snapshot_ts":{json.dumps(row["snapshot_ts"])},'
        f'"account_id":{json.dumps(row["account_id"])},'
        f'"book":{json.dumps(row["book"])},'
        f'"asset_class":{json.dumps(row["asset_class"])},'
        f'"instrument_id":{json.dumps(row["instrument_id"])},'
        f'"symbol":{json.dumps(row["symbol"])},'
        f'"exchange":{json.dumps(row["exchange"])},'
        f'"currency":{json.dumps(row["currency"])},'
        f'"quantity":{row["quantity"]},'
        f'"cost_price":{row["cost_price"]},'
        f'"market_price":{row["market_price"]},'
        f'"cost_value":{row["cost_value"]},'
        f'"market_value":{row["market_value"]},'
        f'"unrealized_pnl":{row["unrealized_pnl"]},'
        f'"contract_multiplier":{row["contract_multiplier"]},'
        f'"price_convention":{json.dumps(row["price_convention"])},'
        f'"custodian":{json.dumps(row["custodian"])},'
        f'"metadata":{json.dumps(row["metadata"], separators=(",", ":"))}'
        "}"
    )


def write_portfolio(path: str, trade_date: date, records: int, seed: int) -> None:
    rows = _positions(trade_date, records, random.Random(seed))
    with open(path, "w", encoding="ascii", newline="\n") as handle:
        handle.write("[\n")
        for index, row in enumerate(rows):
            suffix = ",\n" if index < len(rows) - 1 else "\n"
            handle.write(_line(row) + suffix)
        handle.write("]\n")
    print(f"generated {records:,} portfolio positions")


def _money(text: str) -> Decimal:
    return Decimal(text).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _verify_file(path: str, trade_date: date, records: int) -> None:
    with open(path, encoding="ascii") as handle:
        payload = json.load(handle)
    if not isinstance(payload, list) or len(payload) != records:
        raise RuntimeError(f"expected {records} positions, found {len(payload) if isinstance(payload, list) else 'invalid JSON'}")
    as_of = trade_date.isoformat()
    seen_ids: set[str] = set()
    seen_keys: set[tuple[str, str]] = set()
    cent = Decimal("0.01")
    for row in payload:
        position_id = row["position_id"]
        key = (row["account_id"], row["instrument_id"])
        if position_id in seen_ids or key in seen_keys:
            raise RuntimeError(f"duplicate portfolio position {position_id}")
        seen_ids.add(position_id)
        seen_keys.add(key)
        if row["as_of_date"] != as_of or row["quantity"] == 0:
            raise RuntimeError(f"{position_id} is not an open position on {as_of}")
        if row["asset_class"] == "equity":
            expected_book = "EQ-LONG" if row["quantity"] > 0 else "EQ-SHORT"
            if row["book"] != expected_book:
                raise RuntimeError(f"{position_id} book does not match its sign")
        price = Decimal(str(row["market_price"]))
        cost = Decimal(str(row["cost_price"]))
        qty = Decimal(row["quantity"])
        multiplier = Decimal(row["contract_multiplier"])
        if row["price_convention"] == "percent_of_par":
            market_value = qty * price / Decimal(100)
            cost_value = qty * cost / Decimal(100)
        else:
            market_value = qty * price * multiplier
            cost_value = qty * cost * multiplier
        market_value = market_value.quantize(cent, rounding=ROUND_HALF_UP)
        cost_value = cost_value.quantize(cent, rounding=ROUND_HALF_UP)
        if _money(str(row["market_value"])) != market_value or _money(str(row["cost_value"])) != cost_value:
            raise RuntimeError(f"{position_id} market value does not match price and quantity")
        pnl = (market_value - cost_value).quantize(cent, rounding=ROUND_HALF_UP)
        if _money(str(row["unrealized_pnl"])) != pnl:
            raise RuntimeError(f"{position_id} unrealized pnl does not match")


def _s3_client():
    required = ("MINIO_ENDPOINT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise SystemExit(f"Missing environment variables: {', '.join(missing)}")
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)
        print(f"created: {bucket}")


def upload_portfolio(path: str, trade_date: date) -> str:
    key = f"portfolio/dt={trade_date.isoformat()}/{trade_date.isoformat()}_portfolio.json"
    client = _s3_client()
    _ensure_bucket(client, BUCKET)
    client.upload_file(
        path,
        BUCKET,
        key,
        ExtraArgs={"ContentType": "application/json"},
    )
    return f"s3://{BUCKET}/{key}"


def generate_and_upload(trade_date: date, records: int = DEFAULT_RECORDS, seed: int = 44) -> str:
    fd, path = tempfile.mkstemp(prefix="portfolio_", suffix=".json")
    os.close(fd)
    try:
        print(f"writing {records:,} portfolio positions for {trade_date.isoformat()}")
        write_portfolio(path, trade_date, records, seed)
        _verify_file(path, trade_date, records)
        uri = upload_portfolio(path, trade_date)
    finally:
        if os.path.exists(path):
            os.remove(path)
    print(f"uploaded {uri}")
    return uri


def _parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must be YYYY-MM-DD") from exc


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        type=_parse_date,
        default=datetime.now(timezone.utc).date(),
        help="Hive partition date (default: today, UTC)",
    )
    parser.add_argument("--records", type=int, default=DEFAULT_RECORDS)
    parser.add_argument("--seed", type=int, default=44)
    args = parser.parse_args(argv)
    if args.records < 1:
        parser.error("--records must be at least 1")
    generate_and_upload(args.date, args.records, args.seed)


if __name__ == "__main__":
    main()
