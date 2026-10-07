"""Generate market-data CSVs and upload them to MinIO.

50,000 quotes are split evenly across one file per asset class:

    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_equity.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_fx.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_fixed_income.csv
    s3://fincore-raw/market_data/dt=YYYY-MM-DD/YYYY-MM-DD_futures.csv

Equity symbols match the FIX trade log. Requires MINIO_ENDPOINT,
MINIO_ACCESS_KEY, and MINIO_SECRET_KEY.
"""

from __future__ import annotations

import argparse
import csv
import os
import random
import tempfile
from datetime import date, datetime, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKET = "fincore-raw"
DEFAULT_RECORDS = 50_000
# US cash session in UTC seconds-from-midnight: 13:30 through 20:00.
SESSION_OPEN = 13 * 3600 + 30 * 60
SESSION_SECONDS = 6 * 3600 + 30 * 60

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

EQUITY_HEADER = [
    "quote_id", "quote_ts", "symbol", "exchange", "currency",
    "bid", "ask", "last", "bid_size", "ask_size", "volume",
]
FX_HEADER = [
    "quote_id", "quote_ts", "pair", "base_ccy", "quote_ccy", "bid", "ask", "mid",
]
BOND_HEADER = [
    "quote_id", "quote_ts", "isin", "ticker", "issuer", "coupon_pct", "maturity",
    "currency", "bid_yield", "ask_yield", "bid_price", "ask_price",
]
FUTURES_HEADER = [
    "quote_id", "quote_ts", "symbol", "underlying", "expiry", "exchange",
    "bid", "ask", "last", "volume", "open_interest",
]
CLASSES = (
    ("equity", EQUITY_HEADER),
    ("fx", FX_HEADER),
    ("fixed_income", BOND_HEADER),
    ("futures", FUTURES_HEADER),
)


def _scaled(value: int, scale: int) -> str:
    digits = len(str(scale)) - 1
    sign = "-" if value < 0 else ""
    value = abs(value)
    whole, frac = divmod(value, scale)
    return f"{sign}{whole}.{frac:0{digits}d}"


def _quote_ts(trade_date: date, rng: random.Random) -> str:
    second = SESSION_OPEN + rng.randrange(SESSION_SECONDS)
    hour, rem = divmod(second, 3600)
    minute, sec = divmod(rem, 60)
    return (
        f"{trade_date.isoformat()}T{hour:02d}:{minute:02d}:{sec:02d}."
        f"{rng.randrange(1000):03d}Z"
    )


def _split_counts(total: int, buckets: int) -> list[int]:
    base, remainder = divmod(total, buckets)
    return [base + (1 if index < remainder else 0) for index in range(buckets)]


def _equity_row(seq: int, yyyymmdd: str, trade_date: date, rng: random.Random) -> list[str]:
    symbol, ref_cents, exchange = EQUITIES[rng.randrange(len(EQUITIES))]
    jitter_bps = rng.randint(-150, 150)
    mid = max(2, ref_cents + (ref_cents * jitter_bps) // 10_000)
    spread = max(2, (ref_cents // 5_000) * 2)
    bid = max(1, mid - spread // 2)
    ask = bid + spread
    last = bid + rng.randrange(spread + 1)
    return [
        f"EQ{yyyymmdd}{seq:07d}",
        _quote_ts(trade_date, rng),
        symbol,
        exchange,
        "USD",
        _scaled(bid, 100),
        _scaled(ask, 100),
        _scaled(last, 100),
        str(rng.randrange(1, 51) * 100),
        str(rng.randrange(1, 51) * 100),
        str(rng.randrange(500, 80_001) * 100),
    ]


def _fx_row(seq: int, yyyymmdd: str, trade_date: date, rng: random.Random) -> list[str]:
    base, quote, ref, scale, pip = FX_PAIRS[rng.randrange(len(FX_PAIRS))]
    jitter_pips = rng.randint(-15, 15)
    mid = max(pip, ref + jitter_pips * pip)
    bid = mid - pip // 2
    ask = mid + pip // 2
    return [
        f"FX{yyyymmdd}{seq:07d}",
        _quote_ts(trade_date, rng),
        f"{base}{quote}",
        base,
        quote,
        _scaled(bid, scale),
        _scaled(ask, scale),
        _scaled(mid, scale),
    ]


def _bond_row(seq: int, yyyymmdd: str, trade_date: date, rng: random.Random) -> list[str]:
    isin, ticker, issuer, coupon, maturity, ref_yield, ref_price = BONDS[rng.randrange(len(BONDS))]
    # 1 bp = 10 units when yield is stored at 3 decimal percent. Price moves the other way.
    bump = rng.randint(-8, 8)
    mid_yield = max(20, ref_yield + bump * 10)
    mid_price = max(2_000, ref_price - bump * 15)
    bid_yield = mid_yield + 10
    ask_yield = mid_yield - 10
    bid_price = mid_price - 10
    ask_price = mid_price + 10
    return [
        f"FI{yyyymmdd}{seq:07d}",
        _quote_ts(trade_date, rng),
        isin,
        ticker,
        issuer,
        _scaled(coupon, 1_000),
        maturity,
        "USD",
        _scaled(bid_yield, 1_000),
        _scaled(ask_yield, 1_000),
        _scaled(bid_price, 1_000),
        _scaled(ask_price, 1_000),
    ]


def _futures_row(seq: int, yyyymmdd: str, trade_date: date, rng: random.Random) -> list[str]:
    symbol, underlying, expiry, exchange, ref, scale, tick = FUTURES[rng.randrange(len(FUTURES))]
    mid = max(tick, ref + rng.randint(-40, 40) * tick)
    bid = mid
    ask = mid + tick
    last = bid if rng.randrange(2) == 0 else ask
    return [
        f"FT{yyyymmdd}{seq:07d}",
        _quote_ts(trade_date, rng),
        symbol,
        underlying,
        expiry,
        exchange,
        _scaled(bid, scale),
        _scaled(ask, scale),
        _scaled(last, scale),
        str(rng.randint(100, 80_000)),
        str(rng.randint(10_000, 2_000_000)),
    ]


BUILDERS = {
    "equity": _equity_row,
    "fx": _fx_row,
    "fixed_income": _bond_row,
    "futures": _futures_row,
}


def write_class(
    path: str,
    asset_class: str,
    header: list[str],
    trade_date: date,
    records: int,
    rng: random.Random,
) -> None:
    yyyymmdd = trade_date.strftime("%Y%m%d")
    build = BUILDERS[asset_class]
    with open(path, "w", encoding="ascii", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        for seq in range(1, records + 1):
            writer.writerow(build(seq, yyyymmdd, trade_date, rng))
    print(f"generated {records:,} {asset_class} quotes")


def _verify_file(path: str, header: list[str], trade_date: date, records: int) -> None:
    with open(path, encoding="ascii", newline="") as handle:
        rows = list(csv.reader(handle))
    if not rows or rows[0] != header:
        raise RuntimeError(f"{path} is missing the expected header")
    data = rows[1:]
    if len(data) != records:
        raise RuntimeError(f"{path} has {len(data)} quotes, expected {records}")
    day = trade_date.isoformat()
    bid_at = header.index("bid") if "bid" in header else None
    ask_at = header.index("ask") if "ask" in header else None
    for row in data:
        if len(row) != len(header) or any(cell == "" for cell in row):
            raise RuntimeError(f"{path} has a malformed quote")
        if not row[1].startswith(day):
            raise RuntimeError(f"{path} quote is outside {day}")
        if bid_at is not None and float(row[bid_at]) > float(row[ask_at]):
            raise RuntimeError(f"{path} has bid above ask")
        if "bid_yield" in header:
            if float(row[header.index("bid_yield")]) < float(row[header.index("ask_yield")]):
                raise RuntimeError(f"{path} has bid yield below ask yield")
            if float(row[header.index("bid_price")]) > float(row[header.index("ask_price")]):
                raise RuntimeError(f"{path} has bid price above ask price")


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


def upload_market_data(paths: dict[str, str], trade_date: date) -> list[str]:
    client = _s3_client()
    _ensure_bucket(client, BUCKET)
    uris: list[str] = []
    for asset_class, path in paths.items():
        key = f"market_data/dt={trade_date.isoformat()}/{trade_date.isoformat()}_{asset_class}.csv"
        client.upload_file(
            path,
            BUCKET,
            key,
            ExtraArgs={"ContentType": "text/csv; charset=us-ascii"},
        )
        uri = f"s3://{BUCKET}/{key}"
        print(f"uploaded {uri}")
        uris.append(uri)
    return uris


def generate_and_upload(
    trade_date: date,
    records: int = DEFAULT_RECORDS,
    seed: int = 44,
) -> list[str]:
    counts = _split_counts(records, len(CLASSES))
    rng = random.Random(seed)
    paths: dict[str, str] = {}
    try:
        print(f"writing {records:,} market-data quotes for {trade_date.isoformat()}")
        for (asset_class, header), count in zip(CLASSES, counts):
            fd, path = tempfile.mkstemp(prefix=f"{asset_class}_", suffix=".csv")
            os.close(fd)
            paths[asset_class] = path
            write_class(path, asset_class, header, trade_date, count, rng)
            _verify_file(path, header, trade_date, count)
        return upload_market_data(paths, trade_date)
    finally:
        for path in paths.values():
            if os.path.exists(path):
                os.remove(path)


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
