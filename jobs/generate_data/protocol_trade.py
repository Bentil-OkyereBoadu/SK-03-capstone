"""Generate a FIX 4.4 trade log and upload it to MinIO.

Each line is one Execution Report (MsgType 35=8): tag=value fields joined by
'|'. BodyLength (tag 9) and CheckSum (tag 10) follow the FIX framing rules for
that delimiter. The wire protocol uses SOH (0x01); this lake file uses '|' so
it stays ordinary delimited text.

About 2% of lines (1 in 51, roughly 1.96%) are then broken on purpose so the
clean step can quarantine them. The rate stays under the 2% quality-gate
limit, so a normal day still passes while rejection counts are non-zero.
Defects rotate through a truncated line, an invalid side (tag 54), an
unparseable TransactTime (tag 60), and a blank symbol (tag 55). The first and
last lines stay valid so the framing check still has a good record at each end.

Destination:
    s3://fincore-raw/trades/dt=YYYY-MM-DD/YYYY-MM-DD_fix_trades.txt

Requires MINIO_ENDPOINT, MINIO_ACCESS_KEY, and MINIO_SECRET_KEY.
"""

from __future__ import annotations

import argparse
import os
import random
import re
import tempfile
from datetime import date, datetime, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKET = "fincore-raw"
FIELD_DELIM = "|"
DEFAULT_RECORDS = 500_000
SENDER = "FINCORE"
BROKERS = ("BRKR-GS", "BRKR-MS", "BRKR-JPM", "BRKR-CITI")
# symbol, reference price in cents, primary exchange (MIC)
UNIVERSE = (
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
LOT_SIZES = (100, 200, 300, 400, 500, 1000, 1500, 2000, 2500, 5000)
# US cash session expressed in UTC seconds-from-midnight: 13:30 through 20:00.
SESSION_OPEN = 13 * 3600 + 30 * 60
SESSION_SECONDS = 6 * 3600 + 30 * 60
# One row in 51 is about 1.96%, just under the 2% quality-gate limit.
REJECT_EVERY = 51
DEFECTS = (
    "malformed_line",
    "invalid_side",
    "invalid_transact_time",
    "unexpected_tag_layout",
)


def _frame(body: str, delim: str = FIELD_DELIM, begin: str = "FIX.4.4") -> str:
    """Wrap a FIX body (already delimited, trailing delimiter included)."""
    head = f"8={begin}{delim}9={len(body)}{delim}{body}"
    checksum = sum(head.encode("ascii")) % 256
    return f"{head}10={checksum:03d}{delim}"


def _assert_framing() -> None:
    """Check BodyLength and CheckSum against the published FIX 4.2 logon sample."""
    soh = "\x01"
    body = (
        f"35=A{soh}49=SERVER{soh}56=CLIENT{soh}34=177{soh}"
        f"52=20090107-18:15:16{soh}98=0{soh}108=30{soh}"
    )
    expected = f"8=FIX.4.2{soh}9=65{soh}{body}10=062{soh}"
    if _frame(body, soh, begin="FIX.4.2") != expected:
        raise RuntimeError("FIX framing self-check failed")


def _money(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def _timestamp(yyyymmdd: str, rng: random.Random) -> str:
    second = SESSION_OPEN + rng.randrange(SESSION_SECONDS)
    hour, rem = divmod(second, 3600)
    minute, sec = divmod(rem, 60)
    return f"{yyyymmdd}-{hour:02d}:{minute:02d}:{sec:02d}.{rng.randrange(1000):03d}"


def build_trade(seq: int, yyyymmdd: str, rng: random.Random) -> str:
    """One FIX 4.4 trade execution report, including the trailing newline."""
    symbol, ref_cents, exchange = UNIVERSE[rng.randrange(len(UNIVERSE))]
    jitter_bps = rng.randint(-150, 150)
    order_cents = max(1, ref_cents + (ref_cents * jitter_bps) // 10_000)
    last_cents = max(1, order_cents + rng.randint(-5, 5))

    order_qty = LOT_SIZES[rng.randrange(len(LOT_SIZES))]
    partial = rng.randrange(5) == 0 and order_qty > 100
    last_qty = order_qty // 2 if partial else order_qty
    leaves_qty = order_qty - last_qty
    ord_status = "1" if leaves_qty else "2"
    ord_type = "2" if rng.randrange(5) else "1"
    side = "1" if rng.randrange(2) == 0 else "2"
    transact_time = _timestamp(yyyymmdd, rng)
    price = _money(order_cents)
    last_px = _money(last_cents)
    account = f"ACCT{rng.randrange(1, 251):04d}"
    broker = BROKERS[rng.randrange(len(BROKERS))]
    order_id = f"OR{yyyymmdd}{seq:07d}"
    delim = FIELD_DELIM

    body = (
        f"35=8{delim}"
        f"49={SENDER}{delim}"
        f"56={broker}{delim}"
        f"34={seq}{delim}"
        f"52={transact_time}{delim}"
        f"1={account}{delim}"
        f"6={last_px}{delim}"
        f"11=CL{yyyymmdd}{seq:07d}{delim}"
        f"14={last_qty}{delim}"
        f"15=USD{delim}"
        f"17=EX{yyyymmdd}{seq:07d}{delim}"
        f"30={exchange}{delim}"
        f"31={last_px}{delim}"
        f"32={last_qty}{delim}"
        f"37={order_id}{delim}"
        f"38={order_qty}{delim}"
        f"39={ord_status}{delim}"
        f"40={ord_type}{delim}"
        f"44={price}{delim}"
        f"54={side}{delim}"
        f"55={symbol}{delim}"
        f"59=0{delim}"
        f"60={transact_time}{delim}"
        f"75={yyyymmdd}{delim}"
        f"150=F{delim}"
        f"151={leaves_qty}{delim}"
        f"167=CS{delim}"
        f"207={exchange}{delim}"
    )
    return _frame(body) + "\n"


def _defect_kind(seq: int, records: int) -> str | None:
    """Reject reason for this row, or None when the row should stay clean."""
    if seq <= 1 or seq >= records or records < REJECT_EVERY:
        return None
    if seq % REJECT_EVERY != 0:
        return None
    return DEFECTS[(seq // REJECT_EVERY) % len(DEFECTS)]


def _apply_defect(line: str, kind: str) -> str:
    """Break a valid FIX line in the way the cleaner quarantines."""
    if kind == "malformed_line":
        return line[:40].rstrip("\n") + "\n"
    patterns = {
        "invalid_side": (r"\|54=[12]\|", "|54=9|"),
        "invalid_transact_time": (r"\|60=[^|\n]+", "|60=NOT-A-TIME"),
        "unexpected_tag_layout": (r"\|55=[^|\n]+", "|55="),
    }
    try:
        pattern, replacement = patterns[kind]
    except KeyError as exc:
        raise ValueError(f"unknown defect {kind}") from exc
    broken, count = re.subn(pattern, replacement, line, count=1)
    if count != 1:
        raise RuntimeError(f"could not apply {kind}")
    return broken


def _check_line(line: str) -> None:
    raw = line.rstrip("\n")
    prefix = f"8=FIX.4.4{FIELD_DELIM}9="
    if not raw.startswith(prefix):
        raise ValueError("trade line is missing the FIX 4.4 header")
    body_len_text, _ = raw[len(prefix):].split(FIELD_DELIM, 1)
    body_len = int(body_len_text)
    marker = f"{FIELD_DELIM}10="
    checksum_at = raw.rfind(marker)
    body_at = len(prefix) + len(body_len_text) + 1
    body = raw[body_at:checksum_at + 1]
    if len(body) != body_len:
        raise ValueError(f"BodyLength {body_len} does not match {len(body)} bytes")
    payload = raw[: checksum_at + 1]
    stated = int(raw[checksum_at + len(marker): checksum_at + len(marker) + 3])
    actual = sum(payload.encode("ascii")) % 256
    if stated != actual:
        raise ValueError(f"CheckSum {stated:03d} does not match {actual:03d}")


def write_trades(path: str, trade_date: date, records: int, seed: int) -> None:
    yyyymmdd = trade_date.strftime("%Y%m%d")
    rng = random.Random(seed)
    written = 0
    rejected = 0
    reject_counts = {kind: 0 for kind in DEFECTS}
    with open(path, "w", encoding="ascii", newline="\n") as handle:
        batch: list[str] = []
        for seq in range(1, records + 1):
            line = build_trade(seq, yyyymmdd, rng)
            kind = _defect_kind(seq, records)
            if kind:
                line = _apply_defect(line, kind)
                rejected += 1
                reject_counts[kind] += 1
            batch.append(line)
            if len(batch) == 5_000:
                handle.writelines(batch)
                written += len(batch)
                batch.clear()
                if written % 100_000 == 0:
                    print(f"generated {written:,} trades")
        if batch:
            handle.writelines(batch)
            written += len(batch)
    if written != records:
        raise RuntimeError(f"wrote {written} trades, expected {records}")
    rate = rejected / records
    if records >= 10_000 and not (0.015 <= rate < 0.02):
        raise RuntimeError(f"reject rate {rate:.2%} is outside 1.5%–2%")
    breakdown = ", ".join(f"{kind}={reject_counts[kind]:,}" for kind in DEFECTS)
    print(f"injected {rejected:,} rejectable trades ({rate:.2%}): {breakdown}")


def _verify_file(path: str) -> None:
    with open(path, "rb") as handle:
        first = handle.readline()
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        handle.seek(max(0, size - 8192))
        tail = handle.read().splitlines()
    if not first or not tail:
        raise RuntimeError("trade file is empty")
    _check_line(first.decode("ascii"))
    _check_line(tail[-1].decode("ascii"))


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


def upload_trades(path: str, trade_date: date) -> str:
    key = f"trades/dt={trade_date.isoformat()}/{trade_date.isoformat()}_fix_trades.txt"
    client = _s3_client()
    _ensure_bucket(client, BUCKET)
    client.upload_file(
        path,
        BUCKET,
        key,
        ExtraArgs={"ContentType": "text/plain; charset=us-ascii"},
    )
    return f"s3://{BUCKET}/{key}"


def generate_and_upload(trade_date: date, records: int = DEFAULT_RECORDS, seed: int = 44) -> str:
    _assert_framing()
    fd, path = tempfile.mkstemp(prefix="fix_trades_", suffix=".txt")
    os.close(fd)
    try:
        print(f"writing {records:,} FIX 4.4 trades for {trade_date.isoformat()}")
        write_trades(path, trade_date, records, seed)
        _verify_file(path)
        uri = upload_trades(path, trade_date)
    finally:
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
