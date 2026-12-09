"""Check the candles in Postgres against a recomputation from the trades in Kafka.

scripts/demo_recovery.sh dumps the trades.raw topic and the candles table, then runs
this. It rebuilds every 1-minute candle from the raw trades the way the Spark job
does (same validity rules, open/close by (ts, trade_id), high/low, summed size) and
compares each one, for the windows from FROM to TO, with what Spark wrote.

It fails (exit 1) on any of:
  - a candle whose open/high/low/close/volume differs from the recomputation
  - a minute with at least one trade but no candle (a lost minute, including a
    missing tail for one symbol)
  - a candle for a minute with no trades in Kafka
  - a dump that stops before TO (the comparison would be vacuous)

A trade dropped by the watermark (late by more than the delay) also shows up as a
volume mismatch; the mismatching rows are printed so that case can be told apart.

Stdlib only, so it runs with the host's python3.

Usage:
  python3 scripts/recovery_check.py --trades trades.jsonl --candles candles.psv \
      --from <epoch seconds> --to <epoch seconds>

trades.jsonl: one trades.raw JSON value per line (kafka-console-consumer output).
candles.psv:  psql -tA output of
  SELECT symbol, extract(epoch FROM window_start)::bigint, open, high, low, close, volume
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal

WINDOW_S = 60
# Postgres stores NUMERIC(.., 8). Spark sums doubles in an unspecified order and the
# rounding to 8 dp can land one unit apart, so allow exactly that and no more.
QUANTUM = Decimal("0.00000001")
TOLERANCE = QUANTUM
FIELDS = ("open", "high", "low", "close", "volume")


def parse_ts(value: str) -> float:
    """ISO 8601 (Coinbase style, 'Z' suffix, up to nanoseconds) -> epoch seconds."""
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # datetime only takes microseconds: trim any longer fraction
    if "." in s:
        head, rest = s.split(".", 1)
        digits = ""
        while rest and rest[0].isdigit():
            digits, rest = digits + rest[0], rest[1:]
        s = f"{head}.{digits[:6].ljust(6, '0')}{rest}"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def parse_trade(line: str):
    """One Kafka value -> (symbol, ts, trade_id, price, size) or None if the Spark
    job would route it to the DLQ instead of a candle."""
    try:
        d = json.loads(line)
    except ValueError:
        return None
    if not isinstance(d, dict):
        return None
    symbol, price, size = d.get("symbol"), d.get("price"), d.get("size")
    side, trade_id, ts = d.get("side"), d.get("trade_id"), d.get("ts")
    if not isinstance(symbol, str) or not isinstance(ts, str):
        return None
    if not (_number(price) and _number(size) and price > 0 and size > 0):
        return None
    if side not in ("buy", "sell"):
        return None
    if not isinstance(trade_id, int) or isinstance(trade_id, bool):
        return None
    try:
        t = parse_ts(ts)
    except ValueError:
        return None
    return symbol, t, trade_id, Decimal(repr(float(price))), Decimal(repr(float(size)))


def recompute(lines):
    """Trades -> ({(symbol, window_start): candle dict}, stats dict)."""
    acc: dict = {}
    seen: set = set()
    stats = {"trades": 0, "invalid": 0, "duplicate_ids": 0, "max_ts": None}
    for line in lines:
        if not line.strip():
            continue
        tr = parse_trade(line)
        if tr is None:
            stats["invalid"] += 1
            continue
        symbol, t, trade_id, price, size = tr
        stats["trades"] += 1
        if (symbol, trade_id) in seen:
            # Spark has no dedup, so a repeated trade counts twice there too; report it.
            stats["duplicate_ids"] += 1
        seen.add((symbol, trade_id))
        if stats["max_ts"] is None or t > stats["max_ts"]:
            stats["max_ts"] = t
        key = (symbol, int(t // WINDOW_S) * WINDOW_S)
        order = (t, trade_id)
        c = acc.get(key)
        if c is None:
            acc[key] = {"first": order, "open": price, "last": order, "close": price,
                        "high": price, "low": price, "volume": size}
            continue
        if order < c["first"]:
            c["first"], c["open"] = order, price
        if order > c["last"]:
            c["last"], c["close"] = order, price
        c["high"] = max(c["high"], price)
        c["low"] = min(c["low"], price)
        c["volume"] += size
    candles = {k: {f: v[f].quantize(QUANTUM, rounding=ROUND_HALF_UP) for f in FIELDS}
               for k, v in acc.items()}
    return candles, stats


def parse_candles(lines):
    """psql -tA rows 'symbol|start|open|high|low|close|volume' -> {(symbol, start): dict}."""
    out = {}
    for line in lines:
        line = line.strip()
        if not line:
            continue
        symbol, start, *vals = line.split("|")
        out[(symbol, int(start))] = {f: Decimal(v) for f, v in zip(FIELDS, vals)}
    return out


def compare(expected, actual, start: int, end: int):
    """Compare windows with start <= window_start and window_start + 60 <= end.

    Returns a list of (kind, symbol, window_start, detail) problems."""
    def in_range(key):
        return start <= key[1] and key[1] + WINDOW_S <= end

    problems = []
    for key in sorted(k for k in expected if in_range(k)):
        exp, got = expected[key], actual.get(key)
        if got is None:
            problems.append(("missing", key[0], key[1], "minute has trades but no candle"))
            continue
        diffs = [f"{f} db={got[f]} kafka={exp[f]}" for f in FIELDS
                 if abs(got[f] - exp[f]) > TOLERANCE]
        if diffs:
            problems.append(("mismatch", key[0], key[1], "; ".join(diffs)))
    for key in sorted(k for k in actual if in_range(k) and k not in expected):
        problems.append(("unexpected", key[0], key[1], "candle for a minute with no trades"))
    return problems


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--trades", required=True)
    ap.add_argument("--candles", required=True)
    ap.add_argument("--from", dest="start", type=int, required=True)
    ap.add_argument("--to", dest="end", type=int, required=True)
    a = ap.parse_args(argv)

    with open(a.trades, encoding="utf-8") as f:
        expected, stats = recompute(f)
    with open(a.candles, encoding="utf-8") as f:
        actual = parse_candles(f)

    compared = sum(1 for k in expected if a.start <= k[1] and k[1] + WINDOW_S <= a.end)
    print(f"== Kafka dump: {stats['trades']} trades, {stats['invalid']} not candle-eligible, "
          f"{stats['duplicate_ids']} repeated trade_ids")
    if stats["max_ts"] is None or stats["max_ts"] < a.end:
        print("== FAIL: the Kafka dump stops before the last window checked; nothing proven")
        return 1
    if compared == 0:
        print("== FAIL: no windows in the checked range; nothing proven")
        return 1
    problems = compare(expected, actual, a.start, a.end)
    print(f"== Candles checked against Kafka: {compared} windows from "
          f"{datetime.fromtimestamp(a.start, timezone.utc):%H:%M} to "
          f"{datetime.fromtimestamp(a.end, timezone.utc):%H:%M} UTC")
    for kind, symbol, ws, detail in problems:
        print(f"   {kind:10s} {symbol} {datetime.fromtimestamp(ws, timezone.utc):%H:%M}  {detail}")
    print(f"== Mismatches: {len(problems)}   (expect 0)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
