"""Unit tests for scripts/recovery_check.py on synthetic trades and candles.

Run: python -m unittest discover -s scripts/tests
"""

import json
import os
import sys
import tempfile
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import recovery_check as rc  # noqa: E402

T0 = 1_765_000_020  # a minute boundary (divisible by 60)


def trade(symbol, sec, trade_id, price, size, side="buy"):
    from datetime import datetime, timezone

    ts = datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
    return json.dumps({"symbol": symbol, "price": price, "size": size, "side": side,
                       "trade_id": trade_id, "ts": ts})


# Two BTC minutes and one ETH minute, plus trades after the checked range.
TRADES = [
    trade("BTC-USD", T0 + 10, 3, 100.0, 0.5),
    trade("BTC-USD", T0 + 5, 2, 101.0, 0.25),     # earliest by ts: the open
    trade("BTC-USD", T0 + 50, 5, 99.0, 0.125),    # latest by ts: the close
    trade("BTC-USD", T0 + 50, 4, 98.0, 0.125),    # same ts, lower id: not the close
    trade("BTC-USD", T0 + 70, 6, 102.0, 1.0),
    trade("ETH-USD", T0 + 30, 9, 3000.0, 0.1),
    trade("BTC-USD", T0 + 200, 7, 103.0, 1.0),    # pushes the dump past the end
]
# What the Spark job would write for the same trades.
CANDLES = [
    f"BTC-USD|{T0}|101.00000000|101.00000000|98.00000000|99.00000000|1.00000000",
    f"BTC-USD|{T0 + 60}|102.00000000|102.00000000|102.00000000|102.00000000|1.00000000",
    f"ETH-USD|{T0}|3000.00000000|3000.00000000|3000.00000000|3000.00000000|0.10000000",
]
START, END = T0, T0 + 120


def run(trades, candles):
    expected, _ = rc.recompute(trades)
    return rc.compare(expected, rc.parse_candles(candles), START, END)


class RecomputeTest(unittest.TestCase):
    def test_ohlc_uses_ts_then_trade_id(self):
        expected, stats = rc.recompute(TRADES)
        c = expected[("BTC-USD", T0)]
        self.assertEqual(c["open"], Decimal("101"))
        self.assertEqual(c["close"], Decimal("99"))
        self.assertEqual((c["high"], c["low"]), (Decimal("101"), Decimal("98")))
        self.assertEqual(c["volume"], Decimal("1.00000000"))
        self.assertEqual(stats["trades"], 7)

    def test_invalid_rows_are_skipped_like_the_dlq(self):
        bad = ['{"oops"', json.dumps({"symbol": "BTC-USD", "price": 0, "size": 1, "side": "buy",
                                      "trade_id": 1, "ts": "2026-01-01T00:00:00Z"}),
               json.dumps({"symbol": "BTC-USD", "price": 1, "size": 1, "side": "hold",
                           "trade_id": 1, "ts": "2026-01-01T00:00:00Z"})]
        expected, stats = rc.recompute(bad)
        self.assertEqual(expected, {})
        self.assertEqual(stats["invalid"], 3)

    def test_repeated_trade_id_is_reported(self):
        _, stats = rc.recompute(TRADES + [TRADES[0]])
        self.assertEqual(stats["duplicate_ids"], 1)

    def test_nanosecond_timestamps_parse(self):
        self.assertAlmostEqual(rc.parse_ts("2026-12-06T12:00:01.123456789Z") % 60, 1.123456, 5)


class CompareTest(unittest.TestCase):
    def test_matching_candles_pass(self):
        self.assertEqual(run(TRADES, CANDLES), [])

    def test_tampered_volume_fails(self):
        # The acceptance case: UPDATE candles SET volume = volume + 1 must be caught.
        tampered = [CANDLES[0].replace("|1.00000000", "|2.00000000")] + CANDLES[1:]
        problems = run(TRADES, tampered)
        self.assertEqual([p[0] for p in problems], ["mismatch"])
        self.assertIn("volume", problems[0][3])

    def test_one_missed_trade_fails(self):
        # A candle written without the 0.125 trade (e.g. lost state on restart).
        partial = [CANDLES[0].replace("|1.00000000", "|0.87500000")] + CANDLES[1:]
        self.assertEqual([p[0] for p in run(TRADES, partial)], ["mismatch"])

    def test_one_unit_rounding_difference_passes(self):
        nudged = [CANDLES[0].replace("|1.00000000", "|1.00000001")] + CANDLES[1:]
        self.assertEqual(run(TRADES, nudged), [])

    def test_missing_minute_fails_even_at_the_tail(self):
        problems = run(TRADES, CANDLES[:1] + CANDLES[2:])
        self.assertEqual([(p[0], p[1], p[2]) for p in problems],
                         [("missing", "BTC-USD", T0 + 60)])

    def test_minute_without_trades_is_not_a_gap(self):
        # SOL never traded: no candle is expected and none is required.
        self.assertEqual(run(TRADES, CANDLES), [])

    def test_unexpected_candle_fails(self):
        extra = CANDLES + [f"SOL-USD|{T0}|1|1|1|1|1"]
        self.assertEqual([p[0] for p in run(TRADES, extra)], ["unexpected"])

    def test_windows_outside_range_are_ignored(self):
        self.assertEqual(run(TRADES + [trade("BTC-USD", T0 - 30, 1, 5.0, 9.0)], CANDLES), [])


class MainTest(unittest.TestCase):
    def _main(self, trades, candles, end=END):
        with tempfile.TemporaryDirectory() as d:
            tp, cp = os.path.join(d, "t.jsonl"), os.path.join(d, "c.psv")
            with open(tp, "w", encoding="utf-8") as f:
                f.write("\n".join(trades) + "\n")
            with open(cp, "w", encoding="utf-8") as f:
                f.write("\n".join(candles) + "\n")
            return rc.main(["--trades", tp, "--candles", cp,
                            "--from", str(START), "--to", str(end)])

    def test_exit_codes(self):
        self.assertEqual(self._main(TRADES, CANDLES), 0)
        tampered = [CANDLES[0].replace("|1.00000000", "|2.00000000")] + CANDLES[1:]
        self.assertEqual(self._main(TRADES, tampered), 1)

    def test_dump_that_stops_early_fails(self):
        self.assertEqual(self._main(TRADES[:-1], CANDLES), 1)

    def test_empty_range_fails(self):
        self.assertEqual(self._main(TRADES, CANDLES, end=START), 1)


if __name__ == "__main__":
    unittest.main()
