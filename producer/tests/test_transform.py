"""Unit tests for producer.transform_match.

Run from the /producer directory (so `producer` is importable):

    python -m unittest discover -t . -s tests -p 'test_*.py'
"""

import json
import unittest

from prometheus_client import REGISTRY

import producer
from producer import drain_latest_trades, transform_match

# A representative Coinbase `match` message (extra fields intentionally kept
# to prove they're ignored).
SAMPLE_MATCH = {
    "type": "match",
    "trade_id": 1047769595,
    "maker_order_id": "abc",
    "taker_order_id": "def",
    "side": "buy",
    "size": "0.01234567",
    "price": "58699.73",
    "product_id": "BTC-USD",
    "sequence": 123456789,
    "time": "2026-07-01T10:12:39.996920Z",
}


class TestTransformMatch(unittest.TestCase):
    def test_maps_all_fields(self):
        out = transform_match(SAMPLE_MATCH)
        self.assertEqual(
            out,
            {
                "symbol": "BTC-USD",
                "price": 58699.73,
                "size": 0.01234567,
                "side": "buy",
                "trade_id": 1047769595,
                "ts": "2026-07-01T10:12:39.996920Z",
            },
        )

    def test_price_and_size_are_floats(self):
        out = transform_match(SAMPLE_MATCH)
        self.assertIsInstance(out["price"], float)
        self.assertIsInstance(out["size"], float)

    def test_only_expected_keys(self):
        out = transform_match(SAMPLE_MATCH)
        self.assertEqual(
            set(out.keys()),
            {"symbol", "price", "size", "side", "trade_id", "ts"},
        )

    def test_tiny_size_scientific_notation(self):
        msg = {**SAMPLE_MATCH, "size": "8e-08"}
        self.assertEqual(transform_match(msg)["size"], 8e-08)

    def test_missing_field_raises_keyerror(self):
        msg = {k: v for k, v in SAMPLE_MATCH.items() if k != "price"}
        with self.assertRaises(KeyError):
            transform_match(msg)

    def test_non_numeric_price_raises_valueerror(self):
        msg = {**SAMPLE_MATCH, "price": "not-a-number"}
        with self.assertRaises(ValueError):
            transform_match(msg)

    def test_out_of_contract_values_raise_valueerror(self):
        for field, bad in (
            ("price", "0"), ("price", "-1.5"), ("price", "nan"), ("price", "inf"),
            ("size", "0"), ("size", "-0.1"), ("side", "hold"),
        ):
            with self.subTest(field=field, value=bad):
                with self.assertRaises(ValueError):
                    transform_match({**SAMPLE_MATCH, field: bad})


class TestDrainLatestTrades(unittest.TestCase):
    def setUp(self):
        producer._latest_trades.clear()

    def test_drains_once_then_empty_until_next_trade(self):
        rec = transform_match(SAMPLE_MATCH)
        producer._latest_trades[rec["symbol"]] = rec
        self.assertEqual(
            drain_latest_trades(),
            [("BTC-USD", "2026-07-01T10:12:39.996920Z", 58699.73, 0.01234567)],
        )
        # no new trade -> nothing to write (previously the same row repeated)
        self.assertEqual(drain_latest_trades(), [])



def _metric(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


class _FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append(json.loads(value))


class _FakeMeter:
    def record(self, symbol):
        pass


class TestGapTracker(unittest.TestCase):
    def test_counts_skipped_ids_and_flags_repeats(self):
        g = producer.GapTracker()
        self.assertEqual(g.observe("BTC-USD", 1), 0)   # first trade: nothing to compare
        self.assertEqual(g.observe("BTC-USD", 2), 0)
        self.assertEqual(g.observe("BTC-USD", 5), 2)   # 3 and 4 were missed
        self.assertIsNone(g.observe("BTC-USD", 5))     # repeat
        self.assertIsNone(g.observe("BTC-USD", 4))     # behind the last one
        self.assertEqual(g.observe("ETH-USD", 9), 0)   # products are independent

    def test_handle_message_counts_gaps_and_skips_repeats(self):
        producer._gaps = producer.GapTracker()
        fake = _FakeProducer()
        gaps = _metric("tradepulse_trade_gaps_total", symbol="SOL-USD")
        dups = _metric("tradepulse_trade_duplicates_total", symbol="SOL-USD")
        for trade_id in (1, 2, 5, 5):
            msg = {**SAMPLE_MATCH, "product_id": "SOL-USD", "trade_id": trade_id}
            producer.handle_message(json.dumps(msg), fake, _FakeMeter())
        self.assertEqual([t["trade_id"] for t in fake.sent], [1, 2, 5])
        self.assertEqual(_metric("tradepulse_trade_gaps_total", symbol="SOL-USD") - gaps, 2)
        self.assertEqual(_metric("tradepulse_trade_duplicates_total", symbol="SOL-USD") - dups, 1)


class TestDeliveryFailures(unittest.TestCase):
    def test_every_symbol_is_exported_before_anything_happens(self):
        # raw sample, not _metric: a missing series must fail here, not read as 0
        for name in ("trades", "trade_gaps", "trade_duplicates", "delivery_failures"):
            for symbol in producer.PRODUCT_IDS:
                with self.subTest(name=name, symbol=symbol):
                    self.assertIsNotNone(REGISTRY.get_sample_value(
                        f"tradepulse_{name}_total", {"symbol": symbol}))

    def test_failed_delivery_is_counted(self):
        msg = type("Msg", (), {"key": lambda self: b"BTC-USD", "value": lambda self: b"{}"})()
        lost = _metric("tradepulse_delivery_failures_total", symbol="BTC-USD")
        published = _metric("tradepulse_trades_total", symbol="BTC-USD")
        producer._on_delivery(None, msg)          # acknowledged
        producer._on_delivery("timed out", msg)   # lost
        self.assertEqual(_metric("tradepulse_delivery_failures_total", symbol="BTC-USD") - lost, 1)
        self.assertEqual(_metric("tradepulse_trades_total", symbol="BTC-USD") - published, 1)

    def test_a_queued_trade_is_not_counted_as_published(self):
        producer._gaps = producer.GapTracker()
        before = _metric("tradepulse_trades_total", symbol="BTC-USD")
        producer.handle_message(json.dumps(SAMPLE_MATCH), _FakeProducer(), _FakeMeter())
        self.assertEqual(_metric("tradepulse_trades_total", symbol="BTC-USD"), before)


class TestBadMessages(unittest.TestCase):
    """One bad message is dropped and counted; it must not raise, because an exception
    in the read loop drops the connection and every trade until it is back."""

    def test_bad_messages_are_dropped_and_counted(self):
        producer._gaps = producer.GapTracker()
        fake = _FakeProducer()
        bad = [
            "not json", "[1, 2]", "null", '"text"',
            json.dumps({**SAMPLE_MATCH, "price": None}),
            json.dumps({**SAMPLE_MATCH, "size": [1]}),
            json.dumps({**SAMPLE_MATCH, "price": "abc"}),
        ]
        before = _metric("tradepulse_malformed_messages_total")
        for raw in bad:
            with self.subTest(raw=raw[:40]):
                producer.handle_message(raw, fake, _FakeMeter())
        self.assertEqual(fake.sent, [])
        self.assertEqual(_metric("tradepulse_malformed_messages_total") - before, len(bad))



class TestHostileMessages(unittest.TestCase):
    """The feed loop survives anything, and one bad message can't spoil the ones after it."""

    def setUp(self):
        self.sent = []
        self.real = producer.publish_trade, producer._gaps
        producer.publish_trade = lambda _p, record: self.sent.append(record["trade_id"])
        producer._gaps = producer.GapTracker()

    def tearDown(self):
        producer.publish_trade, producer._gaps = self.real

    def feed(self, raw):
        producer.handle_message(raw, None, producer.ThroughputMeter())

    def test_bad_messages_are_dropped_and_good_ones_still_arrive(self):
        self.feed(json.dumps({**SAMPLE_MATCH, "trade_id": 10}))
        for bad in ({"product_id": ["BTC-USD"]}, {"product_id": None}, {"product_id": 5},
                    {"product_id": "FAKE-USD"}, {"product_id": "BTC\x00"}, {"trade_id": "12"},
                    {"trade_id": True}, {"trade_id": -1}, {"trade_id": 10**18}, {"side": ["buy"]},
                    {"time": None}, {"time": 5}, {"time": "x"}, {"time": "9999-01-01T00:00:00Z"}):
            with self.subTest(bad=bad):
                self.feed(json.dumps({**SAMPLE_MATCH, "trade_id": 11, **bad}))
        for raw in ("", "[" * 100_000, "5", b"\xff\xfe"):
            self.feed(raw)
        self.assertEqual(self.sent, [10])
        self.feed(json.dumps({**SAMPLE_MATCH, "trade_id": 11}))
        self.assertEqual(self.sent, [10, 11])


if __name__ == "__main__":
    unittest.main()
