"""Unit tests for the OHLC-picking logic (aggregate_candles).

Runs against a small static DataFrame in batch mode (streaming=False), no live
Kafka/stream needed.

    python -m pytest -q            # from the /spark_job directory
"""

import random
from datetime import datetime, timedelta

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming_job import aggregate_candles

TRADES_SCHEMA = StructType(
    [
        StructField("symbol", StringType()),
        StructField("ts", TimestampType()),
        StructField("price", DoubleType()),
        StructField("size", DoubleType()),
        StructField("trade_id", LongType()),
    ]
)


def _candles(spark, rows):
    df = spark.createDataFrame(rows, schema=TRADES_SCHEMA)
    out = aggregate_candles(df, streaming=False)
    # key candles by (symbol, window_start) for easy assertions
    return {
        (r["symbol"], r["window_start"]): r
        for r in out.collect()
    }


def test_ohlc_within_window(spark):
    rows = [
        # BTC-USD, window 10:12:00 - 10:13:00
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 5), 100.0, 1.0, 1),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 30), 110.0, 2.0, 2),  # high
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 45), 95.0, 1.0, 3),  # low
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 59), 105.0, 1.0, 4),  # last
    ]
    c = _candles(spark, rows)
    row = c[("BTC-USD", datetime(2026, 7, 1, 10, 12, 0))]
    assert row["open"] == 100.0
    assert row["high"] == 110.0
    assert row["low"] == 95.0
    assert row["close"] == 105.0
    assert row["volume"] == 5.0
    assert row["window_end"] == datetime(2026, 7, 1, 10, 13, 0)


def test_windows_and_symbols_are_separated(spark):
    rows = [
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 5), 100.0, 1.0, 1),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 59), 105.0, 1.0, 2),
        # next window for BTC
        ("BTC-USD", datetime(2026, 7, 1, 10, 13, 10), 106.0, 3.0, 3),
        # different symbol, same first window
        ("ETH-USD", datetime(2026, 7, 1, 10, 12, 20), 50.0, 3.0, 4),
        ("ETH-USD", datetime(2026, 7, 1, 10, 12, 40), 52.0, 1.0, 5),
    ]
    c = _candles(spark, rows)
    assert len(c) == 3

    btc1 = c[("BTC-USD", datetime(2026, 7, 1, 10, 12, 0))]
    assert (btc1["open"], btc1["close"], btc1["volume"]) == (100.0, 105.0, 2.0)

    btc2 = c[("BTC-USD", datetime(2026, 7, 1, 10, 13, 0))]
    assert (btc2["open"], btc2["close"], btc2["high"], btc2["low"]) == (
        106.0,
        106.0,
        106.0,
        106.0,
    )

    eth1 = c[("ETH-USD", datetime(2026, 7, 1, 10, 12, 0))]
    assert (eth1["open"], eth1["close"], eth1["volume"]) == (50.0, 52.0, 4.0)


def test_same_timestamp_tiebreak_by_trade_id(spark):
    # Two trades share the earliest ts; open must come from the lower trade_id,
    # close from the higher trade_id at the latest ts.
    rows = [
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 0), 100.0, 1.0, 11),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 0), 101.0, 1.0, 10),  # earlier id
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 30), 200.0, 1.0, 20),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 30), 199.0, 1.0, 21),  # later id
    ]
    c = _candles(spark, rows)
    row = c[("BTC-USD", datetime(2026, 7, 1, 10, 12, 0))]
    assert row["open"] == 101.0  # trade_id 10
    assert row["close"] == 199.0  # trade_id 21
    assert row["high"] == 200.0
    assert row["low"] == 100.0


def test_ts_decides_before_trade_id(spark):
    # trade_id order disagrees with time order: the open is the earliest trade by
    # time even though it has the highest id, and the close the latest by time.
    rows = [
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 5), 100.0, 1.0, 50),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 30), 110.0, 1.0, 40),
        ("BTC-USD", datetime(2026, 7, 1, 10, 12, 50), 90.0, 1.0, 30),
    ]
    row = _candles(spark, rows)[("BTC-USD", datetime(2026, 7, 1, 10, 12, 0))]
    assert (row["open"], row["close"]) == (100.0, 90.0)


def test_many_way_tie_picks_the_exact_trade_id(spark):
    # Five trades share the first and five the last timestamp, and neither winner
    # arrives first or last, so first-seen or last-seen tie-breaking would be wrong.
    t0, t1 = datetime(2026, 7, 1, 10, 12, 0), datetime(2026, 7, 1, 10, 12, 59)
    rows = [("BTC-USD", t0, 100.0 + i, 1.0, i) for i in (13, 11, 10, 14, 12)]
    rows += [("BTC-USD", t1, 200.0 + i, 1.0, i) for i in (23, 21, 25, 22, 24)]
    row = _candles(spark, rows)[("BTC-USD", t0)]
    assert row["open"] == 110.0   # trade_id 10
    assert row["close"] == 225.0  # trade_id 25


def test_shuffled_arrival_order_gives_the_same_candle(spark):
    base = datetime(2026, 7, 1, 10, 12, 0)
    rows = [("BTC-USD", base + timedelta(seconds=i), 100.0 + (i * 7) % 13, 0.5, 1000 + i)
            for i in range(60)]
    expected = _candles(spark, rows)[("BTC-USD", base)]
    assert (expected["open"], expected["close"]) == (100.0, 100.0 + (59 * 7) % 13)
    for seed in range(3):
        shuffled = rows[:]
        random.Random(seed).shuffle(shuffled)
        got = _candles(spark, shuffled)[("BTC-USD", base)]
        assert got.asDict() == expected.asDict()
