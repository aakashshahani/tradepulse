"""Unit tests for the malformed-record filter (valid_condition).

A row is valid only if every required field parsed to a non-null. This is the
filter that drops bad JSON / missing fields before aggregation.
"""

from datetime import datetime, timedelta

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming_job import valid_condition

PARSED_SCHEMA = StructType(
    [
        StructField("symbol", StringType()),
        StructField("price", DoubleType()),
        StructField("size", DoubleType()),
        StructField("side", StringType()),
        StructField("trade_id", LongType()),
        StructField("ts", TimestampType()),
    ]
)

TS = datetime(2026, 7, 1, 10, 12, 0)


def _rows(spark, rows):
    df = spark.createDataFrame(rows, schema=PARSED_SCHEMA)
    return df.filter(valid_condition())


def test_keeps_fully_populated_row(spark):
    rows = [("BTC-USD", 100.0, 1.0, "buy", 1, TS)]
    assert _rows(spark, rows).count() == 1


def test_drops_rows_with_any_null_required_field(spark):
    rows = [
        ("BTC-USD", 100.0, 1.0, "buy", 1, TS),      # valid
        (None, 100.0, 1.0, "buy", 2, TS),           # null symbol
        ("BTC-USD", None, 1.0, "buy", 3, TS),       # null price (bad JSON number)
        ("BTC-USD", 100.0, 1.0, "buy", 4, None),    # null ts (unparseable time)
    ]
    kept = _rows(spark, rows)
    assert kept.count() == 1
    assert kept.collect()[0]["trade_id"] == 1


def test_drops_rows_outside_the_schema_contract(spark):
    rows = [
        ("BTC-USD", 100.0, 1.0, "sell", 1, TS),          # valid
        ("BTC-USD", 0.0, 1.0, "buy", 2, TS),             # zero price
        ("BTC-USD", -5.0, 1.0, "buy", 3, TS),            # negative price
        ("BTC-USD", 100.0, 0.0, "buy", 4, TS),           # zero size
        ("BTC-USD", float("nan"), 1.0, "buy", 5, TS),    # NaN price
        ("BTC-USD", 100.0, 1.0, "hold", 6, TS),          # unknown side
        ("BTC-USD", 1e13, 1.0, "buy", 7, TS),            # overflows NUMERIC(20, 8)
        ("BTC-USD", 100.0, 1e23, "buy", 8, TS),          # overflows NUMERIC(30, 8)
        ("BTC-USD", float("inf"), 1.0, "buy", 9, TS),    # infinite price
        ("BTC-USD", 100.0, float("inf"), "buy", 10, TS), # infinite size
    ]
    kept = _rows(spark, rows)
    assert [r["trade_id"] for r in kept.collect()] == [1]


def test_malformed_split_is_the_exact_complement(spark):
    rows = [
        ("BTC-USD", 100.0, 1.0, "buy", 1, TS),
        ("BTC-USD", None, 1.0, "buy", 2, TS),
        ("BTC-USD", 0.0, 1.0, "buy", 3, TS),
        (None, None, None, None, 4, None),
    ]
    df = spark.createDataFrame(rows, schema=PARSED_SCHEMA)
    valid = df.filter(valid_condition()).count()
    malformed = df.filter(~valid_condition()).count()
    assert (valid, malformed) == (1, 3)


def test_a_trade_from_the_future_is_rejected(spark):
    """It would push the watermark years ahead and make every later trade late, for good."""
    now = datetime.now()
    rows = [
        ("BTC-USD", 100.0, 1.0, "buy", 1, now),
        ("BTC-USD", 100.0, 1.0, "buy", 2, now + timedelta(minutes=2)),  # a clock a little ahead
        ("BTC-USD", 100.0, 1.0, "buy", 3, now + timedelta(days=2)),
        ("BTC-USD", 100.0, 1.0, "buy", 4, datetime(2999, 1, 1)),  # Windows can't convert a date past 3000
        ("BTC\x00", 100.0, 1.0, "buy", 5, now),                         # Postgres can't store it
    ]
    assert sorted(r["trade_id"] for r in _rows(spark, rows).collect()) == [1, 2]
