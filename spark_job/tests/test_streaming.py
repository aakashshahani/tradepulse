"""aggregate_candles in streaming mode: the watermark, append output, late drops.

The other OHLC tests run in batch mode, where no watermark exists. This one runs
the real streaming plan with the job's default watermark over a file source, one
file per micro-batch, and checks:
  - a window's candle is not emitted while the watermark is still inside it,
  - it is emitted once a later trade pushes the watermark past the window end,
  - a trade for that window arriving after that is dropped, not added, and Spark
    reports it in numRowsDroppedByWatermark (what the late-rows metric counts).
"""

import json
import os
import sys

import pytest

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

def _write(directory, name, trades):
    with open(directory / name, "w", encoding="utf-8") as f:
        for symbol, ts, price, size, trade_id in trades:
            f.write(json.dumps({"symbol": symbol, "ts": ts, "price": price,
                                "size": size, "trade_id": trade_id}) + "\n")


# A streaming query needs Hadoop's local file system, which on Windows needs
# winutils/hadoop.dll. CI (Linux) always runs it.
@pytest.mark.skipif(sys.platform == "win32" and not os.environ.get("HADOOP_HOME"),
                    reason="streaming file I/O needs winutils on Windows")
def test_watermark_emits_once_and_drops_late_trades(spark, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    # batch 1: three trades inside 10:12-10:13
    _write(src, "1.json", [
        ("BTC-USD", "2026-07-01T10:12:05", 100.0, 1.0, 1),
        ("BTC-USD", "2026-07-01T10:12:30", 110.0, 2.0, 2),
        ("BTC-USD", "2026-07-01T10:12:50", 105.0, 1.0, 3),
    ])
    trades = (
        spark.readStream.schema(TRADES_SCHEMA).option("maxFilesPerTrigger", 1)
        .json(str(src))
    )
    query = (
        aggregate_candles(trades)  # streaming=True, default watermark
        .writeStream.outputMode("append").format("memory")
        .queryName("candles_under_test")
        .option("checkpointLocation", str(tmp_path / "chk"))
        .start()
    )
    try:
        def emitted():
            # window_start as a string in the session time zone (UTC): collect() would
            # turn it into the machine's local time
            return spark.sql(
                "SELECT symbol, CAST(window_start AS STRING) AS window_start,"
                " open, high, low, close, volume FROM candles_under_test"
            ).collect()

        query.processAllAvailable()
        assert emitted() == [], "a window was emitted before the watermark passed it"

        # batch 2: a trade at 10:14:30 moves the watermark to 10:13:30 (> 10:13:00)
        _write(src, "2.json", [("BTC-USD", "2026-07-01T10:14:30", 120.0, 1.0, 4)])
        query.processAllAvailable()
        # batch 3: a trade for the closed 10:12 window, now behind the watermark
        _write(src, "3.json", [("BTC-USD", "2026-07-01T10:12:40", 1.0, 50.0, 5)])
        query.processAllAvailable()

        rows = emitted()
        assert len(rows) == 1, rows
        c = rows[0]
        assert (c["symbol"], c["window_start"]) == ("BTC-USD", "2026-07-01 10:12:00")
        assert (c["open"], c["high"], c["low"], c["close"], c["volume"]) == (
            100.0, 110.0, 100.0, 105.0, 4.0,
        )  # the late 50.0-size trade at 1.0 is not in it
        dropped = sum(
            op.get("numRowsDroppedByWatermark", 0)
            for p in query.recentProgress for op in p.get("stateOperators", [])
        )
        assert dropped >= 1
    finally:
        query.stop()
