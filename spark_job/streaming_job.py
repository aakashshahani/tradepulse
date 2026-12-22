"""TradePulse Spark job: trades in, candles and alerts out.

PySpark Structured Streaming job that reads trades from Kafka (`trades.raw`),
computes 1-minute OHLC candles per symbol, derives volatility alerts, and writes
both to Postgres. Malformed or out-of-contract trades go to the `trades.dlq` topic.

Design notes
------------
OHLC is computed as a windowed *aggregation* in the streaming query, not inside
foreachBatch. A 1-minute window spans many micro-batches, so aggregating raw
trades per micro-batch would fragment candles. Instead:

  open  = min_by(price, (ts, trade_id))   # price at the earliest trade
  close = max_by(price, (ts, trade_id))   # price at the latest trade
  high  = max(price)
  low   = min(price)
  volume= sum(size)

With withWatermark + append output mode, Spark emits each window's candle once,
after the watermark confirms it is final. foreachBatch is the Postgres sink
(Structured Streaming has none built in): psycopg2 inserts each batch's candles
and any alerts in one transaction with ON CONFLICT DO NOTHING, so a batch replayed
after a crash is a no-op. Processing is at-least-once; the sink makes it idempotent.
A second query dead-letters malformed records and counts them once per batch.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import timezone
from functools import reduce

import psycopg2
from prometheus_client import Counter, Gauge, start_http_server
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
)
log = logging.getLogger("tradepulse.spark")
# py4j logs every JVM gateway call at INFO (several a second), burying the job's own lines
logging.getLogger("py4j").setLevel(logging.WARNING)

# --- Configuration ---------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "trades.raw")
# Dead-letter topic: original payloads that fail parsing are republished here for
# inspection/replay instead of being silently dropped.
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "trades.dlq")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "tradepulse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "tradepulse")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "change_me")

CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/spark_checkpoints")
# Liveness file refreshed on every streaming-query progress event; the container
# HEALTHCHECK marks the job unhealthy if it goes stale (stream stalled/died).
HEARTBEAT_FILE = os.getenv("HEARTBEAT_FILE", "/tmp/spark_heartbeat")

# Prometheus metrics, exposed on the driver at spark_job:METRICS_PORT/metrics and
# fed from streaming-query progress events (see HeartbeatListener).
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))
BATCH_DURATION_MS = Gauge(
    "tradepulse_spark_batch_duration_ms", "Micro-batch trigger duration", ["query"]
)
PROCESSED_RATE = Gauge(
    "tradepulse_spark_processed_rows_per_sec", "Rows processed per second", ["query"]
)
INPUT_RATE = Gauge(
    "tradepulse_spark_input_rows_per_sec", "Rows arriving per second", ["query"]
)
NUM_INPUT_ROWS = Gauge(
    "tradepulse_spark_num_input_rows", "Rows in the last micro-batch", ["query"]
)
# Trades that arrived after the watermark had passed their window: Spark drops them
# from the aggregation, so this is the only trace they leave.
LATE_ROWS_DROPPED = Counter(
    "tradepulse_spark_late_rows_dropped_total",
    "Rows dropped because they arrived behind the watermark", ["query"],
)
# {query id -> name}, filled in once the queries start; read by the listener.
QUERY_NAMES: dict = {}
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "1 minute")

SPARK_PACKAGES = os.getenv(
    "SPARK_PACKAGES",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2",
)
SPARK_IVY_DIR = os.getenv("SPARK_IVY_DIR", "/opt/.ivy2")

# A finalized candle whose |open->close| move exceeds this percent raises an alert.
# NOTE: 0.3 is a demo-tuned default chosen so alerts fire often enough to be
# visible, not a value calibrated against real volatility distributions. Tune
# via ALERT_THRESHOLD_PCT for your data / demo conditions.
ALERT_THRESHOLD_PCT = float(os.getenv("ALERT_THRESHOLD_PCT", "0.3"))

# Explicit schema for the trades.raw JSON value. Mirrors
# schemas/trades.raw.schema.json. No schema inference.
TRADE_SCHEMA = StructType(
    [
        StructField("symbol", StringType()),
        StructField("price", DoubleType()),
        StructField("size", DoubleType()),
        StructField("side", StringType()),
        StructField("trade_id", LongType()),
        StructField("ts", StringType()),  # ISO 8601 string, parsed below
    ]
)

REQUIRED_FIELDS = ["symbol", "price", "size", "side", "trade_id", "ts"]


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("tradepulse-candles")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.jars.ivy", SPARK_IVY_DIR)
        # Candles/windows are computed in UTC to match the exchange timestamps.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        # the console progress bar is for terminals; in a container it garbles the log
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def touch_heartbeat() -> None:
    """Refresh the liveness file's mtime for the container HEALTHCHECK."""
    try:
        with open(HEARTBEAT_FILE, "w") as f:
            f.write(str(time.time()))
    except OSError as exc:
        log.warning("could not update heartbeat file %s: %s", HEARTBEAT_FILE, exc)


class HeartbeatListener(StreamingQueryListener):
    """Touch the heartbeat file on every micro-batch progress event and count the
    batch's late rows. The listener sees every completed batch, so each is counted
    exactly once (polling lastProgress can skip a batch when two finish between polls).
    """

    def __init__(self, names: dict | None = None):
        self.names = QUERY_NAMES if names is None else names

    def onQueryStarted(self, event):
        touch_heartbeat()

    def onQueryProgress(self, event):
        touch_heartbeat()
        try:
            progress = json.loads(event.progress.json)
            record_progress(self.names.get(str(event.progress.id), "query"), progress)
        except Exception as exc:  # noqa: BLE001 - metrics must never crash the job
            warn_once("late-row count", exc)

    def onQueryIdle(self, event):
        touch_heartbeat()

    def onQueryTerminated(self, event):
        pass


def _num(value) -> float:
    """Coerce a progress value to a float, treating None/NaN as 0."""
    try:
        f = float(value)
    except (TypeError, ValueError):
        return 0.0
    return 0.0 if f != f else f  # f != f is True only for NaN


def update_query_metrics(spark: SparkSession, names: dict) -> None:
    """Read each active query's lastProgress (a dict in PySpark) into the gauges.

    Queries are labelled via a {query id -> name} map rather than queryName,
    because naming the query triggers an NPE in the Kafka source's progress
    metrics on this Spark/connector version.
    """
    for query in spark.streams.active:
        p = query.lastProgress
        if not p:
            continue
        name = names.get(query.id, "query")
        NUM_INPUT_ROWS.labels(name).set(_num(p.get("numInputRows")))
        INPUT_RATE.labels(name).set(_num(p.get("inputRowsPerSecond")))
        PROCESSED_RATE.labels(name).set(_num(p.get("processedRowsPerSecond")))
        dur = (p.get("durationMs") or {}).get("triggerExecution")
        if dur is not None:
            BATCH_DURATION_MS.labels(name).set(_num(dur))


def record_progress(name: str, progress: dict) -> int:
    """Add one completed batch's watermark drops to the late-rows counter."""
    late = int(sum(_num(op.get("numRowsDroppedByWatermark"))
                   for op in progress.get("stateOperators") or []))
    if late:
        LATE_ROWS_DROPPED.labels(name).inc(late)
        log.warning("batch %s: %d trade(s) arrived behind the watermark",
                    progress.get("batchId"), late)
    return late


_warned: set = set()


def warn_once(what: str, exc: Exception) -> None:
    """Log a metrics failure once per distinct error instead of swallowing it."""
    key = (what, type(exc).__name__, str(exc))
    if key not in _warned:
        _warned.add(key)
        log.warning("%s failed (logged once): %r", what, exc)


def start_metrics_thread(spark: SparkSession, names: dict) -> None:
    def loop():
        while True:
            try:
                update_query_metrics(spark, names)
            except Exception as exc:  # noqa: BLE001 - metrics must never crash the job
                warn_once("metrics poll", exc)
            time.sleep(5)

    threading.Thread(target=loop, daemon=True).start()


# Largest values the Postgres columns hold (sql/init.sql): price NUMERIC(20, 8),
# volume NUMERIC(30, 8), alerts.pct_change NUMERIC(10, 4). A value past these makes
# the insert fail with "numeric field overflow"; since the checkpoint replays the same
# batch, one such trade would crash-loop the sink for every symbol.
PRICE_LIMIT = 1e12
SIZE_LIMIT = 1e22
PCT_CHANGE_LIMIT = 999999.9999


def valid_condition():
    """A row is valid only if every required field parsed to a non-null and the
    values honour schemas/trades.raw.schema.json: price and size > 0, side buy or
    sell. A zero/negative price would otherwise become a candle's low and skew the
    alert % change; such rows go to the DLQ with the rest of the malformed ones.
    Price and size must also fit the Postgres columns (finite and below
    PRICE_LIMIT / SIZE_LIMIT), or the insert would overflow.

    The null checks come first in the AND, so a null field makes the whole
    condition false (never SQL NULL) and ``~valid_condition()`` still selects it.
    """
    present = reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in REQUIRED_FIELDS])
    in_contract = (
        (F.col("price") > 0)
        & (F.col("size") > 0)
        & ~F.isnan("price")
        & ~F.isnan("size")
        & (F.col("price") < PRICE_LIMIT)
        & (F.col("size") < SIZE_LIMIT)
        & F.col("side").isin("buy", "sell")
        # The watermark follows the newest trade seen, so one dated years ahead would make
        # every later trade "late", for good: the watermark is checkpointed and never goes back.
        & (F.col("ts") < F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"))
        & ~F.col("symbol").contains("\x00")  # Postgres text can't hold one
    )
    return present & in_contract


def parse_trades(raw_df: DataFrame) -> DataFrame:
    """Kafka value -> typed trade columns (ts as timestamp). Bad JSON or bad
    fields surface as nulls, which the caller filters on."""
    return (
        raw_df.select(F.col("value").cast("string").alias("raw_json"))
        .withColumn("d", F.from_json("raw_json", TRADE_SCHEMA))
        .select("raw_json", "d.*")
        .withColumn("ts", F.to_timestamp("ts"))
    )


def aggregate_candles(
    trades_df: DataFrame,
    window_duration: str = WINDOW_DURATION,
    watermark_delay: str = WATERMARK_DELAY,
    streaming: bool = True,
) -> DataFrame:
    """Compute 1-minute OHLC candles per symbol.

    open/close are the prices of the earliest/latest trade in the window,
    ordered by (ts, trade_id) so ties are broken deterministically. high/low/
    volume are order-independent aggregates. Pure and batch-testable when
    streaming=False.
    """
    df = trades_df
    if streaming:
        df = df.withWatermark("ts", watermark_delay)

    order = F.struct("ts", "trade_id")
    return (
        df.groupBy(F.window("ts", window_duration), "symbol")
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("size").alias("volume"),
        )
        .select(
            F.col("symbol"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "open",
            "high",
            "low",
            "close",
            "volume",
        )
    )


def pct_change(open_price: float, close_price: float) -> float:
    """Percent change from open to close. 0.42 means +0.42%."""
    if not open_price:
        return 0.0
    return (close_price - open_price) / open_price * 100.0


def build_alert(
    symbol: str,
    window_start,
    window_end,
    open_price: float,
    close_price: float,
    threshold: float,
):
    """Return an alert dict if abs(pct_change) exceeds threshold, else None.

    Pure and batch-testable. ts is the window_end, price is the close. The stored
    pct_change is clamped to what NUMERIC(10, 4) holds (a 10,000x move in a minute
    would otherwise fail the insert); the message keeps the true figure.
    """
    pct = pct_change(open_price, close_price)
    if abs(pct) <= threshold:
        return None
    message = (
        f"{symbol} moved {pct:+.2f}% in the "
        f"{window_start:%H:%M}-{window_end:%H:%M} window"
    )
    return {
        "symbol": symbol,
        "ts": window_end,
        "price": close_price,
        "pct_change": max(-PCT_CHANGE_LIMIT, min(PCT_CHANGE_LIMIT, pct)),
        "message": message,
    }


def _pg_connect():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


# A Postgres restart or a dropped connection shouldn't kill the job: retry the write a
# few times with backoff. Safe because every write here is idempotent. Data errors
# (e.g. a value that doesn't fit a column) are not retried: they would fail again.
PG_ATTEMPTS = 3
PG_RETRY_DELAY_S = 2.0
_TRANSIENT = (psycopg2.OperationalError, psycopg2.InterfaceError)


def _retry(fn, what: str, batch_id: int):
    for attempt in range(1, PG_ATTEMPTS + 1):
        try:
            return fn()
        except _TRANSIENT as exc:
            if attempt == PG_ATTEMPTS:
                raise
            delay = PG_RETRY_DELAY_S * 2 ** (attempt - 1)
            log.warning("batch %s: %s failed (%s); retrying in %.0fs (%d/%d)",
                        batch_id, what, str(exc).strip(), delay, attempt, PG_ATTEMPTS - 1)
            time.sleep(delay)


def _utc(dt):
    """Spark hands back naive UTC datetimes; make them tz-aware for Postgres."""
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


CANDLE_INSERT = (
    "INSERT INTO candles "
    "(symbol, window_start, window_end, open, high, low, close, volume) "
    "VALUES %s ON CONFLICT (symbol, window_start) DO NOTHING"
)
# alerts.ts holds the window_end, so idempotency is keyed on (symbol, ts).
ALERT_INSERT = (
    "INSERT INTO alerts (symbol, ts, price, pct_change, message) "
    "VALUES %s ON CONFLICT (symbol, ts) DO NOTHING"
)


def make_sink(threshold: float):
    """foreachBatch sink: write finalized candles and derive volatility alerts.

    Both inserts use ON CONFLICT DO NOTHING, so a checkpoint-recovery replay of a
    batch is a safe no-op: no duplicate rows and no UPDATE.
    """

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return

        candles = [
            (
                r["symbol"],
                _utc(r["window_start"]),
                _utc(r["window_end"]),
                r["open"],
                r["high"],
                r["low"],
                r["close"],
                r["volume"],
            )
            for r in rows
        ]

        alerts = []
        for r in rows:
            alert = build_alert(
                r["symbol"],
                r["window_start"],
                r["window_end"],
                r["open"],
                r["close"],
                threshold,
            )
            if alert is not None:
                alerts.append(
                    (
                        alert["symbol"],
                        _utc(alert["ts"]),
                        alert["price"],
                        alert["pct_change"],
                        alert["message"],
                    )
                )

        def insert():
            conn = _pg_connect()
            try:
                with conn:
                    with conn.cursor() as cur:
                        execute_values(cur, CANDLE_INSERT, candles)
                        if alerts:
                            execute_values(cur, ALERT_INSERT, alerts)
            finally:
                conn.close()

        _retry(insert, "candle insert", batch_id)

        log.info(
            "batch %s: %d candle(s), %d alert(s)",
            batch_id,
            len(candles),
            len(alerts),
        )

    return _write


METRIC_UPSERT = (
    "INSERT INTO pipeline_metrics (metric, value, updated_at) "
    "VALUES ('malformed_dropped', %s, now()) "
    "ON CONFLICT (metric) DO UPDATE "
    "SET value = pipeline_metrics.value + EXCLUDED.value, updated_at = now()"
)
# A batch counts once: replaying it after a crash finds its id already recorded.
BATCH_CLAIM = (
    "INSERT INTO counted_batches (query, batch_id) VALUES (%s, %s) "
    "ON CONFLICT DO NOTHING RETURNING 1"
)
# Only the newest batches can be replayed, so older claims can go.
CLAIMS_KEPT = 1000
CLAIM_PRUNE = "DELETE FROM counted_batches WHERE query = %s AND batch_id < %s"
# Created here as well as in sql/init.sql, which only runs on an empty volume.
COUNTED_BATCHES_DDL = (
    "CREATE TABLE IF NOT EXISTS counted_batches ("
    "query TEXT NOT NULL, batch_id BIGINT NOT NULL, PRIMARY KEY (query, batch_id))"
)


def write_dlq(batch_df: DataFrame) -> None:
    """Publish a batch's original payloads to the dead-letter topic."""
    (
        batch_df.selectExpr("CAST(NULL AS STRING) AS key", "raw_json AS value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", DLQ_TOPIC)
        .save()
    )


def make_malformed_logger():
    """Count malformed records per batch: log them and add to the cumulative
    pipeline_metrics counter the dashboard reads. The counter is claimed per batch
    id in the same transaction, so a replayed batch isn't counted twice. (The DLQ
    write is at-least-once: a replay can republish a batch's records. If it fails
    the batch fails, so Spark retries it after a restart instead of committing a
    batch whose bad records were never dead-lettered.)"""

    def _log(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist()
        dropped = batch_df.count()
        if dropped == 0:
            batch_df.unpersist()
            return
        log.warning("batch %s: dropped %d malformed record(s)", batch_id, dropped)

        # Dead-letter the original payloads to trades.dlq for inspection/replay.
        try:
            write_dlq(batch_df)
        except Exception:
            log.error("batch %s: could not write to the DLQ; failing the batch", batch_id)
            batch_df.unpersist()
            raise

        def count():
            conn = _pg_connect()
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(COUNTED_BATCHES_DDL)
                        cur.execute(BATCH_CLAIM, ("malformed", batch_id))
                        if cur.fetchone():           # first time this batch is counted
                            cur.execute(METRIC_UPSERT, (dropped,))
                            cur.execute(CLAIM_PRUNE, ("malformed", batch_id - CLAIMS_KEPT))
            finally:
                conn.close()

        # A metrics-write failure must not take down the pipeline.
        try:
            _retry(count, "malformed counter", batch_id)
        except Exception as exc:  # noqa: BLE001
            log.warning("batch %s: could not update malformed metric: %s", batch_id, exc)

        batch_df.unpersist()

    return _log


def main() -> None:
    spark = build_spark()
    touch_heartbeat()  # seed the file so the HEALTHCHECK has something to read
    start_http_server(METRICS_PORT)  # expose /metrics for Prometheus
    spark.streams.addListener(HeartbeatListener())
    log.info("reading kafka %s topic=%s", KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    trades = parse_trades(raw)
    valid = trades.filter(valid_condition())
    malformed = trades.filter(~valid_condition())

    candles = aggregate_candles(valid, streaming=True)

    # Both queries run until termination; handles are tracked by spark.streams.
    # (No queryName: it triggers an NPE in the Kafka source progress metrics.)
    # A processing-time trigger keeps batches aligned with data arrival. The
    # default (as-fast-as-possible) trigger fires a flood of empty batches, which
    # trips an NPE in the Kafka connector's progress metrics on empty offsets.
    candle_query = (
        candles.writeStream.outputMode("append")
        .trigger(processingTime="5 seconds")
        .foreachBatch(make_sink(ALERT_THRESHOLD_PCT))
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "candles"))
        .start()
    )
    malformed_query = (
        malformed.writeStream.outputMode("append")
        .trigger(processingTime="5 seconds")
        .foreachBatch(make_malformed_logger())
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "malformed"))
        .start()
    )

    QUERY_NAMES.update({candle_query.id: "candles", malformed_query.id: "malformed"})
    start_metrics_thread(spark, QUERY_NAMES)
    log.info("streaming started; awaiting termination")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
