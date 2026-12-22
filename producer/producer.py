"""TradePulse producer: the bridge from Coinbase to Kafka.

Connects to Coinbase's public Exchange WebSocket feed, transforms each
`match` (trade) event into our own JSON schema, and republishes it to the
Kafka topic `trades.raw`. Survives disconnects via exponential backoff with
jitter, and shuts down cleanly on SIGINT/SIGTERM. Counts gaps and repeats in
Coinbase's per-product trade_id (gaps are detected, not backfilled), exports
Prometheus metrics, and writes each symbol's latest price to Postgres about once
a second for the dashboard's live ticker.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import random
import signal
import time
from collections import defaultdict
from datetime import datetime

import psycopg2
import websockets
from confluent_kafka import Producer
from prometheus_client import Counter, start_http_server
from psycopg2.extras import execute_values
from websockets.asyncio.client import connect

# --- Configuration (env-driven, with sensible local defaults) --------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "trades.raw")
COINBASE_WS_URL = os.getenv("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com")
PRODUCT_IDS = [
    p.strip()
    for p in os.getenv("PRODUCT_IDS", "BTC-USD,ETH-USD,SOL-USD").split(",")
    if p.strip()
]
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

# Liveness file: touched on connect and on every message received from the
# feed. The container HEALTHCHECK marks the producer unhealthy if this file
# goes stale (feed silent / disconnected). Coinbase's heartbeat channel emits
# ~1 msg/s per product, so a healthy connection refreshes this continuously
# even when a symbol isn't trading.
HEARTBEAT_FILE = os.getenv("HEARTBEAT_FILE", "/tmp/tradepulse_heartbeat")

# Reconnect backoff parameters.
BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 30.0

# How far ahead of our clock a trade may be dated.
MAX_CLOCK_SKEW_S = 300

# How often to emit a throughput line.
REPORT_INTERVAL_S = 10.0

# Prometheus metrics (scraped by Prometheus at producer:METRICS_PORT/metrics).
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))
TRADES_PUBLISHED = Counter(
    "tradepulse_trades_total", "Trades Kafka acknowledged", ["symbol"]
)
# Coinbase numbers each product's trades 1, 2, 3, ... so a jump in trade_id means
# trades were missed (e.g. while the socket was down) and a repeat means one was
# delivered twice (e.g. the last_match replay after a reconnect).
TRADE_GAPS = Counter(
    "tradepulse_trade_gaps_total",
    "Trades missing from the feed (trade_id jumped); detected, not backfilled", ["symbol"],
)
TRADE_DUPLICATES = Counter(
    "tradepulse_trade_duplicates_total",
    "Trades seen again (trade_id not above the last one); not published", ["symbol"],
)
# A trade lost here is not a feed gap (its trade_id did arrive), so the trades missing
# from the topic are gaps + delivery failures.
DELIVERY_FAILURES = Counter(
    "tradepulse_delivery_failures_total",
    "Trades received but lost because Kafka did not acknowledge them", ["symbol"],
)
MALFORMED = Counter(
    "tradepulse_malformed_messages_total", "Feed messages dropped as unreadable or out of contract"
)
# Export every symbol at 0 from the start. A series that first appears at 1 looks to
# Prometheus's increase() like no change, so the first loss would raise no alert.
for _counter in (TRADES_PUBLISHED, TRADE_GAPS, TRADE_DUPLICATES, DELIVERY_FAILURES):
    for _symbol in PRODUCT_IDS:
        _counter.labels(_symbol)

# Live-ticker: the latest price per symbol is written to the raw_trades table
# roughly once a second so the dashboard can show a live price between the
# 1-minute candle closes. This is a best-effort cache, not the source of truth
# (candles/alerts still flow through Kafka -> Spark -> Postgres).
RAW_TRADES_ENABLED = os.getenv("RAW_TRADES_ENABLED", "true").lower() == "true"
RAW_TRADES_FLUSH_S = float(os.getenv("RAW_TRADES_FLUSH_S", "1.0"))
RAW_TRADES_RETENTION_MIN = int(os.getenv("RAW_TRADES_RETENTION_MIN", "10"))
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "tradepulse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "tradepulse")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "change_me")

# symbol -> latest trade record; updated on every match, flushed periodically.
_latest_trades: dict[str, dict] = {}
_pg_conn = None

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)-7s %(message)s",
)
log = logging.getLogger("tradepulse.producer")


class ThroughputMeter:
    """Counts published trades per symbol and logs a rate line periodically."""

    def __init__(self) -> None:
        self._counts: dict[str, int] = defaultdict(int)
        self._window_start = time.monotonic()

    def record(self, symbol: str) -> None:
        self._counts[symbol] += 1

    def report(self) -> None:
        now = time.monotonic()
        elapsed = max(now - self._window_start, 1e-9)
        # Always show every configured symbol, even at 0/s, for liveness.
        parts = []
        total = 0
        for symbol in PRODUCT_IDS:
            count = self._counts.get(symbol, 0)
            total += count
            parts.append(f"{symbol}={count / elapsed:.2f}/s")
        log.info(
            "throughput (%.0fs window): %s | total=%.2f/s",
            elapsed,
            " ".join(parts),
            total / elapsed,
        )
        self._counts.clear()
        self._window_start = now


# The HEALTHCHECK only needs second-level freshness; rewriting the file on every
# message (hundreds per second in busy markets) is wasted syscalls on the loop.
HEARTBEAT_MIN_INTERVAL_S = 1.0
_last_heartbeat = 0.0


def touch_heartbeat(force: bool = False) -> None:
    """Refresh the liveness file's mtime for the container HEALTHCHECK."""
    global _last_heartbeat
    now = time.monotonic()
    if not force and now - _last_heartbeat < HEARTBEAT_MIN_INTERVAL_S:
        return
    _last_heartbeat = now
    try:
        with open(HEARTBEAT_FILE, "w") as f:
            f.write(str(time.time()))
    except OSError as exc:
        log.warning("could not update heartbeat file %s: %s", HEARTBEAT_FILE, exc)


def build_producer() -> Producer:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        # Idempotence guarantees no duplicate/reordered writes per partition;
        # librdkafka forces acks=all and bounded in-flight to make this safe.
        "enable.idempotence": True,
        "client.id": "tradepulse-producer",
        "linger.ms": 50,
    }
    log.info("creating Kafka producer -> %s (topic=%s)", KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)
    return Producer(conf)


class GapTracker:
    """Track the last trade_id per product to spot missed and repeated trades."""

    def __init__(self) -> None:
        self.last: dict[str, int] = {}

    def observe(self, product: str, trade_id) -> int | None:
        """Record a trade. Returns how many trade_ids were skipped since the last
        one (0 when it follows on, or for a product's first trade), or None when
        the id is not above the last one: a repeat that must not be published."""
        if not isinstance(trade_id, int) or isinstance(trade_id, bool):
            return 0
        last = self.last.get(product)
        if last is not None and trade_id <= last:
            return None
        self.last[product] = trade_id
        return 0 if last is None else trade_id - last - 1


_gaps = GapTracker()


def _on_delivery(err, msg) -> None:
    """Kafka's answer for one trade. librdkafka has already retried for
    delivery.timeout.ms (5 minutes) when it reports an error. The trade isn't sent
    again here: it would land behind newer trades and past Spark's watermark."""
    symbol = msg.key().decode("utf-8")
    if err is None:
        TRADES_PUBLISHED.labels(symbol).inc()
        return
    DELIVERY_FAILURES.labels(symbol).inc()
    log.error("trade lost, Kafka did not take it: %s (%.200s)", err, msg.value())


def publish_trade(producer: Producer, record: dict) -> None:
    """Publish one trade, keyed by symbol so per-symbol order is preserved."""
    payload = json.dumps(record).encode("utf-8")
    key = record["symbol"].encode("utf-8")
    while True:
        try:
            producer.produce(
                KAFKA_TOPIC, key=key, value=payload, on_delivery=_on_delivery
            )
            return
        except BufferError:
            # Local queue is full; serve callbacks to drain, then retry.
            producer.poll(0.5)


def transform_match(msg: dict) -> dict:
    """Map a Coinbase `match` message to our trades.raw schema.

    Enforces the schema's value constraints (price and size finite and > 0,
    side buy/sell) as well as presence, raising ValueError otherwise: a zero or
    NaN price would otherwise flow into the candle low and the alert % change.
    """
    price = float(msg["price"])
    size = float(msg["size"])
    side = msg["side"]
    if not (math.isfinite(price) and price > 0):
        raise ValueError(f"price must be finite and > 0, got {msg['price']!r}")
    if not (math.isfinite(size) and size > 0):
        raise ValueError(f"size must be finite and > 0, got {msg['size']!r}")
    if side not in ("buy", "sell"):
        raise ValueError(f"side must be buy or sell, got {side!r}")
    if msg["product_id"] not in PRODUCT_IDS:
        raise ValueError(f"not a product we asked for: {msg['product_id']!r}")
    # One absurd id would make every later trade look like a repeat, and be dropped.
    trade_id = msg["trade_id"]
    if type(trade_id) is not int or not 0 < trade_id < 2**53:
        raise ValueError(f"trade_id must be a positive integer, got {trade_id!r}")
    # One trade dated in the future would close the candles of every trade after it.
    age = time.time() - datetime.fromisoformat(msg["time"]).timestamp()
    if age < -MAX_CLOCK_SKEW_S:
        raise ValueError(f"time is {-age:.0f}s in the future")
    return {
        "symbol": msg["product_id"],
        "price": price,
        "size": size,
        "side": side,
        "trade_id": trade_id,
        "ts": msg["time"],  # already ISO 8601 from Coinbase
    }


def subscribe_message() -> str:
    return json.dumps(
        {
            "type": "subscribe",
            "product_ids": PRODUCT_IDS,
            "channels": ["matches", "heartbeat"],
        }
    )


async def sleep_or_stop(seconds: float, stop: asyncio.Event) -> None:
    """Sleep for `seconds`, but wake immediately if shutdown is requested."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


def handle_message(raw: str, producer: Producer, meter: ThroughputMeter) -> None:
    try:
        msg = json.loads(raw)
    except (ValueError, RecursionError):  # not JSON, not UTF-8, or nested absurdly deep
        MALFORMED.inc()
        log.warning("could not parse message: %.200s", raw)
        return
    if not isinstance(msg, dict):
        MALFORMED.inc()
        log.warning("message is not a JSON object: %.200s", raw)
        return

    msg_type = msg.get("type")

    if msg_type == "match":
        try:
            record = transform_match(msg)
        except (KeyError, TypeError, ValueError) as exc:  # TypeError: a null price or size
            MALFORMED.inc()
            log.warning("malformed match message (%s): %.200s", exc, raw)
            return
        symbol, trade_id = record["symbol"], record["trade_id"]
        missing = _gaps.observe(symbol, trade_id)
        if missing is None:
            TRADE_DUPLICATES.labels(symbol).inc()
            log.info("skipping repeated trade %s %s", symbol, trade_id)
            return
        if missing:
            TRADE_GAPS.labels(symbol).inc(missing)
            log.warning("%s: %d trade(s) missed before trade_id %s (not backfilled)",
                        symbol, missing, trade_id)
        publish_trade(producer, record)
        meter.record(record["symbol"])
        _latest_trades[record["symbol"]] = record
    elif msg_type == "heartbeat":
        log.debug("heartbeat %s seq=%s", msg.get("product_id"), msg.get("sequence"))
    elif msg_type == "subscriptions":
        log.info("subscription confirmed: %s", msg.get("channels"))
    elif msg_type == "error":
        # Log, do not crash. E.g. bad product_id or rate limiting.
        log.error("coinbase error: %s", msg.get("message"))
    else:
        # last_match, ticker, and anything else we didn't ask to act on.
        log.debug("ignoring message type=%s", msg_type)


async def consume(ws, producer: Producer, meter: ThroughputMeter, stop: asyncio.Event) -> None:
    """Read messages until shutdown is requested or the connection drops."""
    while not stop.is_set():
        try:
            # Bounded wait so we can re-check the stop flag even on a quiet feed.
            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
        except asyncio.TimeoutError:
            continue
        touch_heartbeat()  # any message = the connection is alive
        handle_message(raw, producer, meter)


async def stream_forever(producer: Producer, meter: ThroughputMeter, stop: asyncio.Event) -> None:
    attempt = 0
    while not stop.is_set():
        try:
            log.info("connecting to %s (attempt %d)", COINBASE_WS_URL, attempt + 1)
            async with connect(
                COINBASE_WS_URL,
                ping_interval=20,
                ping_timeout=20,
                max_queue=1024,
            ) as ws:
                log.info("connected; subscribing to %s", ", ".join(PRODUCT_IDS))
                attempt = 0  # reset backoff on a successful connection
                touch_heartbeat(force=True)
                await ws.send(subscribe_message())
                await consume(ws, producer, meter, stop)
        except asyncio.CancelledError:
            raise
        except (websockets.exceptions.WebSocketException, OSError) as exc:
            log.warning("disconnected: %s", exc)
        except Exception:  # noqa: BLE001 - never let the stream loop die
            log.exception("unexpected error in stream loop")

        if stop.is_set():
            break

        attempt += 1
        backoff = min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2 ** (attempt - 1))
        delay = random.uniform(0, backoff)  # full jitter
        log.info("reconnecting in %.2fs (attempt %d)", delay, attempt + 1)
        await sleep_or_stop(delay, stop)


async def poll_loop(producer: Producer, stop: asyncio.Event) -> None:
    """Service librdkafka delivery callbacks off the event loop."""
    while not stop.is_set():
        producer.poll(0)
        await asyncio.sleep(0.1)


async def report_loop(meter: ThroughputMeter, stop: asyncio.Event) -> None:
    while not stop.is_set():
        await sleep_or_stop(REPORT_INTERVAL_S, stop)
        if not stop.is_set():
            meter.report()


def _write_raw_trades(rows, cleanup: bool) -> None:
    """Blocking Postgres write (runs in an executor). Inserts the latest price
    per symbol and periodically trims old rows so the buffer stays small."""
    global _pg_conn
    try:
        if _pg_conn is None or _pg_conn.closed:
            _pg_conn = psycopg2.connect(
                host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB,
                user=POSTGRES_USER, password=POSTGRES_PASSWORD,
            )
        with _pg_conn:
            with _pg_conn.cursor() as cur:
                execute_values(
                    cur,
                    "INSERT INTO raw_trades (symbol, ts, price, size) VALUES %s",
                    rows,
                )
                if cleanup:
                    cur.execute(
                        "DELETE FROM raw_trades WHERE ts < now() - make_interval(mins => %s)",
                        (RAW_TRADES_RETENTION_MIN,),
                    )
    except Exception as exc:  # noqa: BLE001 - ticker write must not crash the producer
        log.warning("raw_trades write failed: %s", exc)
        try:
            if _pg_conn is not None:
                _pg_conn.close()
        except Exception:  # noqa: BLE001
            pass
        _pg_conn = None


def drain_latest_trades() -> list[tuple]:
    """Take the latest trade per symbol seen since the last drain, and reset.

    Re-sending a symbol's last trade every flush (when it hasn't traded again)
    just inserts the same trade over and over. Runs on the event loop thread,
    like handle_message, so the copy-and-clear can't interleave with an update.
    """
    rows = [
        (r["symbol"], r["ts"], r["price"], r["size"])
        for r in _latest_trades.values()
    ]
    _latest_trades.clear()
    return rows


async def raw_trades_loop(stop: asyncio.Event) -> None:
    """Flush the latest price per symbol to raw_trades ~once a second."""
    if not RAW_TRADES_ENABLED:
        return
    loop = asyncio.get_running_loop()
    flushes = 0
    while not stop.is_set():
        await sleep_or_stop(RAW_TRADES_FLUSH_S, stop)
        rows = drain_latest_trades()
        if not rows:
            continue
        flushes += 1
        cleanup = flushes % 60 == 0  # trim roughly once a minute
        await loop.run_in_executor(None, _write_raw_trades, rows, cleanup)


def install_signal_handlers(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            # Windows event loops don't support add_signal_handler. A plain
            # handler runs outside the loop's control, so hand the set() back
            # to the loop (asyncio.Event isn't safe to poke from elsewhere).
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))


async def main() -> None:
    log.info(
        "starting tradepulse producer | products=%s topic=%s",
        ",".join(PRODUCT_IDS),
        KAFKA_TOPIC,
    )
    stop = asyncio.Event()
    install_signal_handlers(stop)
    touch_heartbeat(force=True)  # seed the file so the HEALTHCHECK has something to read
    start_http_server(METRICS_PORT)  # expose /metrics for Prometheus

    producer = build_producer()
    meter = ThroughputMeter()

    poll_task = asyncio.create_task(poll_loop(producer, stop))
    report_task = asyncio.create_task(report_loop(meter, stop))
    raw_task = asyncio.create_task(raw_trades_loop(stop))
    try:
        await stream_forever(producer, meter, stop)
    finally:
        log.info("shutting down; flushing Kafka producer...")
        for task in (poll_task, report_task, raw_task):
            task.cancel()
        await asyncio.gather(poll_task, report_task, raw_task, return_exceptions=True)
        remaining = producer.flush(10.0)
        if remaining > 0:
            log.warning("%d message(s) still undelivered after flush", remaining)
        log.info("shutdown complete")


if __name__ == "__main__":
    asyncio.run(main())
