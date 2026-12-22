"""Load for the benchmark (bench/run.sh runs it inside the Compose network).

  steady   send trades at a few fixed rates and note Spark's batch times
  backlog  send a pile of trades at once, while run.sh has the Spark job stopped
  drain    the job is back: note the batch that works through the pile
  check    rebuild every candle from the trades that were sent and compare with Postgres

A trade is a pure function of its number, so nothing has to be kept to check it later.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone

sys.path.insert(0, "/scripts")

STATE = "/state/bench.json"
SYMBOLS = [f"S{i:02d}-USD" for i in range(20)]
RATES = [int(r) for r in os.getenv("RATES", "1000,5000,20000").split(",")]
SECONDS = int(os.getenv("SECONDS_PER_RATE", "60"))
BACKLOG = int(os.getenv("BACKLOG", "2000000"))
TRIGGER_MS = 5000


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="microseconds")


def trade(i: int, ts: float) -> tuple[str, str]:
    x = (i * 2654435761) & 0xFFFFFFFF
    symbol = SYMBOLS[(x >> 16) % len(SYMBOLS)]
    return symbol, json.dumps({
        "symbol": symbol, "price": 100 + (x >> 7) % 10_000 / 100, "size": ((x >> 3) % 100_000 + 1) / 1e6,
        "side": "buy" if x & 1 else "sell", "trade_id": i, "ts": iso(ts)})


def stage_trades(stage: dict):
    for k in range(stage["count"]):
        yield trade(stage["first_id"] + k, stage["start"] + k / stage["rate"])


def spark_metrics() -> dict:
    """{(metric, query): value} from the Spark job's /metrics, or {} while it is down."""
    try:
        text = urllib.request.urlopen("http://spark_job:8001/metrics", timeout=2).read().decode()
    except OSError:
        return {}
    return {(m[1], m[2]): float(m[3])
            for m in re.finditer(r'^tradepulse_spark_(\w+)\{query="(\w+)"\} (\S+)$', text, re.M)}


def last_batch(metrics: dict) -> tuple[int, int] | None:
    rows, ms = metrics.get(("num_input_rows", "candles")), metrics.get(("batch_duration_ms", "candles"))
    return None if rows is None or ms is None else (int(rows), int(ms))


class BatchWatch(threading.Thread):
    """Looks at the job's metrics five times a second and keeps every batch it reports."""

    def __init__(self):
        super().__init__(daemon=True)
        self.batches: list[tuple[int, int]] = []
        self.rows = 0.0                 # what the job says it has read, to check none was missed

    def run(self) -> None:
        while True:
            metrics = spark_metrics()
            batch, rows = last_batch(metrics), metrics.get(("rows_total", "candles"), 0.0)
            if batch and batch[0] and rows != self.rows:
                self.rows = rows
                self.batches.append(batch)
            time.sleep(0.2)

    def wait_until_read(self, trades: int, seconds: int) -> None:
        wait_for("the trades to be read", lambda: sum(n for n, _ in self.batches) >= trades, seconds)


def client():
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True, "linger.ms": 20,
                     "queue.buffering.max.messages": 500_000})


def put(producer, symbol: str, value: str) -> None:
    while True:
        try:
            producer.produce("trades.raw", key=symbol, value=value, on_delivery=delivered)
            return
        except BufferError:
            producer.poll(0.05)


def delivered(err, _msg) -> None:
    if err is not None:
        sys.exit(f"Kafka refused a trade: {err}")


def send(producer, stage: dict, on_time: bool) -> float:
    """Send a stage, on its clock or flat out. Returns the seconds taken."""
    began = time.time()
    for k, (symbol, value) in enumerate(stage_trades(stage)):
        put(producer, symbol, value)
        if k % 200 == 0:
            producer.poll(0)
            if on_time:
                ahead = stage["start"] + k / stage["rate"] - time.time()
                if ahead > 0:
                    time.sleep(ahead)
                elif ahead < -20:
                    sys.exit(f"the sender can't keep up with {stage['rate']:,} trades/s here")
    producer.flush(60)
    return time.time() - began


def load() -> dict:
    with open(STATE, encoding="utf-8") as f:
        return json.load(f)


def save(state: dict) -> None:
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(state, f)


def wait_for(what: str, ready, seconds: int = 180):
    for _ in range(seconds):
        if found := ready():
            return found
        time.sleep(1)
    sys.exit(f"gave up waiting for {what}")


def steady() -> None:
    producer = client()

    def reading() -> bool:
        # The job starts at the end of the topic, so nothing sent before it is up counts.
        put(producer, "WARM-UP", json.dumps({"symbol": "WARM-UP", "price": 1.0, "size": 1.0, "side": "buy",
                                             "trade_id": 1, "ts": iso(time.time())}))
        producer.flush(10)
        batch = last_batch(spark_metrics())
        return bool(batch and batch[0])

    wait_for("the Spark job to read its first trade", reading)
    time.sleep(12)                # let the job read the last of those
    stages, next_id = [], 1
    watch = BatchWatch()
    watch.start()
    time.sleep(1)
    for rate in RATES:
        stage = {"rate": rate, "count": rate * SECONDS, "first_id": next_id, "start": time.time()}
        next_id += stage["count"]
        watch.batches = []
        send(producer, stage, on_time=True)
        watch.wait_until_read(stage["count"], 60)
        stage["batches"] = watch.batches
        print(f"{rate:,} trades/s: batch times {[ms for _, ms in stage['batches']]} ms", flush=True)
        stages.append(stage)
    save({"stages": stages, "next_id": next_id})


def backlog() -> None:
    state = load()
    # A million trades per second of trade time: far slower to send than that, so none is in the future.
    stage = {"rate": 1_000_000, "count": BACKLOG, "first_id": state["next_id"], "start": time.time()}
    took = send(client(), stage, on_time=False)
    print(f"backlog of {BACKLOG:,} trades sent in {took:.0f}s", flush=True)
    state["stages"].append(stage)
    state["next_id"] += BACKLOG
    save(state)


def drain() -> None:
    state = load()
    watch = BatchWatch()
    watch.start()
    watch.wait_until_read(BACKLOG, 300)
    state["stages"][-1]["batches"] = watch.batches
    print(f"drained in batches of (trades, ms): {watch.batches}", flush=True)
    save(state)


def check() -> None:
    import psycopg2
    from recovery_check import WINDOW_S, compare, parse_candles, recompute

    state = load()
    producer = client()
    # Windows close when the newest trade is past them by the watermark, so send one from
    # a little ahead (the job refuses more than five minutes).
    for n in range(3):
        ahead = time.time() + 240
        put(producer, "WARM-UP", json.dumps({"symbol": "WARM-UP", "price": 1.0, "size": 1.0, "side": "buy",
                                             "trade_id": 2 + n, "ts": iso(ahead)}))
        producer.flush(10)
        time.sleep(6)
    first = int(state["stages"][0]["start"] // WINDOW_S) * WINDOW_S
    last = state["stages"][-1]
    end = int((last["start"] + last["count"] / last["rate"]) // WINDOW_S + 1) * WINDOW_S

    expected, stats = recompute(value for s in state["stages"] for _, value in stage_trades(s))
    db = psycopg2.connect(host="postgres", dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                          password=os.environ["POSTGRES_PASSWORD"])
    with db.cursor() as cur:
        def candles() -> dict:
            cur.execute("SELECT concat_ws('|', symbol, extract(epoch FROM window_start)::bigint, open, high, low, "
                        "close, volume) FROM candles WHERE symbol <> 'WARM-UP'")
            db.commit()
            return parse_candles(r[0] for r in cur.fetchall())

        for _ in range(24):       # the last windows close within a couple of triggers
            if not (problems := compare(expected, candles(), first, end)):
                break
            time.sleep(5)
    for p in problems[:10]:
        print(p)
    result = {"trades": stats["trades"], "candles": len(expected), "mismatches": len(problems),
              "seconds_per_rate": SECONDS, "backlog": BACKLOG, "trigger_ms": TRIGGER_MS,
              "stages": [{k: s[k] for k in ("rate", "count", "batches")} for s in state["stages"]]}
    print("RESULT " + json.dumps(result))
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    {"steady": steady, "backlog": backlog, "drain": drain, "check": check}[sys.argv[1]]()
