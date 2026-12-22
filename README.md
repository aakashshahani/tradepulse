<p align="center">
  <img src="assets/banner.svg" alt="TradePulse" width="100%">
</p>

# TradePulse

[![CI](https://github.com/aakashshahani/tradepulse/actions/workflows/ci.yml/badge.svg)](https://github.com/aakashshahani/tradepulse/actions/workflows/ci.yml)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/aakashshahani/tradepulse)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**[Watch it run: tradepulse-live.vercel.app](https://tradepulse-live.vercel.app)**. The page connects to Coinbase's live trade feed and runs this pipeline's candle logic in your browser (event-time windows, a watermark, late trades dropped and counted), then checks each finished candle against Coinbase's own.

TradePulse is a real-time streaming data pipeline for crypto market data. It
bridges Coinbase's public trade feed into Kafka, aggregates trades into
1-minute OHLC candles and volatility alerts with Spark Structured Streaming,
persists them to Postgres, and serves a live Streamlit dashboard. The whole
stack runs from a single `docker compose up`.

<p align="center">
  <img src="assets/dashboard.gif" alt="TradePulse dashboard" width="100%">
</p>

## In plain English

Every few milliseconds someone buys or sells bitcoin on Coinbase, and Coinbase broadcasts each trade publicly. TradePulse listens to that stream for three coins, queues every trade in Kafka (a durable log other programs can read at their own pace), and has Spark turn the trades into one-minute summaries ("candles": the first, highest, lowest and last price, and the volume), flagging any minute where the price moved more than 0.3% from its open to its close. The results land in Postgres and on a live dashboard. The interesting part is doing that correctly while trades arrive late and out of order and any piece after Kafka can crash: no minute counted twice, and no trade that reached Kafka left out. Trades missed while the Coinbase connection itself is down can't be recovered from the live feed; the producer spots them (Coinbase numbers each trade) and counts them, but doesn't backfill them.

## Architecture

```mermaid
flowchart LR
    CB[Coinbase Exchange WS] -->|matches + heartbeat| P[producer<br/>async bridge]
    P -->|JSON, keyed by symbol| K[(Kafka<br/>trades.raw · 6 partitions)]
    K --> S[spark_job<br/>Structured Streaming]
    S -->|1-min OHLC candles| PG[(Postgres)]
    S -->|volatility alerts| PG
    PG --> D[dashboard<br/>Streamlit + Plotly]
```

- **producer** subscribes to Coinbase's `matches` and `heartbeat` channels and
  republishes each trade to `trades.raw`, keyed by symbol (per-symbol ordering),
  with an idempotent Kafka producer. Reconnects with exponential backoff.
- **spark_job** parses `trades.raw` against an explicit schema, drops malformed
  records, and computes per-symbol 1-minute candles with a watermark. Finalized
  candles are written to `candles`; candles whose move exceeds a threshold also
  write to `alerts`.
- **dashboard** reads `candles`, `alerts`, a live-price cache (`raw_trades`), and
  a metrics table (read-only) and renders live charts, KPIs (with a live
  per-symbol price fresher than the candle close), and an alerts feed,
  auto-refreshing every 10s.

## Quick start

From a clean clone:

```bash
git clone https://github.com/aakashshahani/tradepulse
cd tradepulse
cp .env.example .env
docker compose up -d --build
```

Then open the dashboard at **http://localhost:8501**. Every port is published on 127.0.0.1 only. If a local Postgres already uses 5432, set `POSTGRES_HOST_PORT` in `.env`. The first 1-minute candles
land about two minutes after startup (window length plus watermark); until then
the dashboard shows a clear "waiting for data" state.

No local Docker? Click **Open in GitHub Codespaces** above to build and run the
whole stack in the cloud, with the dashboard port forwarded automatically.

A longer walkthrough of the architecture and the design tradeoffs is in
[docs/architecture.md](docs/architecture.md).

## Services

| Service      | Image                | Purpose                                                        |
|--------------|----------------------|----------------------------------------------------------------|
| `kafka`      | `apache/kafka:4.3.1` | Single-node KRaft broker (broker + controller, no ZooKeeper).  |
| `kafka-init` | `apache/kafka:4.3.1` | One-shot: creates `trades.raw` with 6 partitions, then exits.  |
| `postgres`   | `postgres:18.7`      | Pipeline schema, persistent named volume.                      |
| `producer`   | built locally        | Coinbase Exchange WS to `trades.raw`.                          |
| `spark_job`  | built locally        | Structured Streaming: `trades.raw` to candles + alerts.        |
| `dashboard`  | built locally        | Read-only Streamlit + Plotly UI on `http://localhost:8501`.    |
| `prometheus` / `grafana` / `kafka-exporter` | pinned | Metrics scraping + dashboards on `http://localhost:3000`.      |

## Project layout

```
tradepulse/
├── docker-compose.yml
├── .env.example
├── assets/                 # banner, dashboard media
├── sql/init.sql            # schema, loaded on first Postgres startup
├── schemas/                # JSON Schema contract for trades.raw
├── producer/               # Coinbase to Kafka bridge (+ tests)
├── spark_job/              # Spark candle + alert job (+ tests)
├── dashboard/              # Streamlit dashboard
├── monitoring/             # Prometheus scrape config and alert rules, Grafana dashboard
├── scripts/                # crash-recovery demo and its Kafka comparison (+ tests)
├── bench/                  # load benchmark: batch times, backlog, every candle checked
├── site/                   # the browser version on the live site (+ node tests)
├── docs/architecture.md    # the design decisions in more depth
└── .github/workflows/ci.yml
```

## Design decisions

- **KRaft over ZooKeeper.** Kafka 4.x runs KRaft natively, so one process is
  both broker and controller. There is no separate ZooKeeper ensemble to run,
  secure, and monitor, which is fewer moving parts for a single-node stack (and
  ZooKeeper is removed in Kafka 4 anyway).
- **confluent-kafka over kafka-python.** confluent-kafka wraps librdkafka (C),
  giving higher throughput and first-class idempotent-producer support
  (`enable.idempotence`). kafka-python is pure Python, slower, and has lagged on
  newer broker features.
- **psycopg2 over Spark's JDBC writer for the sink.** Spark's built-in JDBC
  writer only emits plain `INSERT`; it cannot express `ON CONFLICT`. The sink
  needs an idempotent duplicate-skip on checkpoint replay, so it uses
  `foreachBatch` + `psycopg2` `execute_values` with `ON CONFLICT DO NOTHING`. A
  bonus is that a candle and its derived alert commit in one transaction.
- **Watermark + append instead of upsert.** With a 1-minute watermark and
  `append` output mode, Spark emits each window's candle once, after the
  window is final under the watermark. That keeps the write a plain `INSERT` with no
  read-modify-write upsert and no last-writer-wins races. The `ON CONFLICT DO
  NOTHING` covers only the rare crash-between-write-and-checkpoint replay.
  Processing is at-least-once (a batch can run twice after a crash) and the sink
  is idempotent, so the table ends up the same as if it ran once.
- **Why a one-minute watermark.** I measured how late trades actually arrive: in
  a 100-second sample of 9,803 trades, the p99 gap between a trade's timestamp and
  its arrival was 172 ms, the p99 out-of-order distance was 10 ms, and nothing
  would have been dropped. A minute is far more than that needs. I kept it anyway
  because the rare cases are the ones that matter: a stalled socket, a burst of
  trades after the producer reconnects, or one quiet symbol whose window can only
  close when another symbol's trades push the watermark forward. The cost is that
  a candle lands about a minute after its window ends. It's an env var
  (`WATERMARK_DELAY`) if you want it tighter.
- **Kafka keeps its log on a volume.** Spark's checkpoint records how far it read in each partition, so the log it points into has to survive restarts too. With the log inside the container, `docker compose down` and `up` recreated the topic from offset 0 and Spark refused to run (see "Things that went wrong"). `down -v` wipes both together. The log keeps 3 days or 1 GB per partition, whichever comes first, and that is also the longest Spark can be down and still catch up.
- **Partition pre-creation.** `trades.raw` is created with 6 partitions by a
  one-shot `kafka-init` service instead of relying on auto-creation (which makes
  one partition). Keying by symbol preserves per-symbol ordering regardless, and
  6 partitions leaves headroom for consumer parallelism.

## Scaling considerations

- **Partition count and consumer parallelism.** A partition is Kafka's unit of
  parallelism: within a consumer group, at most one consumer reads a given
  partition. 6 partitions means up to 6 parallel readers for `trades.raw`. With
  3 symbols keyed today only 3 partitions carry data, but the headroom is there
  for more symbols or scaling out. Raising parallelism means raising partitions
  (and repartitioning existing data if ordering must be preserved).
- **local[*] to a real cluster.** The Spark job runs `master("local[*]")`
  in-process. Moving to a cluster means pointing `master` at a standalone / YARN
  / Kubernetes master, shipping the job and its Kafka connector (via `--packages`
  or a bundled jar), sizing executors, and moving the checkpoint to shared
  storage (HDFS/S3). The job logic does not change, only submission and config.
- **Extended Coinbase disconnect.** The producer reconnects with jittered
  exponential backoff (capped at 30s), so short outages self-heal. During a long
  outage no trades flow, so no candles are produced; the dashboard's health card
  moves to Lagging then Stale. When the feed returns, the producer resumes and
  Spark continues from its checkpoint. Nothing is fabricated for the gap: candles
  simply do not exist for those minutes, and the chart breaks the MA/VWAP lines
  across the gap rather than interpolating.

## Observability

- **Healthchecks** on the five pipeline services: producer and spark_job use a
  heartbeat file (refreshed at most once a second while feed messages arrive / on
  each streaming-progress event) checked by a Docker `HEALTHCHECK`; the dashboard
  checks Streamlit's health endpoint; postgres uses `pg_isready`; kafka uses the
  broker API. The monitoring containers and the one-shot `kafka-init` have none.
- **Throughput logging** in the producer: per-symbol trades/sec roughly every
  10s, so liveness is visible without a consumer.
- **Malformed-record handling.** Records that fail parsing or break the schema's
  value rules (non-positive price or size, unknown side) are counted per batch,
  accumulated in a `pipeline_metrics` table (surfaced on the dashboard), and
  republished with their original payload to a `trades.dlq` dead-letter topic for
  inspection or replay, rather than being silently dropped.
- The alerts panel shows the **actual configured threshold**, and the chart's
  MA/VWAP overlays are null across data gaps rather than interpolating, so the UI
  never implies data it does not have.

### Metrics (Prometheus + Grafana)

<p align="center">
  <img src="assets/grafana.png" alt="TradePulse Grafana dashboard" width="100%">
</p>

Prometheus scrapes three targets: the producer (`/metrics`, trades/sec per
symbol), the Spark driver (`/metrics`, per-query processing rate and micro-batch
duration from streaming progress), and a `kafka-exporter` (topic offsets). A
provisioned Grafana dashboard visualizes them at **http://localhost:3000**
(anonymous viewer enabled, so no login) and Prometheus is at
**http://localhost:9090**.

Five alert rules (`monitoring/alerts.yml`) watch for a service that is down, no trades
reaching Kafka, trades lost because Kafka did not acknowledge them, trades missing from
the feed, and Spark batches taking longer than their 5 second trigger. They show on
Prometheus's Alerts page; there is no Alertmanager, so nothing sends a message. CI runs
`promtool` tests that check each one fires, and that a healthy pipeline raises none.

Panels: producer throughput, Spark processing rate, Spark micro-batch duration
(the latency proxy), and `trades.raw` ingestion rate. Note the ingestion rate
rather than consumer-group lag: Spark Structured Streaming tracks Kafka offsets
in its own checkpoint, not via Kafka consumer-group commits, so classic
consumer-group lag does not apply here.

## How much it takes

On one laptop, with Kafka, Postgres, Spark and the load generator sharing it, the pipeline
kept up with 20,000 made-up trades a second: a batch took 2.2 seconds (median) of the 5 it has.
It then worked through a backlog of 2 million trades in 44 seconds. All 100 candles, recomputed from the
3.56 million trades without Spark, match Postgres. Details in
[docs/benchmark.md](docs/benchmark.md); rerun it with `bash bench/run.sh`.

## Fault tolerance

The pipeline recovers from a mid-stream crash of the Spark job without losing or doubling a candle: every trade that reached Kafka is read again from the checkpointed offsets. What it can't recover is a trade Coinbase sent while the producer was disconnected. Those are detected (a jump in Coinbase's per-product `trade_id` increments `tradepulse_trade_gaps_total`) and counted, not backfilled.
Spark Structured Streaming checkpoints its Kafka offsets and window state to a
persistent volume, so on restart it resumes from the last committed batch instead
of reprocessing from scratch. The sink's `ON CONFLICT DO NOTHING` covers the one
window that may be replayed if the process dies between the write and the
checkpoint commit. The producer independently reconnects to Coinbase with
jittered exponential backoff.

You can watch this happen:

```bash
bash scripts/demo_recovery.sh
```

It kills `spark_job`, leaves it down for 75 seconds so a window closes while it's dead (trades keep landing in Kafka), restarts it, and fails if Spark doesn't write a candle past the outage within 5 minutes. Then it reads every trade back out of Kafka, rebuilds each 1-minute candle from them in plain Python (`scripts/recovery_check.py`), and compares open, high, low, close and volume with what Spark wrote, for every window from the minute before the kill to the latest closed one. Any difference, or a minute with trades but no candle, fails the run and prints the rows. `TAMPER=1` changes one candle's volume before the comparison to show the check can fail.

Measured on 22 December 2026, with the job down for 75 seconds: 30,083 trades read back from Kafka, 9 candles compared (3 symbols, 3 minutes around the kill), 0 mismatches. In an outage of a little over two minutes, the `ServiceDown` alert fired. The check does not count duplicates: the table's unique key on (symbol, window start) makes a second row for a minute impossible, so that number would always be 0.

One property to know: on a cold start (no checkpoint) Spark reads from the latest offsets, so the first candle covers only the part of its minute after the job started. After that every candle is complete. Because the insert skips a minute that already has a row, re-reading Kafka from an earlier offset won't repair that first candle; delete it (or `TRUNCATE candles`) before a replay.

## Testing

```bash
# producer
cd producer && pip install -r requirements.txt pytest && python -m pytest -q

# spark_job (needs Java 17 or 21; newer JDKs break Hadoop's file system calls)
cd spark_job && pip install -r requirements-dev.txt && python -m pytest -q

# the recovery demo's Kafka comparison, and the site's candle logic
python -m unittest discover -s scripts/tests
node --test site/test/*.test.mjs
```

On Windows, set `PYSPARK_PYTHON` to the venv's `python.exe` before running the Spark tests. The streaming test skips there unless Hadoop's winutils is set up (`HADOOP_HOME`); CI runs it on Linux.

Coverage: `transform_match` and its value checks, trade_id gap and repeat counting, delivery failures and the live-price flush (producer); OHLC picking with shuffled arrival, the `(ts, trade_id)` order and many-way ties, `pct_change` and the exact alert threshold, the malformed-row filter including values too large for Postgres, late-row counting, Postgres retries and a failed DLQ write (spark_job). One streaming test runs the real watermark: no candle before the watermark passes the window, one after, and a late trade dropped and reported. Two integration tests start Postgres with testcontainers: the real sink writes candles and alerts and a replayed batch is a no-op, and a replayed malformed batch is counted once. CI (GitHub Actions) runs ruff, all of the above, `pip-audit` over every service's requirements, validates the compose file and builds every image.

## Things that went wrong

- **A normal restart broke the pipeline.** Kafka stored its log inside the container while Spark's checkpoint lived on a volume. After `docker compose down` and `up`, the topic came back empty at offset 0, Spark's checkpoint pointed at offset 4,677, and the query died with "Some data may have been lost because they are not available in Kafka any more", restarting forever with no new candles. Reproduced it, put the Kafka log on a volume, and checked that the same restart now resumes with every minute present.
- **The dead-letter counter double-counted replays.** The count of malformed records was added every time a batch ran, so a batch replayed after a crash was counted twice. Each batch id is now claimed in the same transaction as the increment.
- **Late trades vanished without a trace.** Spark drops trades that arrive after the watermark has passed their window. The job now exports that count as a Prometheus metric and logs it.
- **The "read-only" dashboard could write.** It connected as the database owner. Its sessions are now read-only at the database level.
- **Every port listened on the network.** Kafka (no auth), Postgres, Prometheus and Grafana (admin/admin by default) were published on all interfaces. They bind to localhost now.
- **The logs were mostly noise.** py4j logged every JVM call at INFO, several a second, and Spark's console progress bar was interleaved into the container log.
- **The recovery demo couldn't fail.** It counted duplicate candles on a table where the unique key makes them impossible, and if Spark never came back the wait loop ran out silently and the script still passed. It now fails on a timeout and compares every candle with one rebuilt from the trades in Kafka.
- **Building the site turned up a Coinbase quirk.** Comparing candles built from the trade feed with Coinbase's own candle API, ETH and SOL match exactly, but for BTC the volume is equal to 8 decimals while Coinbase's candle sometimes reports a slightly different open, low or close. I haven't established why. The site shows the size of the difference instead of calling it a match.

## Future work

Deferred deliberately, not missing:

- **Schema Registry + Avro.** Replace the JSON Schema contract in `schemas/` with
  a registry-enforced schema for producer/consumer compatibility guarantees.

## Tearing down

```bash
docker compose down          # stop containers, keep the volumes (Postgres, Kafka, checkpoints)
docker compose down -v       # also remove volumes (wipes data, re-runs init.sql)
```

> `sql/init.sql` runs only when the Postgres data volume is empty. The Kafka log
> and Spark's checkpoints are volumes too, so they stay consistent with each
> other: keep all three (`down`) or wipe all three (`down -v`).
