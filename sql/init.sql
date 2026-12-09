-- TradePulse schema.
-- Loaded by the postgres container on first startup via
-- /docker-entrypoint-initdb.d, so a change here only applies to a fresh volume
-- (`docker compose down -v`). The Spark job writes candles, alerts and the
-- counters; the producer writes raw_trades; the dashboard only reads.

-- OHLCV candles aggregated per symbol per time window.
CREATE TABLE IF NOT EXISTS candles (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol       TEXT           NOT NULL,
    window_start TIMESTAMPTZ    NOT NULL,
    window_end   TIMESTAMPTZ    NOT NULL,
    open         NUMERIC(20, 8) NOT NULL,
    high         NUMERIC(20, 8) NOT NULL,
    low          NUMERIC(20, 8) NOT NULL,
    close        NUMERIC(20, 8) NOT NULL,
    volume       NUMERIC(30, 8) NOT NULL,
    -- One candle per symbol per window. window_end is derived from
    -- window_start, so this is the natural key and the ON CONFLICT target.
    UNIQUE (symbol, window_start)
);

CREATE INDEX IF NOT EXISTS idx_candles_symbol_window
    ON candles (symbol, window_start DESC);

-- Price-movement alerts derived from candle/trade activity.
CREATE TABLE IF NOT EXISTS alerts (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol     TEXT           NOT NULL,
    ts         TIMESTAMPTZ    NOT NULL,
    price      NUMERIC(20, 8) NOT NULL,
    pct_change NUMERIC(10, 4) NOT NULL,
    message    TEXT           NOT NULL,
    -- ts is the candle's window_end, so one alert per symbol per window.
    -- This is the ON CONFLICT target for idempotent replay.
    UNIQUE (symbol, ts)
);

CREATE INDEX IF NOT EXISTS idx_alerts_symbol_ts
    ON alerts (symbol, ts DESC);

-- Optional short-term raw trade buffer.
CREATE TABLE IF NOT EXISTS raw_trades (
    id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol TEXT           NOT NULL,
    ts     TIMESTAMPTZ    NOT NULL,
    price  NUMERIC(20, 8) NOT NULL,
    size   NUMERIC(30, 8) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_trades_symbol_ts
    ON raw_trades (symbol, ts DESC);

-- Small key/value store for pipeline observability counters (e.g. the count of
-- malformed records the Spark job has dropped). Read-only surface for the
-- dashboard; the Spark job upserts into it.
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric     TEXT        PRIMARY KEY,
    value      BIGINT      NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Batches already added to pipeline_metrics, so a batch replayed after a crash
-- isn't counted twice (claimed in the same transaction as the increment).
CREATE TABLE IF NOT EXISTS counted_batches (
    query    TEXT   NOT NULL,
    batch_id BIGINT NOT NULL,
    PRIMARY KEY (query, batch_id)
);
