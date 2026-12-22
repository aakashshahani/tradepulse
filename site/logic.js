// The candle logic the page runs, kept free of the DOM and d3 so `node --test` can run it.
// Same rules as spark_job/streaming_job.py (see the top of app.js).

export const WINDOW = 60_000, DELAY = 60_000;

// A Coinbase `match` message -> a trade, or null if Spark would send it to the DLQ:
// price and size finite and > 0, side buy/sell, a parseable time, an integer trade_id
// (Spark reads trade_id as a long; anything else parses to null and is rejected).
// A time more than 5 minutes ahead of `now` is refused too: the watermark follows the newest
// trade, so one dated years ahead would make every trade after it late.
export function parseMatch(m, symbols, now = Date.now()) {
  if (!m || m.type !== "match") return null;
  const price = Number(m.price), size = Number(m.size), ts = Date.parse(m.time);
  if (!(Number.isFinite(price) && price > 0 && Number.isFinite(size) && size > 0)) return null;
  if (!["buy", "sell"].includes(m.side) || !Number.isFinite(ts) || !symbols.includes(m.product_id)) return null;
  if (ts > now + 300_000) return null;
  if (typeof m.trade_id !== "number" || !Number.isSafeInteger(m.trade_id)) return null;
  return { sym: m.product_id, price, size, ts, id: m.trade_id };
}

const before = (a, b) => a.ts < b.ts || (a.ts === b.ts && a.id < b.id);

// One micro-batch. `state` holds { open: Map, maxTs, watermark, trades, late } and is
// updated in place. Returns the candles finalized by this batch, oldest first.
export function applyBatch(state, batch) {
  for (const t of batch) {
    state.trades++;
    const start = Math.floor(t.ts / WINDOW) * WINDOW;
    if (state.watermark !== null && start + WINDOW <= state.watermark) { state.late++; continue; }
    const key = `${t.sym}|${start}`;
    let c = state.open.get(key);
    if (!c) {
      c = { sym: t.sym, start, open: t, close: t, high: t.price, low: t.price, volume: 0, n: 0 };
      state.open.set(key, c);
    }
    if (before(t, c.open)) c.open = t;
    if (before(c.close, t)) c.close = t;
    c.high = Math.max(c.high, t.price);
    c.low = Math.min(c.low, t.price);
    c.volume += t.size;
    c.n++;
    if (state.maxTs === null || t.ts > state.maxTs) state.maxTs = t.ts;
  }
  // the watermark only advances between batches, from what this batch saw
  if (state.maxTs !== null) state.watermark = Math.max(state.watermark ?? -Infinity, state.maxTs - DELAY);
  const done = [];
  for (const [key, c] of [...state.open]) {
    if (c.start + WINDOW <= state.watermark) {
      state.open.delete(key);
      done.push(c);
    }
  }
  return done.sort((a, b) => a.start - b.start);
}

// Volumes are quoted to 8 decimals: "equal" means equal at 8 decimals, so one missed
// 0.00000001 BTC trade counts as a difference.
export const sameVolume = (a, b) => Math.abs(a - b) < 5e-9;

// The row for window start t (seconds) in a candles API response, or null. A rate-limit
// or error response is an object, not an array, and must not throw here.
export function findRow(rows, t) {
  return Array.isArray(rows) ? rows.find((r) => Array.isArray(r) && r[0] === t) ?? null : null;
}

// Compare our candle { o, h, l, c, v } with Coinbase's row [t, low, high, open, close, volume].
export function classify(candle, row) {
  const [, low, high, open, close, vol] = row;
  const pairs = [[open, candle.o], [high, candle.h], [low, candle.l], [close, candle.c]];
  const same = pairs.map(([a, b]) => a === b);
  const volPct = (candle.v / vol) * 100;
  if (same.every(Boolean)) return { kind: "match", volPct };
  const names = ["open", "high", "low", "close"].filter((_, i) => !same[i]);
  const worst = Math.max(...pairs.map(([a, b]) => Math.abs(a - b) / a));
  return { kind: sameVolume(candle.v, vol) ? "same-volume" : "differs", names, worst, volPct };
}
