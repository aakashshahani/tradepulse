// node --test site/test/*.test.mjs   (no dependencies)
import { test } from "node:test";
import assert from "node:assert/strict";
import { WINDOW, applyBatch, classify, findRow, parseMatch, sameVolume } from "../logic.js";

const SYMS = ["BTC-USD", "ETH-USD", "SOL-USD"];
const T0 = Date.parse("2026-07-01T10:12:00Z");
const tr = (sec, id, price, size = 1, sym = "BTC-USD") => ({ sym, price, size, ts: T0 + sec * 1000, id });
const fresh = () => ({ open: new Map(), maxTs: null, watermark: null, trades: 0, late: 0 });
const match = (over = {}) => ({
  type: "match", product_id: "BTC-USD", price: "100.5", size: "0.25", side: "buy",
  trade_id: 42, time: "2026-07-01T10:12:05.123456Z", ...over,
});

test("parseMatch keeps a good trade", () => {
  assert.deepEqual(parseMatch(match(), SYMS),
    { sym: "BTC-USD", price: 100.5, size: 0.25, ts: Date.parse("2026-07-01T10:12:05.123456Z"), id: 42 });
});

test("parseMatch rejects what Spark sends to the DLQ", () => {
  for (const bad of [{ price: "0" }, { price: "-1" }, { size: "NaN" }, { side: "hold" },
    { time: "yesterday" }, { product_id: "DOGE-USD" }, { trade_id: undefined },
    { trade_id: "42" }, { trade_id: NaN }, { trade_id: 1.5 }]) {
    assert.equal(parseMatch(match(bad), SYMS), null, JSON.stringify(bad));
  }
  assert.equal(parseMatch({ type: "heartbeat" }, SYMS), null);
});

test("one trade dated years ahead can't make every later trade late", () => {
  const now = Date.parse("2026-07-01T10:12:06Z");
  assert.equal(parseMatch(match({ time: "2099-01-01T00:00:00Z" }), SYMS, now), null);
  assert.ok(parseMatch(match({ time: "2026-07-01T10:14:00Z" }), SYMS, now)); // a clock a little ahead is fine
});

test("a window is not final until the watermark passes its end", () => {
  const s = fresh();
  assert.deepEqual(applyBatch(s, [tr(5, 1, 100), tr(50, 2, 101)]), []);
  assert.equal(s.watermark, T0 + 50_000 - 60_000);
  const done = applyBatch(s, [tr(125, 3, 102)]); // watermark -> 10:13:05, past 10:13:00
  assert.equal(done.length, 1);
  assert.equal(done[0].start, T0);
  assert.equal(s.open.size, 1); // the 10:14 window is still open
});

test("open/close by (ts, trade_id), whatever the arrival order", () => {
  const s = fresh();
  applyBatch(s, [tr(30, 7, 103), tr(10, 9, 100), tr(10, 8, 99), tr(59, 3, 105), tr(59, 4, 106), tr(20, 1, 90, 2)]);
  const [c] = applyBatch(s, [tr(200, 10, 1)]);
  assert.equal(c.open.price, 99);   // ts 10 s, lower trade_id
  assert.equal(c.close.price, 106); // ts 59 s, higher trade_id
  assert.equal(c.high, 106);
  assert.equal(c.low, 90);
  assert.equal(c.volume, 7);
  assert.equal(c.n, 6);
});

test("a trade behind the watermark is dropped and counted", () => {
  const s = fresh();
  applyBatch(s, [tr(5, 1, 100)]);
  const [c] = applyBatch(s, [tr(130, 2, 101)]);
  assert.equal(c.volume, 1);
  applyBatch(s, [tr(40, 3, 50, 9)]); // belongs to the window already emitted
  assert.equal(s.late, 1);
  assert.equal(s.trades, 3);
  assert.equal([...s.open.keys()].some((k) => k.endsWith(`|${T0}`)), false);
});

test("windows are per symbol and the watermark is shared", () => {
  const s = fresh();
  applyBatch(s, [tr(5, 1, 100), tr(6, 1, 50, 1, "SOL-USD")]);
  const done = applyBatch(s, [tr(130, 2, 101)]); // only BTC trades, SOL's window closes too
  assert.deepEqual(done.map((c) => c.sym).sort(), ["BTC-USD", "SOL-USD"]);
  assert.equal(WINDOW, 60_000);
});

test("sameVolume means equal at 8 decimals", () => {
  assert.equal(sameVolume(0.1 + 0.2, 0.3), true);
  assert.equal(sameVolume(50.00003, 50), false);     // the old 1e-6 relative check said equal
  assert.equal(sameVolume(12.34567891, 12.34567890), false);
});

test("findRow tolerates an error response", () => {
  assert.equal(findRow({ message: "rate limited" }, 1), null);
  assert.equal(findRow(null, 1), null);
  assert.deepEqual(findRow([[2, 0, 0, 0, 0, 0], [1, 9, 9, 9, 9, 9]], 1), [1, 9, 9, 9, 9, 9]);
  assert.equal(findRow([[2, 0, 0, 0, 0, 0]], 1), null);
});

test("classify: match, same volume with different prices, and differs", () => {
  const ours = { o: 100, h: 110, l: 90, c: 105, v: 2.5 };
  assert.equal(classify(ours, [0, 90, 110, 100, 105, 2.5]).kind, "match");
  const sv = classify(ours, [0, 89.99, 110, 100, 105, 2.5]);
  assert.deepEqual([sv.kind, sv.names], ["same-volume", ["low"]]);
  const d = classify(ours, [0, 90, 110, 100, 105.5, 2.50003]);
  assert.deepEqual([d.kind, d.names], ["differs", ["close"]]);
});
