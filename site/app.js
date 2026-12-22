// TradePulse in the browser: the Spark job's candle logic, run on Coinbase's live feed.
//
// The same rules as spark_job/streaming_job.py:
//   * trades are validated like the schema (price and size finite and > 0, side buy/sell);
//   * each trade goes to the 1-minute window containing its event time, per symbol;
//   * open/close are the earliest/latest trade by (time, trade_id), high/low/volume as usual;
//   * micro-batches every 5 s; after each, the watermark becomes (latest event time) - 1 min;
//   * a window is emitted once the watermark passes its end, then never touched again;
//   * a trade for a window that has already passed the watermark is dropped and counted;
//   * a finalized candle whose open-to-close move exceeds 0.3% raises an alert.
import * as d3 from "https://cdn.jsdelivr.net/npm/d3@7.9.0/+esm";
import { WINDOW, applyBatch, classify, findRow, parseMatch } from "./logic.js";

const SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD"];
const BATCH = 5_000, ALERT_PCT = 0.3, STALE = 15_000;
const css = (n) => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const hhmm = d3.utcFormat("%H:%M");
const hhmmss = d3.utcFormat("%H:%M:%S");
const money = (x) => (x >= 1000 ? d3.format(",.2f")(x) : d3.format(",.3f")(x));

const S = {
  selected: "BTC-USD",
  open: new Map(),          // `${sym}|${start}` -> building candle
  final: new Map(SYMBOLS.map((s) => [s, []])),
  seed: new Map(SYMBOLS.map((s) => [s, []])),
  pending: [],              // trades received since the last micro-batch
  maxTs: null, watermark: null,
  trades: 0, late: 0, bad: 0,
  last: new Map(), rate: new Map(SYMBOLS.map((s) => [s, []])),
  // The page joins the feed mid-minute, so its first window is missing the trades
  // before it connected. (Spark's first candle after a cold start has the same
  // property: it reads from the latest offsets.)
  firstTs: null,
};

// ------------------------------------------------------------- the feed
const statusEl = document.getElementById("status");
let attempt = 0, lastMessage = 0, socket = null;
function connect() {
  const ws = new WebSocket("wss://ws-feed.exchange.coinbase.com");
  socket = ws;
  lastMessage = performance.now();
  ws.onopen = () => {
    attempt = 0;
    ws.send(JSON.stringify({ type: "subscribe", product_ids: SYMBOLS, channels: ["matches", "heartbeat"] }));
    statusEl.textContent = "Live: Coinbase trades for BTC, ETH and SOL";
    statusEl.className = "status ok";
  };
  ws.onmessage = (e) => {
    lastMessage = performance.now();
    let m;
    try { m = JSON.parse(e.data); } catch { S.bad++; return; }
    if (m?.type !== "match") return;
    const t = parseMatch(m, SYMBOLS);
    if (!t) { S.bad++; return; }
    if (S.firstTs === null) S.firstTs = t.ts;
    S.pending.push(t);
    S.last.set(t.sym, t.price);
    S.rate.get(t.sym).push(performance.now());
  };
  ws.onclose = () => reconnect("Disconnected");
}
function reconnect(why) {
  // jittered exponential backoff, capped at 30 s, like the producer
  attempt++;
  const delay = Math.random() * Math.min(30_000, 1000 * 2 ** (attempt - 1));
  statusEl.textContent = `${why}; reconnecting in ${(delay / 1000).toFixed(1)} s`;
  statusEl.className = "status bad";
  setTimeout(connect, delay);
}
// The heartbeat channel sends a message every second, so silence means the socket is
// dead even if the browser hasn't noticed: drop it and reconnect.
setInterval(() => {
  if (socket && socket.readyState === WebSocket.OPEN && performance.now() - lastMessage > STALE) {
    // don't wait for a close handshake that may never finish on a dead connection
    const dead = socket;
    socket = null;
    dead.onmessage = dead.onclose = null;
    dead.close();
    reconnect("No data for 15 s");
  }
}, 5_000);

// ----------------------------------------------------- the micro-batch
function microBatch() {
  const batch = S.pending;
  S.pending = [];
  for (const c of applyBatch(S, batch)) finalize(c);
  render();
}

function finalize(c) {
  const candle = { start: c.start, o: c.open.price, h: c.high, l: c.low, c: c.close.price, v: c.volume, n: c.n };
  S.final.get(c.sym).push(candle);
  const pct = ((candle.c - candle.o) / candle.o) * 100;
  const li = document.createElement("li");
  li.className = pct >= 0 ? "up" : "down";
  li.innerHTML = `<span class="t">${c.sym.split("-")[0]} ${hhmm(new Date(c.start))}</span>
    O ${money(candle.o)} H ${money(candle.h)} L ${money(candle.l)} C ${money(candle.c)}, ${c.n} trades
    ${Math.abs(pct) > ALERT_PCT ? `<span class="alert">Alert: moved ${pct >= 0 ? "+" : ""}${pct.toFixed(2)}% in one minute</span>` : ""}
    <span class="chk">${c.start < S.firstTs ? "Partial: the page connected partway through this minute, so it isn't compared" : "checking against Coinbase"}</span>`;
  const list = document.getElementById("events");
  list.querySelector(".muted")?.remove();
  list.prepend(li);
  while (list.children.length > 40) list.lastChild.remove();
  if (c.start >= S.firstTs) verify(c.sym, candle, li.querySelector(".chk"));
}

// Coinbase publishes its own 1-minute candles, built from the same matches. Ours should
// agree on open, high, low and close; volume can differ if the socket missed a trade.
async function verify(sym, candle, el, tries = 0) {
  try {
    const t = candle.start / 1000;
    const url = `https://api.exchange.coinbase.com/products/${sym}/candles?granularity=60&start=${t}&end=${t + 60}`;
    const rows = await fetch(url).then((r) => r.json());
    const row = findRow(rows, t);
    if (!row) {
      if (tries < 4) return setTimeout(() => verify(sym, candle, el, tries + 1), 15_000);
      el.textContent = Array.isArray(rows)
        ? "Coinbase hasn't published this minute yet"
        : `Coinbase's candles API returned an error${rows?.message ? `: ${rows.message}` : ""}`;
      return;
    }
    const r = classify(candle, row);
    const pct = (x) => `${(x * 100).toFixed(3)}%`;
    if (r.kind === "match") {
      el.textContent = `Matches Coinbase's candle (volume ${r.volPct.toFixed(1)}% of theirs)`;
      el.className = "chk ok";
    } else if (r.kind === "same-volume") {
      // Seen on BTC: volume equal to 8 decimals, yet Coinbase's candle reports a slightly
      // different open/low/close than its own trade feed. Why is not established.
      el.textContent = `Same volume as Coinbase to 8 decimals, but its candle's ${r.names.join(", ")} differ by up to ${pct(r.worst)} (cause not established)`;
      el.className = "chk";
    } else {
      el.textContent = `Differs from Coinbase on ${r.names.join(", ")} by up to ${pct(r.worst)}, volume ${r.volPct.toFixed(1)}% of theirs: a trade missed by the socket or dropped behind the watermark`;
      el.className = "chk diff";
    }
  } catch {
    el.textContent = "Couldn't reach Coinbase's candles API to check";
  }
}

// Earlier minutes, from Coinbase's own candles, so the chart isn't empty on load.
async function seedHistory() {
  await Promise.all(SYMBOLS.map(async (sym) => {
    try {
      const rows = await fetch(`https://api.exchange.coinbase.com/products/${sym}/candles?granularity=60`).then((r) => r.json());
      const now = Date.now();
      S.seed.set(sym, rows.filter((r) => r[0] * 1000 < now - 2 * WINDOW).slice(0, 40).reverse()
        .map(([t, l, h, o, c, v]) => ({ start: t * 1000, o, h, l, c, v })));
    } catch { /* the live candles still work without history */ }
  }));
  render();
}

// --------------------------------------------------------------- render
const symbolsEl = document.getElementById("symbols");
symbolsEl.innerHTML = SYMBOLS.map((s) => `<button type="button" data-sym="${s}" aria-pressed="${s === S.selected}">
  <span class="name">${s.replace("-", " / ")}</span><span class="price">–</span><span class="rate">waiting for trades</span></button>`).join("");
for (const b of symbolsEl.querySelectorAll("button")) {
  b.addEventListener("click", () => {
    S.selected = b.dataset.sym;
    for (const o of symbolsEl.querySelectorAll("button")) o.setAttribute("aria-pressed", String(o === b));
    render();
  });
}

function render() {
  const now = performance.now();
  for (const b of symbolsEl.querySelectorAll("button")) {
    const s = b.dataset.sym;
    const r = S.rate.get(s);
    while (r.length && r[0] < now - 10_000) r.shift();
    if (S.last.has(s)) b.querySelector(".price").textContent = money(S.last.get(s));
    b.querySelector(".rate").textContent = `${(r.length / 10).toFixed(1)} trades/s`;
  }
  const fmt = (t) => (t === null ? "–" : hhmmss(new Date(t)) + " UTC");
  document.getElementById("max-ts").textContent = fmt(S.maxTs);
  document.getElementById("wm").textContent = fmt(S.watermark);
  document.getElementById("open-n").textContent = S.open.size;
  document.getElementById("trades-n").textContent = S.trades.toLocaleString();
  document.getElementById("late-n").textContent = S.late.toLocaleString();
  document.getElementById("bad-n").textContent = S.bad.toLocaleString();
  drawCandles();
  drawWatermark();
}

function drawCandles() {
  const host = document.querySelector(".main-chart");
  const w = Math.max(320, host.clientWidth || 800), narrow = w < 560;
  const h = narrow ? 280 : 360, m = { t: 12, r: 64, b: 28, l: 8 };
  const sym = S.selected;
  const fin = S.final.get(sym);
  const finStarts = new Set(fin.map((c) => c.start));
  const seed = S.seed.get(sym).filter((c) => !finStarts.has(c.start) && (!fin.length || c.start < fin[0].start));
  const open = [...S.open.values()].filter((c) => c.sym === sym)
    .map((c) => ({ start: c.start, o: c.open.price, h: c.high, l: c.low, c: c.close.price, live: true }));
  const all = [...seed.map((c) => ({ ...c, seed: true })), ...fin, ...open].sort((a, b) => a.start - b.start)
    .slice(narrow ? -20 : -36);
  const svg = d3.select("#candles").attr("viewBox", `0 0 ${w} ${h}`);
  svg.selectAll("*").remove();
  if (!all.length) {
    svg.append("text").attr("x", w / 2).attr("y", h / 2).attr("text-anchor", "middle").text("Waiting for the first trades");
    return;
  }
  const x = d3.scaleBand(all.map((c) => c.start), [m.l, w - m.r]).padding(0.25);
  const y = d3.scaleLinear([d3.min(all, (c) => c.l), d3.max(all, (c) => c.h)], [h - m.b, m.t]).nice();
  svg.append("g").attr("class", "grid").selectAll("line").data(y.ticks(5)).join("line")
    .attr("x1", m.l).attr("x2", w - m.r).attr("y1", y).attr("y2", y);
  svg.append("g").attr("class", "axis").attr("transform", `translate(${w - m.r},0)`)
    .call(d3.axisRight(y).ticks(5).tickFormat(d3.format(",~f")).tickSize(0).tickPadding(6)).call((g) => g.select(".domain").remove());
  const every = Math.ceil(all.length / (narrow ? 4 : 8));
  svg.append("g").attr("class", "axis").attr("transform", `translate(0,${h - m.b})`)
    .call(d3.axisBottom(x).tickValues(all.map((c) => c.start).filter((_, i) => i % every === 0))
      .tickFormat((t) => hhmm(new Date(t))).tickSize(0).tickPadding(8)).call((g) => g.select(".domain").remove());
  const tip = d3.select("#ctip");
  for (const c of all) {
    const up = c.c >= c.o;
    const color = c.seed ? css("--seed") : up ? css("--up") : css("--down");
    const g = svg.append("g");
    const cx = x(c.start) + x.bandwidth() / 2;
    g.append("line").attr("x1", cx).attr("x2", cx).attr("y1", y(c.h)).attr("y2", y(c.l)).attr("stroke", color).attr("stroke-width", 1.2);
    const top = y(Math.max(c.o, c.c)), bot = y(Math.min(c.o, c.c));
    g.append("rect").attr("x", x(c.start)).attr("width", x.bandwidth()).attr("y", top).attr("height", Math.max(1.5, bot - top))
      .attr("fill", c.live ? "none" : up && !c.seed ? "none" : color)   // up = hollow, down = filled
      .attr("stroke", c.live ? css("--ink-2") : color).attr("stroke-width", 1.4)
      .attr("stroke-dasharray", c.live ? "3 2" : null);
    g.append("rect").attr("x", x(c.start) - 2).attr("width", x.bandwidth() + 4).attr("y", m.t).attr("height", h - m.t - m.b)
      .attr("fill", "transparent")
      .on("mousemove", (e) => {
        const [px, py] = d3.pointer(e, document.querySelector(".main-chart"));
        const src = c.seed ? "Coinbase's candle" : c.live ? "still open" : "finalized from live trades";
        tip.html(`<b>${hhmm(new Date(c.start))} UTC</b>, ${src}<br>O ${money(c.o)} H ${money(c.h)}<br>L ${money(c.l)} C ${money(c.c)}`)
          .style("left", `${Math.min(px + 12, w - 190)}px`).style("top", `${py}px`).style("opacity", 1);
      })
      .on("mouseleave", () => tip.style("opacity", 0));
  }
}

function drawWatermark() {
  const svg = d3.select("#wmdiagram");
  const w = Math.max(300, document.querySelector(".track").clientWidth), narrow = w < 560, h = 168, m = { l: 0, r: 0 };
  svg.attr("viewBox", `0 0 ${w} ${h}`).selectAll("*").remove();
  if (S.maxTs === null) {
    svg.append("text").attr("x", w / 2).attr("y", h / 2).attr("text-anchor", "middle").text("Waiting for the first trades");
    return;
  }
  // starts with the last few minutes and widens as the page collects its own
  const end = S.maxTs + 25_000, kept = (end - (S.firstTs ?? end)) / WINDOW + 1.2;
  const start = end - Math.max(3.5, Math.min(narrow ? 3.5 : 8.5, kept)) * WINDOW;
  const words = [];                                  // drawn last, so the two markers never cross out a label
  const x = d3.scaleTime([start, end], [m.l, w - m.r]);
  const first = Math.floor(start / WINDOW) * WINDOW;
  for (let s = first; s < end; s += WINDOW) {
    const final = S.watermark !== null && s + WINDOW <= S.watermark;
    const before = S.firstTs !== null && s + WINDOW <= S.firstTs;      // the page wasn't connected yet
    svg.append("rect").attr("x", x(Math.max(s, start))).attr("width", Math.max(0, x(Math.min(s + WINDOW, end)) - x(Math.max(s, start)) - 3))
      .attr("y", 40).attr("height", 60).attr("rx", 6)
      .attr("fill", before ? "none" : final ? css("--up") : css("--open-bg")).attr("opacity", final && !before ? 0.25 : 1)
      .attr("stroke", before ? css("--line") : final ? "none" : css("--ink-3")).attr("stroke-dasharray", final || before ? null : "4 3");
    if (s >= start && x(end) - x(s) > 60) {
      const cls = final || before ? "word" : "word open";
      words.push([x(s) + 8, 62, hhmm(new Date(s)), cls], [x(s) + 8, 82, before ? (narrow ? "earlier" : "before you came") : final ? "final" : "open", cls]);
    }
  }
  const mark = (t, label, color, yl) => {
    svg.append("line").attr("x1", x(t)).attr("x2", x(t)).attr("y1", 28).attr("y2", 112).attr("stroke", color).attr("stroke-width", 2.5);
    svg.append("text").attr("x", x(t)).attr("y", yl).attr("text-anchor", x(t) > w - 60 ? "end" : "middle").style("fill", color).style("font-weight", 600).text(label);
  };
  mark(S.maxTs, "latest trade", css("--ink"), 20);
  if (S.watermark !== null && S.watermark > start) mark(S.watermark, "watermark", css("--wm"), 132);
  for (const [tx, ty, t, cls] of words) svg.append("text").attr("class", cls).attr("x", tx).attr("y", ty).text(t);
  svg.append("text").attr("x", 8).attr("y", 158).text("trade time, UTC");
}

// ----------------------------------------------------- crash-recovery card
const recovery = await fetch("data/recovery.json").then((r) => (r.ok ? r.json() : null)).catch(() => null);
if (recovery) {
  document.getElementById("recovery-card").innerHTML = [
    [recovery.candles_before, "candles before the kill"],
    [recovery.candles_after, "candles after restart"],
    [recovery.down_seconds, "seconds Spark was down"],
    [recovery.gap_minutes, "missing minutes"],
  ].map(([n, l]) => `<div class="cell"><div class="n">${n}</div><div class="l">${l}</div></div>`).join("");
  document.querySelector("[data-recovery-note]").textContent = recovery.note;
}

let resizeTimer;
window.addEventListener("resize", () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(render, 150); });
connect();
seedHistory();
setInterval(microBatch, BATCH);
render();
