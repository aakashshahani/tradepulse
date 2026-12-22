"""bench/results.json -> docs/benchmark.md.   python bench/report.py "<the machine it ran on>" """

from __future__ import annotations

import json
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent.parent


def report(r: dict, machine: str) -> str:
    *steady, pile = r["stages"]
    trigger = r["trigger_ms"] / 1000
    lines = []
    for s in steady:
        ms = [t for _, t in s["batches"]]
        lines.append(f"| {s['rate']:,}/s for {r['seconds_per_rate']} s | {s['count']:,} | {len(ms)} "
                     f"| {median(ms) / 1000:.1f} s | {max(ms) / 1000:.1f} s |")
    drained = sum(ms for _, ms in pile["batches"]) / 1000
    rows = "\n".join(lines)
    wrong = "All of them match" if not r["mismatches"] else f"**{r['mismatches']} differ**"
    return f"""# Benchmark

How many trades a second the pipeline takes on one laptop, and whether the candles are still
right. Written by `bench/report.py` from `bench/results.json`; run it again with
`bash bench/run.sh`. Machine: {machine}. Kafka, Postgres, Spark (local mode) and the load
generator all share it, so this is the whole pipeline on one computer, not Spark on a cluster.

| Trades sent | Trades | Batches | Median batch | Slowest batch |
|---|---|---|---|---|
{rows}

Spark starts a batch every {trigger:.0f} seconds, so it keeps up as long as a batch takes less than that.

**Catching up.** With the Spark job stopped, {pile['count']:,} trades piled up in Kafka. When it came
back it worked through them in {drained:.0f} seconds ({pile['count'] / drained:,.0f} trades a second), in
{len(pile['batches'])} batch{'es' if len(pile['batches']) != 1 else ''}. The job
reads everything that is waiting at once, so a much bigger pile would need more memory, or a cap
on the trades per batch.

**Are the candles right?** All {r['candles']:,} candles were worked out again from the {r['trades']:,} trades
that were sent, without Spark, and compared with Postgres on open, high, low, close and volume.
{wrong}.

The trades are made up (20 symbols, evenly spread), because Coinbase sends far fewer than this.
Real trades bunch up on a few symbols, which this does not test. One run, so read the times as rough.
"""


if __name__ == "__main__":
    results = json.loads((ROOT / "bench" / "results.json").read_text(encoding="utf-8"))
    (ROOT / "docs" / "benchmark.md").write_text(report(results, sys.argv[1]), encoding="utf-8", newline="\n")
