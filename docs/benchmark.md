# Benchmark

How many trades a second the pipeline takes on one laptop, and whether the candles are still
right. Written by `bench/report.py` from `bench/results.json`; run it again with
`bash bench/run.sh`. Machine: AMD Ryzen 7 5800HS (8 cores), 16 GB of memory, 7.5 GB of it for Docker. Kafka, Postgres, Spark (local mode) and the load
generator all share it, so this is the whole pipeline on one computer, not Spark on a cluster.

| Trades sent | Trades | Batches | Median batch | Slowest batch |
|---|---|---|---|---|
| 1,000/s for 60 s | 60,000 | 13 | 0.6 s | 1.2 s |
| 5,000/s for 60 s | 300,000 | 13 | 0.9 s | 1.3 s |
| 20,000/s for 60 s | 1,200,000 | 13 | 2.2 s | 2.4 s |

Spark starts a batch every 5 seconds, so it keeps up as long as a batch takes less than that.

**Catching up.** With the Spark job stopped, 2,000,000 trades piled up in Kafka. When it came
back it worked through them in 44 seconds (45,704 trades a second), in
1 batch. The job
reads everything that is waiting at once, so a much bigger pile would need more memory, or a cap
on the trades per batch.

**Are the candles right?** All 100 candles were worked out again from the 3,560,000 trades
that were sent, without Spark, and compared with Postgres on open, high, low, close and volume.
All of them match.

The trades are made up (20 symbols, evenly spread), because Coinbase sends far fewer than this.
Real trades bunch up on a few symbols, which this does not test. One run, so read the times as rough.
