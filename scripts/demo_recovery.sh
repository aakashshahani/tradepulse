#!/usr/bin/env bash
#
# Fault-tolerance demo: kill the Spark job mid-stream and show it resume from its
# checkpoint with no lost or duplicated candles. The guarantees come from Spark
# Structured Streaming checkpoints (offset + state recovery) plus the idempotent
# ON CONFLICT DO NOTHING sink.
#
# It checks both halves of "exactly once": no minute written twice (duplicates) and
# no minute missing between a symbol's first and last candle (gaps). The job stays
# down for DOWN_S seconds, long enough for a window to close while it is dead, and
# trades keep landing in Kafka meanwhile; the restarted job must catch up from them.
#
# Usage: bash scripts/demo_recovery.sh   (from the repo root, stack already up)
#        DOWN_S=120 bash scripts/demo_recovery.sh
set -euo pipefail
cd "$(dirname "$0")/.."
DOWN_S="${DOWN_S:-75}"

psql() { docker compose exec -T postgres psql -U tradepulse -d tradepulse -tAc "$1"; }
dupes() { psql "SELECT count(*) - count(DISTINCT (symbol, window_start)) FROM candles;"; }
# minutes missing between each symbol's first and last candle, summed
gaps() {
  psql "SELECT coalesce(sum(m), 0)::int FROM (
          SELECT extract(epoch FROM max(window_start) - min(window_start)) / 60 + 1 - count(*) AS m
          FROM candles GROUP BY symbol) per_symbol;"
}
latest() { psql "SELECT coalesce(max(window_end), 'epoch') FROM candles;"; }

before=$(psql "SELECT count(*) FROM candles;")
echo "== Candles before kill: $before (duplicates $(dupes), missing minutes $(gaps))"

echo "== Killing spark_job (simulating a crash) and leaving it down for ${DOWN_S}s ..."
killed_at=$(date -u +%s)
docker compose kill spark_job >/dev/null 2>&1
sleep "$DOWN_S"

echo "== Restarting; it resumes from the last committed checkpoint offset ..."
docker compose up -d spark_job >/dev/null 2>&1

# wait until candles cover at least two minutes past the moment of the kill
target=$(( (killed_at / 60 + 2) * 60 ))
for _ in $(seq 1 60); do
  t=$(psql "SELECT coalesce(extract(epoch FROM max(window_end)), 0)::bigint FROM candles;")
  [ "$t" -ge "$target" ] && break
  sleep 5
done

after=$(psql "SELECT count(*) FROM candles;")
d=$(dupes); g=$(gaps)
echo
echo "== Candles after recovery: $after (latest window ends $(latest))"
echo "== Duplicate candles: $d   (expect 0)"
echo "== Missing minutes:   $g   (expect 0)"
echo
echo "== Recent spark_job log (it resumes from the checkpoint, not from scratch):"
docker compose logs --no-log-prefix --tail 200 spark_job | grep -E "batch [0-9]+:" | tail -5
[ "$d" -eq 0 ] && [ "$g" -eq 0 ]
