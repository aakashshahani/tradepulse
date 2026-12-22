#!/usr/bin/env bash
#
# Fault-tolerance demo: kill the Spark job mid-stream, leave it down long enough for
# a window to close while it is dead (trades keep landing in Kafka), restart it, and
# check that the candles it wrote match the trades in Kafka.
#
# The check that can actually fail: after recovery it dumps the trades.raw topic and
# recomputes every 1-minute candle from the raw trades (scripts/recovery_check.py,
# stdlib Python), then compares open/high/low/close/volume with the candles table for
# every window from the minute before the kill to the latest window Spark has closed.
# A replay or state-restore bug (lost state, a candle written from a partial replay
# and then frozen by ON CONFLICT DO NOTHING) shows up as a mismatch; a minute with
# trades but no candle shows up as missing, including a missing tail for one symbol.
# The mismatching rows are printed. A trade dropped by the watermark would also show
# as a volume mismatch (none were seen in a 9,803-trade sample, p99 lag 172 ms).
#
# The very first candle after a cold start is partial by design (Spark starts at the
# latest offset), so the comparison starts at the minute before the kill, not at the
# first candle.
#
# Usage: bash scripts/demo_recovery.sh   (from the repo root, stack already up)
#        DOWN_S=120 bash scripts/demo_recovery.sh
#        TAMPER=1 bash scripts/demo_recovery.sh   # adds 1 to one dumped candle's
#                                                 # volume; the run must then fail
set -euo pipefail
cd "$(dirname "$0")/.."
DOWN_S="${DOWN_S:-75}"
DUMP_S="${DUMP_S:-45}"   # how long to read the topic (it keeps growing while we read)
PY="${PYTHON:-}"
# On Windows python3 can be a Microsoft Store placeholder that only prints a message, so run it.
for p in python3 python; do
  [ -z "$PY" ] && "$p" -c "" >/dev/null 2>&1 && PY="$p"
done
[ -n "$PY" ] || { echo "Python 3 is needed for the check; set PYTHON to its path"; exit 1; }
TOPIC="${KAFKA_TOPIC:-trades.raw}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

psql() { docker compose exec -T postgres psql -U tradepulse -d tradepulse -tAc "$1"; }
latest_end() { psql "SELECT coalesce(extract(epoch FROM max(window_end)), 0)::bigint FROM candles;"; }

before=$(psql "SELECT count(*) FROM candles;")
echo "== Candles before kill: $before"

echo "== Killing spark_job (simulating a crash) and leaving it down for ${DOWN_S}s ..."
killed_at=$(date -u +%s)
docker compose kill spark_job >/dev/null 2>&1
sleep "$DOWN_S"

echo "== Restarting; it resumes from the last committed checkpoint offset ..."
docker compose up -d spark_job >/dev/null 2>&1

# Wait until candles cover at least two minutes past the moment of the kill.
target=$(( (killed_at / 60 + 2) * 60 ))
caught_up=0
for _ in $(seq 1 60); do
  if [ "$(latest_end)" -ge "$target" ]; then caught_up=1; break; fi
  sleep 5
done
if [ "$caught_up" -ne 1 ]; then
  echo "== FAIL: no candle past $(date -u -d "@$target" +%H:%M 2>/dev/null || echo "$target") UTC after 5 minutes; Spark did not recover"
  exit 1
fi

after=$(psql "SELECT count(*) FROM candles;")
echo "== Candles after recovery: $after"
if [ "$after" -le "$before" ]; then
  echo "== FAIL: no new candles were written after the restart"
  exit 1
fi

# Windows to check: the minute before the kill up to the latest window Spark has
# closed. The watermark is global across symbols, so every symbol's windows up to
# that end are final. Read the end BEFORE dumping Kafka, so the dump holds every
# trade those windows could contain.
from=$(( (killed_at / 60) * 60 - 60 ))
to=$(latest_end)
psql "SELECT symbol, extract(epoch FROM window_start)::bigint, open, high, low, close, volume
      FROM candles
      WHERE window_start >= to_timestamp($from) AND window_end <= to_timestamp($to)
      ORDER BY symbol, window_start;" > "$work/candles.psv"

echo "== Reading $TOPIC from the beginning for ${DUMP_S}s ..."
# MSYS_NO_PATHCONV: Git Bash on Windows would turn /opt/... into a Windows path.
MSYS_NO_PATHCONV=1 docker compose exec -T kafka timeout "$DUMP_S" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$TOPIC" --from-beginning --timeout-ms 10000 \
  2> "$work/consumer.err" > "$work/trades.jsonl" || true   # timeout ends it on purpose
if [ ! -s "$work/trades.jsonl" ]; then
  echo "== FAIL: read nothing from $TOPIC:"
  tail -3 "$work/consumer.err"
  exit 1
fi

if [ "${TAMPER:-0}" = "1" ]; then
  echo "== TAMPER=1: adding 1 to the first dumped candle's volume; the check must fail"
  "$PY" - "$work/candles.psv" <<'PYEOF'
import sys
from decimal import Decimal
p = sys.argv[1]
rows = open(p, encoding="utf-8").read().splitlines()
f = rows[0].split("|")
f[-1] = str(Decimal(f[-1]) + 1)
rows[0] = "|".join(f)
open(p, "w", encoding="utf-8").write("\n".join(rows) + "\n")
PYEOF
fi

echo
echo "== Recent spark_job log (it resumes from the checkpoint, not from scratch):"
docker compose logs --no-log-prefix --tail 200 spark_job | grep -E "batch [0-9]+:" | tail -5 || true
echo
# Duplicates are not checked here: UNIQUE (symbol, window_start) makes a second row
# for a minute impossible, so a count of them would be 0 by construction.
"$PY" scripts/recovery_check.py --trades "$work/trades.jsonl" --candles "$work/candles.psv" \
  --from "$from" --to "$to"
