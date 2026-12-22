#!/usr/bin/env bash
#
# How many trades a second can the pipeline take on this machine, and are the candles
# still right when it does?
#
# Runs Kafka, Postgres and the Spark job under a separate Compose project with their own
# volumes, so a pipeline you have running keeps its data (stop it first all the same, or it
# competes for the CPU). Takes about eight minutes. Writes bench/results.json, then
# bench/report.py turns that into docs/benchmark.md.
#
# Usage: bash bench/run.sh
#        RATES=1000,50000 SECONDS_PER_RATE=30 BACKLOG=500000 bash bench/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
dc() { docker compose -p tradepulse-bench -f docker-compose.yml -f bench/compose.yml "$@"; }
load() { dc run --rm -T -e RATES -e SECONDS_PER_RATE -e BACKLOG bench "$1"; }
trap 'dc down -v >/dev/null 2>&1' EXIT

dc down -v >/dev/null 2>&1
dc build -q spark_job bench
dc up -d --wait kafka postgres
dc up -d kafka-init spark_job
load steady
dc kill spark_job >/dev/null 2>&1
load backlog
dc up -d spark_job
load drain
load check | tee /dev/stderr | sed -n 's/^RESULT //p' > bench/results.json
