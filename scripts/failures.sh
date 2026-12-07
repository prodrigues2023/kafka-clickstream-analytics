#!/usr/bin/env sh
# Breaks parts of this compose project during traffic and requires a PASS afterwards.
# Usage: scripts/failures.sh [rate]
set -eu
cd "$(dirname "$0")/.."
. scripts/lib.sh

RATE=${1:-2000}
wait_for_console

# 1. One of three brokers goes away: two in-sync replicas remain, so writes must continue.
start_run "$RATE" 60 duplicates malformed
sleep 10
docker compose stop kafka-2
sleep 20
DURING=$(acknowledged_rate)
TOOK=$(curl -sS -o /dev/null -w '%{time_total}' "$API/api/overview")
docker compose start kafka-2
sleep 15
note "broker-loss rate" "${DURING:-0} acknowledged events/s with one broker down (requested $RATE)"
[ "${DURING:-0}" -gt 0 ] || { echo "FAILED: writes stopped with one broker down"; exit 1; }
note "broker-loss console" "overview answered in ${TOOK}s with one broker down"
[ "${TOOK%.*}" -lt 15 ] || { echo "FAILED: the console stalls with one broker down"; exit 1; }
stop_and_reconcile "broker-loss"

# 2. The database goes away, then the writer is killed: offsets must not move past unstored data.
start_run "$RATE" 60 duplicates malformed
sleep 10
docker compose stop clickhouse
sleep 15
docker compose kill writer
docker compose start clickhouse
sleep 10
docker compose start writer
sleep 10
stop_and_reconcile "clickhouse-outage-and-writer-kill"
