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

# 3. Every broker goes away for longer than 30 s: the producer must keep the events and send them later.
start_run "$RATE" 120 duplicates malformed
sleep 10
docker compose stop kafka-1 kafka-2 kafka-3
sleep 45
docker compose start kafka-1 kafka-2 kafka-3
sleep 30
AFTER=$(acknowledged_rate)
note "cluster-outage rate" "${AFTER:-0} acknowledged events/s after the brokers returned (requested $RATE)"
[ "${AFTER:-0}" -gt 0 ] || { echo "FAILED: writes did not resume"; exit 1; }
stop_and_reconcile "cluster-outage"
MANIFEST=$(curl -sS --fail "http://localhost:8090/api/runs/$RUN/manifest")
note "cluster-outage manifest" "$MANIFEST"
case $MANIFEST in
  *'"unknown":{"events":0,'*) ;;
  *) echo "FAILED: some sends ended as unknown"; exit 1 ;;
esac
case $MANIFEST in
  *'"notWritten":0,'*) ;;
  *) echo "FAILED: the producer gave up on some events"; exit 1 ;;
esac
for service in generator writer; do
  LINES=$(docker compose logs --no-color "$service" | grep -c "kafka $service-" || true)
  note "cluster-outage $service log" "$LINES Kafka client error lines"
  [ "$LINES" -gt 0 ] || { echo "FAILED: $service logged no Kafka error"; exit 1; }
done

# 4. The Schema Registry is away when a run is requested: the generator waits for it.
docker compose stop schema-registry
(sleep 8; docker compose start schema-registry) &
start_run "$RATE" 30
wait
sleep 10
stop_and_reconcile "registry-away-at-start"
