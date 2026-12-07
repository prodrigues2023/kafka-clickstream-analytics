#!/usr/bin/env sh
# Runs traffic with every non-peak scenario against the running stack, then requires a PASS.
# Usage: scripts/e2e.sh [rate] [seconds]
set -eu
. "$(dirname "$0")/lib.sh"

RATE=${1:-2000}
DURATION=${2:-30}

wait_for_console
start_run "$RATE" "$DURATION" duplicates malformed late_events bot
sleep "$DURATION"
stop_and_reconcile "end-to-end"
