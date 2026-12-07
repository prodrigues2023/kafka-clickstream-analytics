# Shared helpers for the scripts that drive the running stack. Source it, do not run it.

API=${API:-http://localhost:8080}

post() { curl -sS --fail -X POST "$API$1" -H 'Content-Type: application/json' ${2:+-d "$2"}; }

# On GitHub Actions the line also becomes an annotation, readable without opening the log.
note() {
  echo "$1: $2"
  [ -z "${GITHUB_ACTIONS:-}" ] || echo "::notice title=$1::$2"
}

wait_for_console() {
  echo "waiting for the console..."
  i=0
  until curl -sf "$API/api/overview" >/dev/null; do
    i=$((i + 1)); [ "$i" -lt 90 ] || { echo "console did not start"; exit 1; }
    sleep 2
  done
}

# start_run RATE SECONDS SCENARIO... ; sets RUN
start_run() {
  rate=$1; seconds=$2; shift 2
  RUN=$(post /api/runs "{\"seed\":42,\"rate\":$rate,\"workers\":4}" | sed -n 's/.*"runId":"\([^"]*\)".*/\1/p')
  [ -n "$RUN" ] || { echo "run did not start"; exit 1; }
  echo "run $RUN at $rate events/s"
  for scenario in "$@"; do
    post /api/runs/current/scenarios "{\"type\":\"$scenario\",\"durationSeconds\":$seconds}" >/dev/null
  done
}

acknowledged_rate() { curl -sS "$API/api/overview" | sed -n 's/.*"achievedRate":\([0-9]*\).*/\1/p'; }

# stop_and_reconcile NAME ; fails unless the verdict is PASS
stop_and_reconcile() {
  post /api/runs/current/stop >/dev/null
  i=0
  while :; do
    REPORT=$(curl -sS --fail "$API/api/runs/$RUN/reconciliation") || REPORT='"verdict":"PENDING"'
    case $REPORT in
      *'"verdict":"PENDING"'*) ;;
      *) break ;;
    esac
    i=$((i + 1)); [ "$i" -lt 60 ] || break
    sleep 3
  done
  case $REPORT in
    # Say why no verdict came: the status and body of one more request.
    *'"verdict":"PENDING"'*) note "$1 last response" "$(curl -sS -w ' HTTP %{http_code}' "$API/api/runs/$RUN/reconciliation" | head -c 600)" ;;
  esac
  note "$1" "$REPORT"
  case $REPORT in
    *'"verdict":"PASS"'*) ;;
    *) echo "FAILED: $1"; exit 1 ;;
  esac
}
