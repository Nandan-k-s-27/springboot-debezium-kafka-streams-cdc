#!/bin/bash
# Creates the connector, or updates it if it exists, and waits until its task runs.
set -euo pipefail

url="${CONNECT_URL:-http://connect:8083}/connectors/shop-connector"
request() { curl -sS --fail-with-body --retry 10 --retry-delay 3 --retry-all-errors "$@"; echo; }

request -X PUT -H 'Content-Type: application/json' --data @"${1:-/connect/shop-connector.json}" "$url/config"
# A task that failed earlier stays failed until it is restarted, even with a corrected setup
request -X POST "$url/restart?includeTasks=true&onlyFailed=true"

failed=0
for _ in $(seq 60); do
  status=$(curl -s "$url/status" || true)
  case "$status" in
    *'"tasks":[{'*'"state":"RUNNING"'*) echo "connector is running"; exit 0 ;;
    # The status is stored in Kafka and can still be the old one for a moment
    *'"state":"FAILED"'*) failed=$((failed + 1)) ;;
    *) failed=0 ;;
  esac
  if [ "$failed" -ge 10 ]; then break; fi
  sleep 1
done
echo "connector is not running: $status" >&2
exit 1
