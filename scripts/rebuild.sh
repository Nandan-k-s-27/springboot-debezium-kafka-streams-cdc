#!/bin/bash
# Rebuilds everything behind Postgres: a new replication slot, a new snapshot, empty state and new
# totals. ops/runbook.md says when that is needed, and what to do with the consumers first.
#
# Deletes the connector's position, the slot, the service's position and state, and the topic
# orders.segment-totals-5m. Only reads the source tables.
#
# Stops at the first error. Then fix the cause and run it again: it starts from the top, and every
# step accepts that an earlier run has already done it.
#
# Usage: scripts/rebuild.sh [--yes]     --yes asks nothing
# With three brokers, set COMPOSE_FILE as for the drills.
set -euo pipefail
# Git Bash would turn /opt/kafka/... into a Windows path. This also stops it from translating
# "-o /dev/null" for curl, so output is thrown away with > instead.
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

yes=false
case "$#:${1:-}" in
  0:) ;;
  1:--yes) yes=true ;;
  *) echo "usage: scripts/rebuild.sh [--yes]" >&2; exit 2 ;;
esac

step="Checking the stack"
advice="This run has changed nothing. If an earlier run got as far as deleting the connector's position,
do not start the connector or the service by hand."

say() { printf '\n== %s\n' "$1"; step=$1; }
die() { echo "$*" >&2; exit 1; }

finish() {
  local code=$?
  if [ "$code" -ne 0 ]; then
    printf '\nSTOPPED at: %s\n%s\n' "$step" "$advice" >&2
  fi
}
trap finish EXIT

# --- Helpers. "timeout" is only for a Docker that hangs. The tools have shorter limits themselves.

# retry <seconds> <command...>: repeats until it succeeds, then prints what it said
retry() {
  local end=$((SECONDS + $1)) output
  shift
  until output=$("$@" 2>&1); do
    if [ "$SECONDS" -ge "$end" ]; then
      echo "$output" >&2
      return 1
    fi
    sleep 3
  done
  if [ -n "$output" ]; then echo "$output"; fi
}

request() { curl -sS --fail-with-body --max-time 100 "$@"; }

sql() {
  timeout 60 docker compose exec -T postgres \
    psql -U postgres -d shop -v ON_ERROR_STOP=1 -qAtc "$1" </dev/null
}

# In a container of its own: inside the broker's, a second JVM can use up the broker's memory
kafka_tool() {
  local tool=$1
  shift
  timeout 300 docker compose run --rm -T --no-deps -e KAFKA_HEAP_OPTS=-Xmx128m \
    --entrypoint "/opt/kafka/bin/$tool.sh" create-topics --bootstrap-server kafka-1:29092 "$@" \
    </dev/null
}

# 0 for "yes", 2 for an empty line, 1 for anything else, no terminal or no answer in 30 minutes
confirm() {
  local answer
  read -r -t 1800 -p "$1 " answer || return 1
  case "$answer" in
    yes) return 0 ;;
    "") return 2 ;;
    *) return 1 ;;
  esac
}

connector_has_no_tasks() { [ "$(request "$connector/tasks")" = "[]" ]; }

lag_table() { kafka_tool kafka-consumer-groups --describe --group order-cdc; }

# Reads the lag table. A partition that never had a record has no position ("-") and counts as read.
everything_is_read() {
  awk '
    $1 == "GROUP" { for (i = 1; i <= NF; i++) column[$i] = i; next }
    !("LAG" in column) { next }
    $(column["TOPIC"]) ~ /^cdc\.shop\.(orders|customers)$/ {
      if (!seen[$(column["TOPIC"])]++) topics++
      lag = $(column["LAG"])
      if (lag != "0" && !(lag == "-" && $(column["LOG-END-OFFSET"]) == "0")) behind = 1
    }
    END { exit (behind || topics < 2) }'
}

old_topics_are_gone() {
  local topics
  topics=$(kafka_tool kafka-topics --list) || return 1
  ! grep -E '^(orders\.segment-totals-5m|order-cdc-.*)$' <<<"$topics"
}

running_apps() {
  timeout 60 docker ps -q --filter "label=com.docker.compose.project=$project" \
    --filter label=com.docker.compose.service=app
}

# Until a finished position is saved, a restart of Connect would take the snapshot again
snapshot_is_saved() {
  local offsets
  offsets=$(request "$connector/offsets") || return 1
  grep -q '"lsn"' <<<"$offsets" && ! grep -qE '"snapshot_completed" *: *false' <<<"$offsets"
}

app_is_ready() {
  local address
  address=$(timeout 30 docker compose port app 8080) || return 1
  curl -sS --fail --max-time 5 "http://$address/actuator/health/readiness"
}

# --- Checks that change nothing

address=$(timeout 60 docker compose port connect 8083) ||
  die "Kafka Connect does not run. Start it: docker compose up -d connect"
connector="http://$address/connectors/shop-connector"
retry 60 request "$connector" >/dev/null ||
  die "Kafka Connect does not answer, or has no connector. Create it:" \
    "docker compose run --rm -T --no-deps register-connector"
retry 30 sql "SELECT 1" >/dev/null || die "Postgres does not answer."
topics=$(kafka_tool kafka-topics --list) || die "Kafka does not answer."
for topic in cdc.shop.orders cdc.shop.customers; do
  grep -qxF "$topic" <<<"$topics" ||
    die "Topic $topic is missing. Run: docker compose run --rm -T --no-deps create-topics"
done
project=$(timeout 60 docker compose config | sed -n 's/^name: *//p' | tr -d "\"'\r")
[ -n "$project" ] || die "The name of the compose project is unknown."
volume="${project}_app-state"

cat <<TEXT
This deletes, in the compose project "$project":
  - the position of the connector, and the replication slot shop_cdc
  - the position, the internal topics and the volume $volume of the service
  - the topic orders.segment-totals-5m
Then a new snapshot reads all orders and customers again.

First stop the consumers of orders.segment-totals-5m, and any further instance of the service.
See "Rebuild from a new snapshot" in ops/runbook.md.
TEXT
if ! $yes; then
  confirm "Type yes to go on:" || die "Not confirmed."
fi

# --- 1. No new changes from Postgres

say "Stopping the connector"
advice="This run has only stopped the connector. If no earlier run got further than this, undo it with
  curl -X PUT $connector/resume
Otherwise run this script again."
retry 60 request -X PUT "$connector/stop"
# The connector stays registered but gets no task any more, even if Connect restarts
retry 120 connector_has_no_tasks

# --- 2. The service reads what is left. Before anything is deleted, so that "no" is still possible.

say "Waiting until the service has read all changes"
if $yes; then
  end=$((SECONDS + 600))
  until table=$(lag_table) && everything_is_read <<<"$table"; do
    if [ "$SECONDS" -ge "$end" ]; then
      echo "$table"
      die "After 10 minutes the service has still not read everything, or its lag is unknown." \
        "Without --yes you can decide to go on anyway."
    fi
    sleep 5
  done
  echo "$table"
else
  echo "LAG should be 0 for cdc.shop.orders and cdc.shop.customers. Changes not read by now will be"
  echo "missing on orders.enriched. The totals will be right in any case."
  while true; do
    lag_table
    answer=0
    confirm "Type yes to go on, no to stop, or press Enter to look again:" || answer=$?
    case "$answer" in
      0) break ;;
      1) die "Not confirmed." ;;
    esac
  done
fi

say "Deleting the connector's position"
advice="The rebuild is not complete. Fix the cause, then run this script again. Until it has succeeded,
do not start the connector or the service by hand: changes could be lost without an error."
# Refused with an error until the task has really stopped
retry 120 request -X DELETE "$connector/offsets"

# --- 3. to 7. Empty the service

say "Stopping the service"
timeout 120 docker compose stop app
# The reset below removes members of the group by force. A running one would come back.
running=$(running_apps)
[ -z "$running" ] || die "The service still runs in container $running."

say "Dropping the replication slot"
# With the old slot and no position, Debezium would take a snapshot but skip the changes between the
# slot and now. A new slot fits its snapshot exactly. Refused while a connection still uses the slot.
retry 90 sql "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
              WHERE slot_name = 'shop_cdc'"

say "Resetting the service's position and deleting its internal topics"
# --to-latest: the snapshot delivers every row again, so old records must not be read a second time.
# --force: the stopped service is still a member of the group, because its member id is fixed.
retry 120 kafka_tool kafka-streams-application-reset --application-id order-cdc \
  --input-topics cdc.shop.orders,cdc.shop.customers --to-latest --force

say "Emptying orders.segment-totals-5m"
# Otherwise a window that has no orders any more would keep its old total for good
retry 60 kafka_tool kafka-topics --delete --if-exists --topic orders.segment-totals-5m
# Deleting takes a moment, and create-topics skips a topic that still exists
retry 120 old_topics_are_gone
timeout 300 docker compose run --rm -T --no-deps create-topics </dev/null
topics=$(kafka_tool kafka-topics --list)
grep -qxF orders.segment-totals-5m <<<"$topics" || die "orders.segment-totals-5m was not created."

say "Deleting the local state and starting the service"
timeout 60 docker compose rm -f app
# With -f a missing volume is no error, but one that is still in use is
timeout 60 docker volume rm -f "$volume"
timeout 300 docker compose up -d --no-deps app
retry 360 app_is_ready >/dev/null ||
  die "The service is not ready. See: docker compose logs --tail 100 app"

# --- 8. The new snapshot

say "Starting the connector"
# Before it resumes: changed settings restart the task, which would interrupt the snapshot
retry 60 request -X PUT -H 'Content-Type: application/json' --data @connect/shop-connector.json \
  "$connector/config" >/dev/null
# The container's clock, because the one of the Docker VM can differ from this computer's
since=$(timeout 60 docker compose exec -T connect date -u +%Y-%m-%dT%H:%M:%SZ </dev/null)
retry 60 request -X PUT "$connector/resume"
timeout 300 docker compose run --rm -T --no-deps register-connector </dev/null

say "Waiting for the snapshot, for at most 60 minutes"
end=$((SECONDS + 3600))
while true; do
  log=$(timeout 60 docker compose logs --no-color --since "$since" connect) || log=
  # A second attempt can miss changes that were made during the first one
  if [ "$(grep -cF 'Snapshot step 1 - Preparing' <<<"$log")" -gt 1 ]; then
    die "The snapshot was interrupted and has started again."
  fi
  if grep -qF 'Snapshot ended with SnapshotResult [status=COMPLETED' <<<"$log" && snapshot_is_saved; then
    break
  fi
  status=$(request "$connector/status") || status=
  case "$status" in
    *'"state":"FAILED"'*) die "The connector has failed: $status" ;;
  esac
  if [ "$SECONDS" -ge "$end" ]; then
    advice="Look at the log of connect first. If the snapshot is still working, let it finish. The rebuild
is complete when the log says \"Snapshot ended with SnapshotResult [status=COMPLETED\", after one single
start, and $connector/offsets shows an lsn without \"snapshot_completed\":false.
Otherwise run this script again."
    die "The snapshot has not finished in time."
  fi
  sleep 5
done

say "Done"
echo "The snapshot is complete. The service publishes the totals again, starting with revision 1."
echo "Now clear the consumers' copies of the totals and start them. See ops/runbook.md."
