#!/bin/bash
# Creates every topic with explicit settings. Runs inside the Kafka image; safe to repeat.
set -euo pipefail

create() {
  local topic=$1 partitions=$2
  shift 2
  local settings=()
  for setting in "$@"; do settings+=(--config "$setting"); done
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor "$REPLICATION_FACTOR" "${settings[@]}"
}

week=604800000
month=2592000000

# Keep the partition counts of these two equal to each other. Changing one later moves keys to
# other partitions, which breaks the state that is already stored.
# Each command starts a JVM, so they run two at a time.
create cdc.shop.orders 3 retention.ms=$week &
create cdc.shop.customers 3 retention.ms=$week
wait $!
create __debezium-heartbeat.cdc 1 retention.ms=$week &
create orders.enriched 3 retention.ms=$week
wait $!
# One current value per segment and window, kept forever
create orders.segment-totals-5m 3 cleanup.policy=compact &
create order-cdc.dlq 1 retention.ms=$month
wait $!
