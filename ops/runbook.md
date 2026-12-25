# Runbook

Commands run in the repository root. `kafka-*.sh` means
`docker compose exec kafka-1 /opt/kafka/bin/kafka-*.sh --bootstrap-server localhost:29092`.

## Replication slot near its limit

The connector is not reading, and Postgres keeps its log for it. At `max_slot_wal_keep_size` (2 GB) Postgres
gives up the slot to protect its own disk.

```sql
SELECT slot_name, active, wal_status, pg_size_pretty(safe_wal_size) AS left_before_loss,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;
```

1. Get the connector running: see [Connector is not running](#connector-is-not-running).
2. If that takes longer than the space lasts and the disk has room, raise the limit. It needs no restart:
   `ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'; SELECT pg_reload_conf();`
   The compose file sets this value on the command line, which wins, so there you must change
   `MAX_SLOT_WAL_KEEP_SIZE` and restart Postgres.

## Connector is not running

```bash
curl -s localhost:8083/connectors/shop-connector/status
docker compose logs --tail 100 connect
```

- **Task `FAILED`:** fix the cause in the trace, then
  `curl -X POST "localhost:8083/connectors/shop-connector/restart?includeTasks=true&onlyFailed=true"`.
- **No connector:** `docker compose up register-connector`.
- **Slot is lost** (`wal_status = lost`, or the log says the slot was invalidated): next section.

## The slot is lost

Changes are missing. A new snapshot alone is not enough, because it cannot report rows that were deleted in
the gap. Rebuild both ends:

1. Stop the service and delete the connector:
   `docker compose stop app && curl -X DELETE localhost:8083/connectors/shop-connector`
2. Delete the connector's stored position. Easiest is a new connector name and `slot.name` in
   `connect/shop-connector.json`.
3. Drop the old slot: `SELECT pg_drop_replication_slot('shop_cdc');`
4. Delete and recreate the topics `cdc.shop.orders` and `cdc.shop.customers`
   (`docker compose up create-topics`).
5. [Reset the service](#reset-the-service), then register the connector. It takes a new snapshot.

**Never drop only the slot.** Debezium creates a new one at the current position without an error, and the
changes in between are gone. Equally, drop the slot when you delete a connector for good, or Postgres keeps
log files for it.

## Reset the service

Needed after a lost slot or an incompatible topology change. Output topics keep their old records, and
revisions start again at 1, so tell the consumers.

```bash
docker compose stop app
docker compose exec kafka-1 /opt/kafka/bin/kafka-streams-application-reset.sh \
  --bootstrap-server localhost:29092 --application-id order-cdc \
  --input-topics cdc.shop.orders,cdc.shop.customers
docker compose rm -f app && docker volume rm order-cdc_app-state
docker compose up -d app
```

The input topics keep seven days. If older customers matter, take a new snapshot as well.

## Kafka Streams is not running

```bash
curl -s localhost:8080/actuator/health/readiness
docker compose logs --tail 100 app
```

- **`REBALANCING` for minutes:** it restores state from Kafka. Wait, and check that the state volume exists.
- **Restarts again and again:** the process exits on purpose when Kafka Streams fails. The log line
  `Stream thread failed` has the cause. A Schema Registry outage is a common one: the service stops instead
  of sending good records to the dead-letter topic, and recovers by itself.

## Dead-letter records

A record on a source topic could not be read. Processing went on without it, so **the totals may now differ
from the source**.

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic order-cdc.dlq --from-beginning --isolation-level read_committed \
  --formatter-property print.headers=true --timeout-ms 5000
```

The headers name the error, topic, partition and offset. After fixing the cause, update the affected row in
Postgres (`UPDATE shop.orders SET status = status WHERE id = ...`). That creates a new change with the full row.

## Consumer lag is growing

1. Compare the change rate on the dashboard with the highest rate in [the benchmark](../docs/benchmark.md).
2. Add instances, up to the partition count (3). Give each its own state volume and its own
   `SPRING_KAFKA_STREAMS_PROPERTIES_GROUP_INSTANCE_ID`.
3. Do not add partitions to a topic in use. Keys move to other partitions and no longer meet their state.

## Latency is high

If consumer lag is low, the delay is before this service: check the connector log and the slot query above.

## Changing the topology

`topologyIsUnchanged` fails when the topology changes. Decide before accepting the new description:

| Change | What to do |
|---|---|
| Stateless step added or removed, names of stores and repartition topics unchanged | Deploy. State is kept |
| Compatible change of a schema in `src/main/avro` | Deploy. CI checks compatibility |
| Store or repartition topic renamed or added, window size or dedupe retention changed | The new store starts empty. [Reset the service](#reset-the-service), or run the new version beside the old one under a new `application-id` and output topics |

Then update the file: `./gradlew test -PupdateTopology=true`.

## Failure drills

`./gradlew drill --args="1 2 4 6"` runs against the compose stack and compares the published totals with SQL
after each drill.

| # | Drill | Needs |
|---|---|---|
| 1 | Kill the service 10 times under load | |
| 2 | Kill the connector 3 times under load | |
| 3 | Stop one of three brokers | `compose.ha.yaml` |
| 4 | Send bytes that are not Avro | |
| 5 | Keep the connector down until the slot alert fires | `--profile observability` |
| 6 | Lose the service's local state | |

For drill 3, start from an empty stack, and set the same variable for the drill:

```bash
docker compose down -v                                  # deletes the demo data
export COMPOSE_FILE=compose.yaml:compose.ha.yaml        # on Windows use ; instead of :
docker compose up -d && ./gradlew drill --args="3"
```
