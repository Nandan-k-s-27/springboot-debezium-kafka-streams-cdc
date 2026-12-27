# Runbook

Commands run in the repository root. In Git Bash on Windows, first run `export MSYS_NO_PATHCONV=1`, or it turns
`/opt/kafka` into a Windows path. `kafka-*.sh` means the command below. It runs in a container of its own,
because a second JVM can use up the memory of the broker's container.

```bash
docker compose run --rm -T --no-deps -e KAFKA_HEAP_OPTS=-Xmx128m \
  --entrypoint /opt/kafka/bin/kafka-<name>.sh create-topics --bootstrap-server kafka-1:29092 <options>
```

**Nobody is notified of an alert.** The stack has no Alertmanager, so alerts only show on
<http://localhost:9090/alerts>. Connect one before you rely on them.

## Replication slot near its limit

The connector is not reading, and Postgres keeps its log for it. At `max_slot_wal_keep_size` (2 GB) Postgres
gives up the slot to protect its own disk. **It also gives up a slot that nobody has read for one day**, whatever
its size (`idle_replication_slot_timeout`).

```sql
SELECT slot_name, active, wal_status, pg_size_pretty(safe_wal_size) AS left_before_loss,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;
```

1. Get the connector running: see [Connector is not running](#connector-is-not-running).
2. If that takes longer than the space lasts and the disk has room, raise the limit. It needs no restart:
   `ALTER SYSTEM SET max_slot_wal_keep_size = '10GB'; SELECT pg_reload_conf();`
   The compose file sets this value on the command line, which wins. There, set `MAX_SLOT_WAL_KEEP_SIZE` in
   `.env` and run `docker compose up -d postgres`. A plain restart would keep the old value.
3. If the connector may stay down for a day, raise `idle_replication_slot_timeout` as well. It is on the same
   command line in `compose.yaml`.

## Connector is not running

```bash
curl -s localhost:8083/connectors/shop-connector/status
docker compose logs --tail 100 connect
```

- **Task `FAILED`:** fix the cause in the trace, then
  `curl -X POST "localhost:8083/connectors/shop-connector/restart?includeTasks=true&onlyFailed=true"`.
  This is also needed after a longer outage of the Schema Registry. The connector retries for a few minutes, at
  most about 9, and then fails.
- **No connector:** `docker compose run --rm -T --no-deps register-connector`.
- **Slot is lost** (`wal_status = lost`, or the log says the slot was invalidated):
  [rebuild](#rebuild-from-a-new-snapshot).
- **The first snapshot was not complete** when the connector stopped: also a
  [rebuild](#rebuild-from-a-new-snapshot), even if the connector runs again.

## Connector is blocked

The connector sends a heartbeat every 10 seconds, also when no order changes. None has arrived for 10 minutes,
although the connector may still say `RUNNING`. Postgres keeps its log all that time.

1. Look at the status and the log as in [Connector is not running](#connector-is-not-running).
2. Compare the topics with `scripts/create-topics.sh`. If one is missing, the connector waits for it without
   failing. Create it with `docker compose run --rm -T --no-deps create-topics`.
3. If the log shows a snapshot that is still working, let it finish. **Do not restart the connector during its
   first snapshot**, or a [rebuild](#rebuild-from-a-new-snapshot) is needed.
4. Otherwise `docker compose restart connect`. Changes that are sent again do no harm.

## Rebuild from a new snapshot

`scripts/rebuild.sh` is the only procedure for this. It takes a new snapshot of the source and computes
everything behind it again. Use it when:

- **The slot is lost.** Changes are missing. A new snapshot alone would not tell the service which rows were
  deleted in the gap, so its state has to go as well.
- **Connect was restarted, or the connector failed, before its first snapshot was complete.** It starts the
  snapshot again by itself, but rows deleted in between stay in the totals.
- **The service was down for more than 7 days.** The input topics keep 7 days, so it has missed changes.
- **A change needs it:** see [Changing the topology](#changing-the-topology).
- **An internal topic has an unreadable record:** see
  [Kafka Streams is not running](#kafka-streams-is-not-running).

CI rehearses the script on a small database (`.github/workflows/drills.yml`): the slot is dropped, orders are
deleted unseen, and the totals must be right afterwards. It runs there with `--yes`, so the questions are not
covered, and neither is a large database. Try it on a copy before you need it in production.

1. **Stop the consumers of `orders.segment-totals-5m`.** Revisions start at 1 again, so with the rule "ignore a
   lower revision" they would reject every new total.
2. If a new version of the service is the reason, build it now, but do not start it:
   `./gradlew bootJar && docker compose build app`. The old version first reads what is left.
3. Run `scripts/rebuild.sh`, on Windows in Git Bash. It says what it deletes, asks before it does so, and shows
   the lag of the service. With `--yes` it asks nothing and stops if the lag does not reach 0 in 10 minutes.
4. If it stops with an error, fix the cause and run it again. Do not start the connector or the service by hand
   in between.
5. **Clear the consumers' copy of the totals**, let them read the topic from the start, and start them.

`orders.enriched` is kept. It gets one `SNAPSHOT` record per existing order, but no `DELETE` for an order that
was deleted in the gap.

**Never drop only the slot.** Debezium then fails with "no longer available on the server", because its stored
position is older than the new slot. If the stored position is deleted as well but the service keeps its state,
deleted rows stay in the totals. Equally, drop the slot when you delete a connector for good, or Postgres keeps
log files for it.

## Kafka Streams is not running

```bash
curl -s localhost:8080/actuator/health/readiness
docker compose logs --tail 100 app
```

- **`REBALANCING` for minutes:** it restores its state from Kafka. That is normal after a kill or a crash: with
  exactly-once, Kafka Streams then deletes the local state and reads all of it again. The time grows with the
  state. The volume saves this only after a clean stop.
- **Restarts again and again:** the process exits on purpose when Kafka Streams fails. The log line
  `Stream thread failed` has the cause. A Schema Registry outage is a common one: the service stops instead
  of sending good records to the dead-letter topic, and recovers by itself.
- **An unreadable record on an internal topic** (`order-cdc-...`) also stops it on purpose, again after every
  restart, because skipping it would leave a total wrong for good. The exception does not name the topic or the
  offset. Find the topic from the cause in the log, or from the lag that does not move
  (`kafka-consumer-groups.sh --describe --group order-cdc`). The way out is a
  [rebuild](#rebuild-from-a-new-snapshot).
- **It was down for more than 7 days:** do not just start it. It needs a [rebuild](#rebuild-from-a-new-snapshot).

## Dead-letter records

A record on a source topic could not be read. Processing went on without it, so **the totals may now differ
from the source**.

```bash
docker compose run --rm -T --no-deps -e KAFKA_HEAP_OPTS=-Xmx128m \
  --entrypoint /opt/kafka/bin/kafka-console-consumer.sh create-topics --bootstrap-server kafka-1:29092 \
  --topic order-cdc.dlq --from-beginning --isolation-level read_committed \
  --formatter-property print.headers=true --timeout-ms 5000
```

The headers name the error, topic, partition and offset. After fixing the cause, update the affected row in
Postgres (`UPDATE shop.orders SET status = status WHERE id = ...`). That creates a new change with the full row.

If the `UPDATE` changes 0 rows, the order has been deleted and the service has missed that. Create the row again
and delete it in one transaction, so that the service gets a new `DELETE`:

```sql
BEGIN;
INSERT INTO shop.orders (id, customer_id, amount) OVERRIDING SYSTEM VALUE
VALUES (<id>, <id of an existing customer>, 0);
DELETE FROM shop.orders WHERE id = <id>;
COMMIT;
```

If many good records arrive here with "schema not found", the Schema Registry has probably lost its schemas:
see [ADR 5](../docs/adr/0005-stop-when-the-registry-is-down.md). Stop the service until the registry is repaired.

## Consumer lag is growing

1. Compare the change rate on the dashboard with the highest rate in [the benchmark](../docs/benchmark.md).
2. Add instances, up to the partition count (3). Give each its own state volume and its own
   `SPRING_KAFKA_STREAMS_PROPERTIES_GROUP_INSTANCE_ID`.
3. Do not add partitions to a topic in use. Keys move to other partitions and no longer meet their state.

## Latency is high

If consumer lag is low, the delay is before this service: check the connector log and the slot query above.

## Monitoring is blind

Metrics are missing, so other alerts would stay quiet whatever happens. The labels of the alert say which:

| Label | Meaning | What to do |
|---|---|---|
| `job` | The exporter is down, or `postgres-exporter` cannot reach Postgres | Read the log of the exporter, then of Postgres or Kafka |
| `slot_name` | The slot does not exist, or its exporter is down | Check with the slot query [above](#replication-slot-near-its-limit). Without a slot, [rebuild](#rebuild-from-a-new-snapshot) |
| `consumergroup` | Kafka does not know the service's consumer group, or `kafka-exporter` is down | Check that the service runs. If it was down for a long time, [rebuild](#rebuild-from-a-new-snapshot) |

## Updating an existing database

`db/schema.sql` runs only when the Postgres volume is empty. A database created with an older version of it
needs this once. The `ALTER TABLE` fails if an order already has an infinite `created_at`; correct that row first.

```sql
BEGIN;
REVOKE SELECT ON shop.customers FROM debezium;
GRANT SELECT (id, segment, country, created_at) ON shop.customers TO debezium;
ALTER TABLE shop.orders ADD CHECK (isfinite(created_at));
COMMIT;
```

Then apply the connector's settings: `docker compose run --rm -T --no-deps register-connector`.

- **The service needs another customer column:** add it to `column.include.list` in `connect/shop-connector.json`
  and to the `GRANT` in `db/schema.sql`, and run the same `GRANT` on the existing database.
- **Do not set `snapshot.locking.mode` to `shared`.** `LOCK TABLE` needs more rights than the `debezium` user has:
  it may read only some columns of `shop.customers`.

## Updating an existing stack

A stack with data from before 26 December 2026 needs one [rebuild](#rebuild-from-a-new-snapshot) with the new
version of the service. Since then, the join of orders and customers compares event ids instead of whole records.
Without the rebuild, existing orders do not follow a customer that changes its segment. A demo stack can be
emptied instead: `docker compose down -v`.

Going back to an older version needs a rebuild as well.

## Changing the topology

`topologyIsUnchanged` fails when the topology changes. Decide before accepting the new description:

| Change | What to do |
|---|---|
| Stateless step added or removed, names of stores and repartition topics unchanged | Deploy. State is kept |
| Compatible change of a schema in `src/main/avro` | Deploy. CI checks compatibility |
| Store or repartition topic renamed or added, window size or dedupe retention changed | The new store starts empty. [Rebuild](#rebuild-from-a-new-snapshot), or run the new version beside the old one under a new `application-id` and output topics |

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
