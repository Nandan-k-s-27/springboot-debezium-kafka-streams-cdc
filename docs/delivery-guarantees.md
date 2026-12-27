# Delivery guarantees

## Step by step

| Step | Guarantee | How |
|---|---|---|
| Postgres to Kafka | At least once | Debezium resumes from its last saved log position and may send changes again |
| Kafka to Kafka, inside the service | Exactly once | Input offsets, state changes and output commit in one Kafka transaction |
| Kafka to a consumer's own system | Not covered | The consumer must be idempotent. See below |

Kafka Connect can also run source connectors with exactly-once support. Debezium says the correctness of
that path has not been fully studied, so this service removes duplicates itself.

## How duplicates are recognised

Every change gets the id `shop.orders:<primary key>:<log position>`. A resent change has the same position in
the Postgres log, so it has the same id. Ids are kept in a state store for 24 hours.

A row of a snapshot gets `:snapshot` added to its id. It carries the log position at which the snapshot began, and
the next change of the same order can have that position too. Without the addition that change would be dropped.

Those 24 hours are measured in **commit time in Postgres**, not in wall-clock time. After an outage of
three days (which the slot only survives if its limit of one day is raised) Debezium resends the last changes before
the outage, and they lie seconds before the newest change this service has seen. The window therefore has to exceed
how far Debezium can rewind, not how long an outage lasts. That is normally up to 10 seconds, the interval at which
the position is saved. A connector that is killed again before it has saved one sends its whole backlog again: in
the drills about 25 seconds of changes per kill. A resend that is more than 24 hours of commit time old is published
again on `orders.enriched`, with the same `eventId`. The totals stay right, because a resend ends with the latest
state of the order.

If the database clock runs more than one hour ahead of Kafka, the time of the Kafka record is used instead of the
commit time, because brokers reject such timestamps. `sourceCommittedAt` in the output keeps the original value.
If that clock is more than a day ahead, a change that is sent again after an outage of more than a day can appear
twice on `orders.enriched`, with the same `eventId`.

A new snapshot is different. It reads every row again under a new log position, so `orders.enriched` gets one
`SNAPSHOT` record per existing order. The totals do not change, because they are computed from the latest
state of each order.

## What a consumer must do

1. **Set `isolation.level=read_committed`.** The default also returns records of aborted transactions, and the
   guarantee is lost at the last step.
2. **Write idempotently.**

| Topic | Key | How to store it |
|---|---|---|
| `orders.enriched` | Order id | To keep every change, insert and ignore a repeated `eventId`. To keep the latest state, upsert by order id and ignore a lower `sourceLsn`. If the stored record is a `SNAPSHOT`, accept the next change whatever its `sourceLsn` |
| `orders.segment-totals-5m` | `segment@windowStart` | Upsert by key and ignore a lower `revision`. After a [rebuild](../ops/runbook.md#rebuild-from-a-new-snapshot) revisions start at 1 again, so clear the stored totals first |

A `DELETE` on `orders.enriched` carries the last values of the row.

Changes of one order arrive in order. The one exception is an order that moves to another customer: its
changes then pass through different partitions, and only `sourceLsn` gives the right order.

## What the totals mean

A total counts orders that exist now with status `PAID`, `SHIPPED` or `DELIVERED`, in the 5-minute window of
their `paid_at`, under the customer's current segment. [`db/segment-totals.sql`](../db/segment-totals.sql)
says the same in SQL, and the published totals must equal its result.

- A status change does not count an order twice.
- A cancelled or deleted order is subtracted again.
- A customer who changes segment takes earlier sales along. The source has no segment history, so any other
  rule could not be checked against it.

A window is published once event time has passed its end by one minute. If no newer event arrives, it is
published after five more quiet minutes. If a closed window changes later, a correction follows with a higher
`revision`. A window that loses all its orders is corrected to zero.

## Known limits

- **A dead broker or a killed service pauses the output, it does not corrupt it.** Transactions may stay open
  for 30 seconds (`transaction.timeout.ms`), so that they survive the failover of a broker. The price: if the
  service dies and its local state is lost too, consumers can wait up to 30 seconds for the abandoned
  transaction to be rolled back.
- **Orders and customers are separate topics.** An order can be enriched before its customer arrives. It is
  then published with segment `UNKNOWN` and that record is not sent again. The totals do correct themselves.
- **Changes missed for good.** If the replication slot is lost, a new snapshot repairs inserts and updates but
  cannot report rows deleted in the gap. The [runbook](../ops/runbook.md#rebuild-from-a-new-snapshot) has the
  procedure.
- **An interrupted first snapshot.** A connector that is restarted before its first snapshot is complete starts
  the snapshot again. Deletes in between are missed, so those orders stay in the totals until the same rebuild.
  Whether other changes can be missed too is not established.
- **A kill followed by more than two days of outage.** The ids of seen changes are then lost: a kill costs the
  local copy, and the copy in Kafka expires after about two days of real time. Changes that Debezium sends again
  can then appear twice on `orders.enriched`, with the same `eventId`. The totals stay right.
- **`TRUNCATE` is not captured.** Debezium skips it by default.
- **State grows with the number of sold orders and of windows.** Nothing expires, because any order can still
  be cancelled.
