# 3. Plain string keys, and deletes that carry data

**Status:** accepted

## Context
Two common connector settings cause errors that no log line reports.

**Avro keys.** Connect picks the partition from the key's bytes, and an Avro key contains a schema id. Kafka
Streams, reading the key as a string, would send the same customer to a different partition. The join between
orders and customers would then find nothing for most orders.

**Tombstones for deletes.** Debezium's default passes on a delete as a record without a value. It has no log
position, so a resent delete cannot be recognised, and it does not say which customer or amount is gone.

## Decision
- Extract the `id` column and write it as a plain string key. Values stay Avro.
- `delete.tombstone.handling.mode=rewrite`, so a delete arrives as a record with position and commit time.
- `REPLICA IDENTITY FULL` on `shop.orders`, so the delete includes the last values. `shop.customers` keeps
  the default, because only the key of a deleted customer is needed.

## Consequences
- Updates and deletes of orders write more log on the source: the old row as well as the new one.
- The two source topics must not be compacted. Without tombstones, compaction would keep deleted rows.
