# 5. Separate bad records from a registry outage, and restart on failure

**Status:** accepted

## Context
Kafka Streams can send unreadable records to a dead-letter topic by itself. But a record is also unreadable
while the Schema Registry is down, and the built-in handler would move every good record out of the stream.

## Decision
`BadRecordHandler` extends the built-in handler. It continues for a bad record and stops for a registry
outage. When Kafka Streams stops for any reason, the process exits and the container is restarted.

- **What counts as a bad record:** bytes that are not Avro, a schema id that the registry says it does not know
  (its own codes 40401 and 40403), and a row that does not fit our schema. A plain HTTP 404, for example from a
  proxy, counts as an outage.
- **Where a record may be skipped:** only on `cdc.shop.orders` and `cdc.shop.customers`. An unreadable record on
  an internal topic stops the service, because skipping it would leave a running total wrong for good.

## Consequences
- A registry outage delays data instead of losing it. Running instances cache schemas, so they notice only
  when a new schema appears.
- **A registry that comes back empty is not recognised.** It also answers "schema not found", so good records
  would still go to the dead-letter topic. The alert on dead letters is the safeguard.
- A value that does not fit `OrderChange.avsc` (too many digits or decimals, a year after 294247) becomes a dead
  letter. The check happens when the row is read, because a failure when writing it would stop the service.
- An unreadable record on an internal topic stops the service again after every restart, until a
  [rebuild](../../ops/runbook.md#rebuild-from-a-new-snapshot).
- A processing error in our own code stops the service, and it will fail again after the restart until fixed.
  For totals that people rely on, stopping is better than skipping.
