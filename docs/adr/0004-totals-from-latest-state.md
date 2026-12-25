# 4. Compute totals from the latest order states

**Status:** accepted

## Context
The published totals must equal a SQL query on the source. The usual Kafka Streams recipe, a windowed
aggregate over the change stream with `suppress(untilWindowCloses)`, does not achieve that:

- An order that goes from `PAID` to `SHIPPED` is counted twice, and a cancelled one is never subtracted.
- Events that arrive after a window closed are dropped. While the service catches up after an outage, its
  tasks progress at different speeds, so many events are late although nothing is wrong.
- A window closes only when a newer event arrives. The last window of a quiet segment stays unpublished.

## Decision
- Keep the latest state of each sold order in a table, join it to the customer's segment and aggregate.
  Kafka Streams then subtracts the old contribution whenever an order or a segment changes.
- Publish a window when it has closed. If it changes afterwards, publish a correction with a higher
  `revision`. A small processor, `PublishClosedWindows`, does this.
- Publish a window without waiting for a newer event once it has been quiet for five minutes.

`orders.enriched` uses a separate stream-table join. The join behind the totals may skip an intermediate
state when an order changes quickly, which is right for a total but not for a stream of every change.

## Consequences
- Consumers see one total per window in normal operation, but must accept corrections.
- State grows with the number of sold orders. It is on disk, not in memory.
- During an outage longer than the quiet period, a window can be published incomplete and corrected later.
