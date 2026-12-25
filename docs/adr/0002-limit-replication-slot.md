# 2. Limit how much log a stopped connector can hold back

**Status:** accepted

## Context
Postgres keeps its log until the connector has read it. A stopped connector can fill the disk and take down
the order system.

## Decision
`max_slot_wal_keep_size=2GB` and `idle_replication_slot_timeout=1d`. Beyond either limit Postgres gives up the
slot. An alert fires when less than 1 GB is left.

## Consequences
- The source database is safe. The price is a rebuild with a new snapshot after a long outage, and deletes
  made in the gap are only repaired by that rebuild (see the
  [runbook](../../ops/runbook.md#rebuild-from-a-new-snapshot)).
- 2 GB suits this demo. In production, set it to the peak log volume per hour times the hours you need to
  react, and below the free disk space.
