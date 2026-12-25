# 1. Read the Postgres log with Debezium

**Status:** accepted

## Context
Other teams need every change to orders within a second or two. The order system cannot be changed much.

## Decision
Debezium reads the Postgres write-ahead log through a logical replication slot.

## Alternatives
- **Polling with a timestamp column:** misses deletes and any state between two polls, and loads the database.
- **Writing to Postgres and Kafka from the application:** one write can fail after the other succeeded, and
  the two then disagree for good.
- **Outbox table:** the better choice for publishing business events with a designed contract, because
  consumers are not tied to the table layout. It needs a change in every writing application. Here the
  consumers want row changes, and this service already hides the table layout behind its own output schemas.

## Consequences
- The service depends on the source's column names. A missing column sends records to the dead-letter topic.
- An unread slot keeps log files on the source. See [ADR 2](0002-limit-replication-slot.md).
