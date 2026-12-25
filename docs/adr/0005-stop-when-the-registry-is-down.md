# 5. Separate bad records from a registry outage, and restart on failure

**Status:** accepted

## Context
Kafka Streams can send unreadable records to a dead-letter topic by itself. But a record is also unreadable
while the Schema Registry is down, and the built-in handler would move every good record out of the stream.

## Decision
`BadRecordHandler` extends the built-in handler. It continues for a bad record and stops for a registry
outage. When Kafka Streams stops for any reason, the process exits and the container is restarted.

## Consequences
- A registry outage delays data instead of losing it. Running instances cache schemas, so they notice only
  when a new schema appears.
- A processing error in our own code stops the service, and it will fail again after the restart until fixed.
  For totals that people rely on, stopping is better than skipping.
