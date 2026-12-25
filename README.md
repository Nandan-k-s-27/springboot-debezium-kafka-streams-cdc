# Exactly-Once CDC Service in Java

An order system stores its data in Postgres. Other teams need every change within a second or two, joined to
customer data, with running totals they can trust. Polling is slow and misses deletes. Writing to Postgres
and Kafka from the application lets the two disagree.

This service reads the database's own transaction log instead. Debezium streams the changes into Kafka, and a
Kafka Streams topology removes duplicates, enriches and aggregates them under exactly-once processing.

**The claim it is built to prove:** kill the service and the connector at random under load, and the published
totals still equal a SQL query on the source.

## Architecture

```mermaid
flowchart LR
  PG[("Postgres<br/>shop.orders, shop.customers")] -->|"transaction log"| DZ["Debezium on<br/>Kafka Connect"]
  DZ --> K1[["cdc.shop.orders"]]
  DZ --> K2[["cdc.shop.customers"]]
  SR["Schema Registry"] -.->|"Avro schemas"| DZ
  subgraph app["Spring Boot service"]
    D["Drop duplicates<br/>by log position"] --> J["Join customer"]
    D --> L["Latest state of<br/>each sold order"] --> W["5-minute totals<br/>per segment"]
  end
  K1 --> D
  K2 --> J
  K2 --> W
  J --> O1[["orders.enriched"]]
  W --> O2[["orders.segment-totals-5m"]]
  app -.->|"unreadable records"| DLQ[["order-cdc.dlq"]]
```

| Output | Content |
|---|---|
| `orders.enriched` | Every insert, update and delete, once, with the customer's segment and country |
| `orders.segment-totals-5m` | Orders and amount sold per segment and 5-minute window. A later change to a closed window follows as a numbered correction |

**Consumers must set `isolation.level=read_committed`** and write idempotently. What is guaranteed at each step,
and what is not: [docs/delivery-guarantees.md](docs/delivery-guarantees.md).

## Run it

You need Docker with about 2.5 GB of free memory, and any JDK from 17 up to start Gradle, which downloads
Java 25 by itself.

```bash
cp .env.example .env            # then set the passwords
./gradlew bootJar
docker compose up -d --build
```

Watch both outputs while a load runs:

```bash
docker compose exec postgres pgbench -U postgres --no-vacuum --file=/db/load.sql \
  --define=backdate=30 --rate=100 --client=8 --time=60 shop

docker compose exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka-1:29092 --topic orders.segment-totals-5m --from-beginning \
  --isolation-level read_committed --property schema.registry.url=http://localhost:8081
```

`docker compose --profile observability up -d` adds Prometheus, alert rules and a Grafana dashboard on
<http://localhost:3000>. There is no Alertmanager, so nobody is notified of an alert. If a port is taken, set
another one in `.env`.

## Tests

| Level | Command | What it covers |
|---|---|---|
| Topology, layering | `./gradlew test` | Duplicates, deletes, unknown and late customers, status changes, late orders, window limits, bad records. No containers |
| Integration | `./gradlew integrationTest` | SQL statement to output topic, on real Postgres, Debezium, Kafka and Schema Registry |
| Failure drills | `./gradlew drill --args="1 2 4 6"` | Kills under load on the compose stack, then totals compared with SQL |

Drill 5 needs the `observability` profile. Drill 3 needs three brokers, on an empty stack and with about 3 GB
of memory: `docker compose down -v`, then
`docker compose -f compose.yaml -f compose.ha.yaml up -d --build`.

## What was measured

On one laptop with 8 GB of RAM that ran everything at once, on 23 December 2026. Details, conditions and limits:
[docs/benchmark.md](docs/benchmark.md).

| Question | Answer |
|---|---|
| Totals after 10 kills of the service | Equal to SQL. No change lost or repeated. Not proven that the last kill was under load |
| Totals after 3 kills of the connector | Equal to SQL. 22,281 duplicates came in, none went out |
| Latency from commit to consumer, at 290 changes per second | p50 444 ms, p95 729 ms, p99 1.2 s |
| Highest steady rate seen | About 1,100 changes per second |
| Price of exactly-once | 150 to 250 ms at the median, compared with at-least-once |
| Pause when one of three brokers dies | 10 to 18 seconds, then it continues without the broker |

All but the last row were measured before the transaction timeout was raised from 10 to 30 seconds. Repeating them
is still open. A repeat of drill 4 gave up waiting for the dead letter on the overloaded laptop, cause unknown.
The integration tests did pass after that change, 7 of 7, in GitHub CI on 25 December 2026 (UTC).

## A three-minute demo

1. **Start it** as shown above and leave the totals consumer open in a second terminal.
2. **Kill the connector under load:** `./gradlew drill --args="2"`. The last lines show how many duplicates came
   in, that none went out, and that the totals equal SQL.
3. **Check it yourself:** compare the consumer's highest revision per window with
   `docker compose exec postgres psql -U postgres -d shop -f /db/segment-totals.sql`.

## Decisions worth a look

- [Plain string keys, and deletes that carry data](docs/adr/0003-record-format.md): why Avro keys silently
  break the join.
- [Totals from the latest order states](docs/adr/0004-totals-from-latest-state.md): why
  `suppress(untilWindowCloses)` loses data after an outage.
- [Stop when the registry is down](docs/adr/0005-stop-when-the-registry-is-down.md): why the built-in
  dead-letter handler alone is dangerous.
- All of them: [docs/adr](docs/adr). Operations: [ops/runbook.md](ops/runbook.md).

## Versions

Java 25, Spring Boot 4.2.1, Kafka and Kafka Streams 4.4.0 (KRaft), Debezium 3.8.0.Final, PostgreSQL 18.7,
Confluent Schema Registry and serdes 8.4.1, Avro 1.12.2, Testcontainers 2.0.5.

## What I would change next

- Run Kafka Connect with exactly-once source support and measure how many duplicates remain.
- Publish business events from an outbox table, so that consumers do not depend on the order table.
- Expire old orders and windows from the state once the business can say when an order is final.
