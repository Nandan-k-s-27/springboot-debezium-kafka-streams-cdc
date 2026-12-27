# Exactly-Once CDC Service in Java

[![ci](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/workflows/ci.yml)

An order system stores its data in Postgres. Other teams need every change within a second or two, joined to
customer data, with running totals they can trust. Polling is slow and misses deletes. Writing to Postgres
and Kafka from the application lets the two disagree.

This service reads the database's own transaction log instead. Debezium streams the changes into Kafka, and a
Kafka Streams topology removes duplicates, enriches and aggregates them under exactly-once processing.

**The claim it is built to prove:** kill the service and the connector at random under load, and the published
totals still equal a SQL query on the source. CI repeats that proof on a real stack.

## Contents

- [Architecture](#architecture)
- [What it publishes](#what-it-publishes)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Tests](#tests)
- [What was measured](#what-was-measured)
- [Operations](#operations)
- [Before production](#before-production)
- [Project layout](#project-layout)
- [Development](#development)
- [Design decisions](#design-decisions)
- [Known limits](#known-limits)
- [Troubleshooting](#troubleshooting)
- [License](#license)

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

1. **Capture.** Debezium reads committed changes from the Postgres log. It passes on only the customer columns the
   service needs: names and emails never reach Kafka.
2. **Remove duplicates.** After a crash Debezium sends some changes again. Each change has an id made from its log
   position, and the service forwards every id once.
3. **Enrich.** Each change is joined to the customer as known at that moment.
4. **Aggregate.** Totals come from the latest state of each order. A cancelled or deleted order is subtracted again,
   and an order moves with its customer when the segment changes.
5. **Publish.** Input positions, state and output commit in one Kafka transaction.

| Failure | What happens |
|---|---|
| Service or connector killed | It restarts and continues. Nothing is lost or published twice. The exception is a connector killed during its first snapshot, which needs a [rebuild](ops/runbook.md#rebuild-from-a-new-snapshot) |
| Unreadable record from Postgres | It goes to `order-cdc.dlq`, and processing continues |
| Schema Registry down | The service stops and restarts until the registry is back, instead of throwing good records away |
| Connector down for long | Postgres keeps its log for it, up to 2 GB and for at most one day. An alert fires after 2 minutes, another when less than 1 GB is left |
| Replication slot lost | [`scripts/rebuild.sh`](scripts/rebuild.sh) takes a new snapshot and computes everything again |

What is guaranteed at each step, and what is not: [docs/delivery-guarantees.md](docs/delivery-guarantees.md).

## What it publishes

| Topic | Key | Content |
|---|---|---|
| `orders.enriched` | Order id | Every insert, update and delete, once, with the customer's segment and country |
| `orders.segment-totals-5m` | `segment@windowStart` | Orders and amount sold per segment and 5-minute window. A later change to a closed window follows as a numbered correction |

Values are Avro. The schemas are [`EnrichedOrder`](src/main/avro/EnrichedOrder.avsc) and
[`SegmentTotal`](src/main/avro/SegmentTotal.avsc). With the types decoded, a total reads like this:

```json
{
  "segment": "PREMIUM",
  "windowStart": "2026-01-01T10:00:00Z",
  "windowEnd": "2026-01-01T10:05:00Z",
  "orderCount": 42,
  "totalAmount": "10318.50",
  "revision": 1
}
```

**Rules for consumers**

- **Set `isolation.level=read_committed`.** Otherwise you also see records of aborted transactions.
- **Write idempotently.** Ignore a repeated `eventId`. For totals, upsert by key and ignore a lower `revision`.
- **Clear your totals after a rebuild,** because revisions then start at 1 again.

## Quick start

You need Docker with about 2.5 GB of free memory, and any JDK from 17 up to start Gradle, which downloads
Java 25 by itself. On Windows, run the commands in Git Bash.

```bash
cp .env.example .env            # then set the passwords
./gradlew bootJar
docker compose up -d --build
curl localhost:8080/actuator/health/readiness    # "UP" once it processes records
```

Create some load, and watch the totals in a second terminal:

```bash
docker compose exec postgres pgbench -U postgres --no-vacuum --file=/db/load.sql \
  --define=backdate=30 --rate=100 --client=8 --time=60 shop
```

```bash
docker compose exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka-1:29092 --topic orders.segment-totals-5m --from-beginning \
  --isolation-level read_committed --property schema.registry.url=http://localhost:8081
```

Compare them with the source. The highest revision per window must match:

```bash
docker compose exec postgres psql -U postgres -d shop -f /db/segment-totals.sql
```

Then try to break it. The last lines show how many duplicates came in, that none went out, and whether the totals
equal SQL:

```bash
./gradlew drill --args="2"      # kills the connector three times under load
```

`docker compose --profile observability up -d` adds Prometheus and Grafana. `docker compose down` stops everything,
and `docker compose down -v` also deletes the data.

| Address | What |
|---|---|
| <http://localhost:8080/actuator/health> | Service health. Metrics are on `/actuator/prometheus` |
| <http://localhost:8081> | Schema Registry |
| <http://localhost:8083/connectors> | Kafka Connect |
| <http://localhost:9090/alerts> | Prometheus alerts, with the `observability` profile |
| <http://localhost:3000> | Grafana dashboard, with the `observability` profile |
| `localhost:5432`, `localhost:9092` | Postgres and Kafka |

All ports are open on your machine only. If one is taken, set another in `.env`.

## Configuration

**The service** reads environment variables. The defaults suit a service started outside Docker.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka brokers |
| `SCHEMA_REGISTRY_URL` | `http://localhost:8081` | Schema Registry |
| `STATE_DIR` | `build/streams-state` | Local state. In the image `/var/lib/order-cdc`, which should be a volume |
| `STANDBY_REPLICAS` | `1` | Warm copies of the state on other instances. Has no effect with one instance |
| `PROCESSING_GUARANTEE` | `exactly_once_v2` | Only for comparing speed. Anything else gives up the guarantees |
| `SPRING_KAFKA_STREAMS_PROPERTIES_GROUP_INSTANCE_ID` | none | A fixed name lets a restarted instance take over at once. Must differ per instance |

Any other property of Spring Boot can be set in the same way. For a secured Kafka and Schema Registry:

```bash
SPRING_KAFKA_SECURITY_PROTOCOL=SASL_SSL
SPRING_KAFKA_PROPERTIES_SASL_MECHANISM=SCRAM-SHA-512
SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG='org.apache.kafka.common.security.scram.ScramLoginModule required username="..." password="...";'
APP_SCHEMAREGISTRYPROPERTIES_BASIC_AUTH_CREDENTIALS_SOURCE=USER_INFO
APP_SCHEMAREGISTRYPROPERTIES_BASIC_AUTH_USER_INFO=user:password
```

The time limits are in [`application.yaml`](src/main/resources/application.yaml):

| Property | Value | Meaning |
|---|---|---|
| `app.dedupe-window` | 24 hours | How long the id of a change is remembered |
| `app.window-grace` | 1 minute | How long a window waits for late orders after its end |
| `app.idle-timeout` | 5 minutes | Publishes a finished window when no newer order arrives to close it |

**The compose stack** reads `.env`. [`.env.example`](.env.example) lists the passwords, the ports and the limit of the
replication slot. **The connector** is configured in [`connect/shop-connector.json`](connect/shop-connector.json).

## Tests

| Level | Command | What it covers |
|---|---|---|
| Unit and topology | `./gradlew test` | Duplicates, deletes, unknown and late customers, status changes, late orders, window limits, bad records, layering. No containers |
| Integration | `./gradlew integrationTest` | SQL statement to output topic, on real Postgres, Debezium, Kafka and Schema Registry |
| Failure drills | `./gradlew drill --args="1 2 4 6"` | Kills under load on the compose stack, then totals compared with SQL |

Drills 3 and 5 need more than the basic stack: see [the runbook](ops/runbook.md#failure-drills).

**In CI**

- [`ci.yml`](.github/workflows/ci.yml), on every pull request, on `main` and weekly: formatting, all tests, alert
  rules, schema compatibility and a vulnerability scan of both images.
- [`drills.yml`](.github/workflows/drills.yml), on pull requests that touch the pipeline: all six drills and a
  rehearsal of the rebuild, each on an empty stack.

## What was measured

**Correctness**, on GitHub's machines on 25 December 2026 (UTC):

| Question | Answer |
|---|---|
| Totals after 10 kills of the service under load | Equal to SQL. 88,397 changes, none lost or repeated |
| Totals after 3 kills of the connector under load | Equal to SQL. 22,183 duplicates came in, none went out |
| Pause when one of three brokers dies | 8 to 25 seconds, then it continues without the broker |
| Time to restore lost local state | 5 to 8 seconds, with little state |

**Speed**, on one laptop with 8 GB of RAM that ran everything at once, on 23 December 2026:

| Question | Answer |
|---|---|
| Latency from commit to consumer, at 290 changes per second | p50 444 ms, p95 729 ms, p99 1.2 s |
| Highest steady rate seen | About 1,100 changes per second |
| Price of exactly-once | 150 to 250 ms at the median, compared with at-least-once |

The speed was measured before the transaction timeout was raised from 10 to 30 seconds and has not been measured
again. Conditions and limits: [docs/benchmark.md](docs/benchmark.md).

## Operations

**[ops/runbook.md](ops/runbook.md) has a section for every alert,** and the procedures for updates and rebuilds.

- **Health:** `/actuator/health/liveness` and `/actuator/health/readiness`. Ready means that Kafka Streams is
  processing. Restoring state counts as alive, but not ready.
- **Metrics:** `order_cdc_streams_running`, `order_cdc_latency_seconds`, `order_cdc_duplicates_dropped_total` and
  `order_cdc_totals_published_total`, besides those of Kafka Streams and the JVM.
- **Alerts:** 10 rules in [`ops/alerts.yml`](ops/alerts.yml), for the replication slot, the connector, the service,
  consumer lag, dead letters, latency and missing metrics.
- **Update:** before you start a new version on a stack that holds data, read
  [Updating an existing stack](ops/runbook.md#updating-an-existing-stack).
- **Failure:** if Kafka Streams fails, the process exits with an error, so that its container is restarted.

## Before production

The compose stack is a demo and a test bed: one broker, no encryption, passwords in a file. Do not deploy it as it
is. The service can be deployed, once the right-hand column is settled.

| Done in this repository | Depends on your environment |
|---|---|
| Exactly-once processing, tested under kills | Kafka with three or more brokers, encryption and logins |
| Stops instead of losing data when a dependency fails | A place where alerts are sent. There is no Alertmanager here |
| Runs without root rights, in an image without known serious vulnerabilities that have a fix | Secrets from a secret store |
| Bounded memory, health checks, metrics, alerts, runbook | Kafka Connect's REST API closed to all but operators. It has no login |
| Tested recovery after a lost replication slot | Size of the slot limit for your log volume and reaction time |
| Names, emails and new customer columns never reach Kafka | A benchmark with your load, and a rebuild rehearsed on a copy of your data |

A plan for Kubernetes is in [ADR 6](docs/adr/0006-running-on-kubernetes.md). It has not been tried.

The code was audited in December 2026: [docs/audit-report.md](docs/audit-report.md) lists every finding and the
remaining risks. The audit was done by AI agents and does not replace a review by a person.

## Project layout

```text
src/main/java/dev/ordercdc/
  topology/          The stream processing. Knows neither Spring nor Avro serializers
  serde/             Reads Debezium's records, writes Avro, decides what a bad record is
  config/            Spring wiring, metrics, exit on failure
  health/            Readiness
src/main/avro/       Schemas of state and output
src/test/            Unit and topology tests
src/integrationTest/ Tests on real containers
src/drill/           Failure drills and load test
connect/             Kafka Connect image and connector settings
db/                  Source schema, demo data, load, the SQL that defines the totals
ops/                 Alerts and their tests, dashboard, runbook
scripts/             Topics, connector, schema check, rebuild
docs/                Guarantees, benchmark, audit report, decisions
```

## Development

```bash
./gradlew spotlessApply                    # format
./gradlew check                            # formatting and all tests, needs Docker
./gradlew test -PupdateTopology=true       # accept a deliberate change of the topology
```

- **A changed topology or schema can make stored state useless.** Read
  [Changing the topology](ops/runbook.md#changing-the-topology) first. A test fails when the topology changes.
- **Published schemas** must stay compatible in both directions. CI checks that.
- **Library versions** are in [`gradle/libs.versions.toml`](gradle/libs.versions.toml). Spring Boot manages the rest.

Java 25, Spring Boot 4.2.1, Kafka and Kafka Streams 4.4.0 (KRaft), Debezium 3.8.0.Final, PostgreSQL 18.7,
Confluent Schema Registry and serdes 8.4.1, Avro 1.12.2, Testcontainers 2.0.5.

## Design decisions

- [Read the log, not the tables](docs/adr/0001-log-based-cdc.md)
- [Limit the replication slot](docs/adr/0002-limit-replication-slot.md): the database is worth more than the stream.
- [Plain string keys, and deletes that carry data](docs/adr/0003-record-format.md): why Avro keys silently
  break the join.
- [Totals from the latest order states](docs/adr/0004-totals-from-latest-state.md): why
  `suppress(untilWindowCloses)` loses data after an outage.
- [Stop when the registry is down](docs/adr/0005-stop-when-the-registry-is-down.md): why the built-in
  dead-letter handler alone is dangerous.
- [Running on Kubernetes](docs/adr/0006-running-on-kubernetes.md)

## Known limits

- An order that arrives before its customer is published with the segment `UNKNOWN`, and that record is not sent
  again. The totals do correct themselves.
- `TRUNCATE` is not captured.
- State grows with the number of sold orders, because any of them can still be cancelled.
- All amounts are taken to be in one currency.

The full list is in [docs/delivery-guarantees.md](docs/delivery-guarantees.md). Ideas for later: exactly-once support
in Kafka Connect, business events from an outbox table, and dropping old orders from the state.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `copy .env.example to .env` | The passwords are missing: `cp .env.example .env` |
| Port is already allocated | Set another port in `.env`, for example `APP_PORT=8090` |
| Containers stop or are very slow | Docker needs about 2.5 GB of free memory, and about 3 GB with three brokers |
| Paths such as `C:/Program Files/Git/opt/...` | Git Bash changes paths: `export MSYS_NO_PATHCONV=1` |
| No totals appear | A window is published after it has closed. Use `--define=backdate=30` for windows that are already over |
| The service restarts again and again | `docker compose logs --tail 100 app` and look for `Stream thread failed` |
| A download fails with `429 Too Many Requests` | Maven Central limits downloads. Run the command again later |

More in [the runbook](ops/runbook.md).

## License

[Apache License 2.0](LICENSE)
