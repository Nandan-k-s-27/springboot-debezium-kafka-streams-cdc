# Audit report, 25 December 2026

A code audit of the service, the connector, the scripts, the drills, CI and the documents. It covers commit
`8c6b1ae` (before) to `43aac2b` (after), in [pull request 1](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/pull/1).

**How it was done.** Six reviewers read the code. Two validators checked every claim against the source code of
the libraries. Tests for the findings were committed first and failed on the old code. Then came the fixes, and
two auditors who had written none of them checked the result. Reviewers, validators, fixers and auditors were AI
agents. No person has reviewed the changes yet.

## Final verdict

**APPROVED WITH RISKS – Remaining documented risks require review**

No critical or high-priority problem was found. One confirmed problem is only partly solved: after a long registry
outage, the connector needs a manual restart (C22). See [Remaining risks](#remaining-risks).

## Executive summary

| Area | Assessment |
|---|---|
| Overall health | Good. The core promise, totals equal to SQL and no change lost or repeated, held in all six failure drills |
| Architecture | Sound. No store, topic or field of an output was changed. The `eventId` of snapshot rows was. The join of orders and customers no longer depends on the schema id (C1) |
| Security | The service image has no known HIGH or CRITICAL vulnerability with a fix; it had 7. New customer columns no longer reach Kafka by default. The Connect image has 10 HIGH ones instead of 43, and no CRITICAL one instead of 4 |
| Performance | Not changed and not measured again. No confirmed problem |
| Testing | 97 test cases, against real Postgres, Debezium and Kafka where it matters. The drills and the rebuild now run in CI |
| Operations | This was the weakest part. Two recovery procedures did not work, and several failures raised no alert. Both are corrected |

## Issue summary

| | Total | P0 | P1 | P2 | P3 | P4 |
|---|---|---|---|---|---|---|
| Accepted after validation | 41 | 0 | 0 | 15 | 20 | 6 |

- 36 claims went to validation: 30 were confirmed and 6 partly confirmed. The validators added 5 more, two of which
  (N1, N4) are plausible but not proven.
- No claim was rejected as a whole. Rejected were parts of claims and several proposed fixes, for example
  `errors.retry.timeout` for C22 and `auto.offset.reset: none` for C8.
- The final audit found two more problems, both in the new code: A1 and A2 below.

## Issue details

**Status:** *Fixed* means the cause is removed, a test or drill covers it and the auditors agree. *Changed* means
the auditors agree, but nothing automatic proves it. *Documented* means the behaviour stays and is now described.

### Service

| ID | Severity | Problem and impact | Status | Evidence |
|---|---|---|---|---|
| C1 | P2 | Any edit of `OrderChange.avsc` changed the hashes the customer join compares. Existing orders then stopped following segment changes, and totals went wrong without an error | Fixed | `AvroSerdesTest`, `OrderEnrichmentTopologyTest`. Stacks with older data need one rebuild |
| C2 | P2 | Every HTTP 404 from the registry counted as a bad record, so a proxy error could divert good orders to the dead-letter topic | Fixed | `BadRecordHandlerTest` |
| C3 | P3 | An unreadable internal record was skipped, which left a total wrong for good | Fixed | `BadRecordHandlerTest` |
| C4 | P3 | A change could get the same id as a snapshot row and was then dropped as a duplicate | Fixed | `OrderEnrichmentTopologyTest`. The published `eventId` of snapshot rows now ends with `:snapshot` |
| C5 | P3 | A database clock more than 1 h ahead made brokers reject every record: restart loop | Fixed | `OrderEnrichmentTopologyTest` |
| C6 | P3 | A value that did not fit the schema stopped the service instead of becoming a dead letter | Fixed | `ChangeRowTest`, `OrderEnrichmentTopologyTest` |
| C7 | P4 | An infinite `created_at` made an order unreadable | Fixed for new databases | Integration test. An existing database needs the SQL in the runbook |
| C10 | P4 | A kill plus two days of outage can repeat changes on `orders.enriched` | Documented | |
| C11 | P3 | The rule for consumers could discard the newest change after a snapshot | Documented | |
| C12 | P4 | Possible limits of memory and threads. Estimates only | No change | |
| C13 | P3 | No tests for health, metrics and the exit after a failure, gaps in topology tests | Fixed | New tests |

### Connector and database

| ID | Severity | Problem and impact | Status | Evidence |
|---|---|---|---|---|
| C20, N1 | P3 | Deletes during an interrupted first snapshot are missed | Documented | Needs a rebuild, which is now possible |
| C21 | P2 | One logical message in the Postgres log blocked the connector for good | Fixed | Integration test |
| C22 | P2 | A registry outage left the connector `FAILED` | Partly | It now retries for up to about 9 minutes. After that it still needs a manual restart. No test |
| C37 | P3, in production P2 | New customer columns, also personal ones, were sent to Kafka | Fixed | Integration test |
| C39 | P4 | Connect's REST API can reveal the database password | Documented | ADR 6 |

### Operations

| ID | Severity | Problem and impact | Status | Evidence |
|---|---|---|---|---|
| C23 to C26 | P2 | The procedures for a lost slot and for a reset failed or produced wrong totals | Fixed | `scripts/rebuild.sh`, run three times in CI on a real stack |
| C8 | P3 | After 7 days of downtime, old changes were read again and counted twice | Changed | Kafka keeps positions for 30 days |
| C9 | P3 | Documents promised that a volume avoids a restore after a crash | Documented | |
| C27, C28 | P3 | Two instructions in the runbook had no effect | Documented | Corrected, not rehearsed |
| C29 | P2 | Alerts stayed quiet when their metrics were missing | Fixed | `alerts.test.yml`. Checked on a real stack that it stays quiet when all is well |
| C30, N2, N3 | P2 | No alert for a restart loop, a lost slot or a blocked connector | Fixed | `alerts.test.yml`, with artificial metrics only |
| C36 | P3 | The connector was reported as running after one outdated answer | Changed | |
| N4 | P3 | Kafka tools could use up the broker's memory | Changed | They run in a container of their own |
| N5 | P4 | Git Bash changed paths in the commands | Documented | |

### Tests, CI, build and documents

| ID | Severity | Problem and impact | Status | Evidence |
|---|---|---|---|---|
| C31 | P2 | Gradle could skip the integration tests after a change of the connector or SQL | Changed | |
| C32 | P3 | The schema check could not detect every breaking change, and compared `main` with itself | Changed | Runs in CI, but only on schemas that are compatible |
| C33 | P2 | Drills could pass although their load had failed | Changed | |
| C34 | P3 | The drills ignored the revision of a total | Fixed | `TotalsTest` |
| C35 | P3 | A failed drill left a broker or the connector down | Changed | |
| C38 | P3 | No regular scan, and none of the Connect image | Changed | Weekly. For the Connect image CI fails on CRITICAL and reports HIGH |
| C40 | P2 | 7 HIGH vulnerabilities in the service image | Fixed | Trivy, 0 left |
| C41 | P3 | The benchmark claimed more than was measured | Documented | |
| C42 | P4 | No Alertmanager, and small matters | Partly | The missing Alertmanager is documented |

### Found by the final audit

| ID | Severity | Problem | Status | Evidence |
|---|---|---|---|---|
| A1 | P3 | The new `MonitoringBlind` alert fired on a healthy stack without orders | Fixed | Checked in CI on a new stack |
| A2 | P3 | `rebuild.sh` said "Done" before the end of the snapshot was saved | Fixed | Tested with artificial replies; the normal case also in CI |

The first two auditors have not seen the corrections of A1 and A2. For those, the evidence is the CI run.

### Found while making the project ready for production

| ID | Severity | Problem | Status | Evidence |
|---|---|---|---|---|
| F1 | P2 | The service could not log in to a secured Schema Registry | Fixed | `AppPropertiesTest`. Not tried with a real one |
| F2 | P3 | Drill 2 could kill a connector that was still starting, and then proved little | Fixed | 22,183 duplicates in the corrected drill, 0 to 3 before |
| F3 | P3 | The Connect image held 13 connectors that nobody uses, with 37 of its 47 vulnerabilities | Fixed | Trivy, 10 left |

A third independent auditor checked C1, C4, C13 and F1 to F3 against the source code of the libraries and confirmed
them. It also found five wrong or incomplete statements in the documents, for example that a replication slot is
given up after one day without a reader, whatever its size. All five are corrected.

## Code changes

[The pull request](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/pull/1/files) lists every file.

- **Service:** `BadRecordHandler`, `ChangeRow`, `AvroSerdes`, `SourceTimestampExtractor`, `AppProperties`.
- **Dependencies:** none added or removed. `lz4-java`, `snappy-java` and `guava` are raised to versions without the
  known vulnerabilities.
- **New:** `scripts/rebuild.sh`, `.github/workflows/drills.yml`, four alerts, seven test classes.
- **Architecture:** unchanged.

## Test results

| Run | Passed | Failed | Skipped |
|---|---|---|---|
| Before, `8c6b1ae` ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51836446025)) | 47 | 0 | 0 |
| New tests on the old code, `400be98` ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51841588084)) | 71 | 12 | 0 |
| After the first fixes, `26c4b95` ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51845247665)) | 87 | 0 | 0 |
| Tests for C1 and C4 on the old code, `1778232` ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51858525835)) | 89 | 3 | 0 |
| After, `43aac2b` ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51860229648)) | 97 | 0 | 0 |

- **Before**, CI failed all the same, at the security scan.
- **Drills:** all six passed on `43aac2b`, and the rebuild twice in a row ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51860229654)). Numbers are in
  [the benchmark](benchmark.md).
- **Failed runs in between** had three causes: Maven Central refused downloads (HTTP 429), one formatting error, and
  the flaw in drill 2 (F2).
- **Coverage** is not measured in this project.

## Remaining risks

**Known and not solved**

- **Connect image:** 10 HIGH findings, in Kafka's own libraries and in the Avro converter. They need new images from
  Debezium and Confluent.
- **C22:** after a registry outage of more than about 9 minutes the connector stays `FAILED` until somebody restarts it.
- **No Alertmanager:** nobody is notified of an alert.
- **An empty Schema Registry** is not recognised as an outage (ADR 5).
- **CI** can fail when Maven Central limits downloads. Pull requests now keep what they have downloaded, so it should
  be rare.

**Not tested**

- `rebuild.sh` with its questions, with a large database, and after an error halfway on a real stack.
- The new alerts firing on a real failure, except the one for a slot near its limit.
- Latency and throughput after the change of the transaction timeout.
- A login to a real secured Schema Registry.
- A rebuild from the data of an old version to the new one. The parts are tested, the combination is not.
- A registry outage longer than the connector's retries, and Kubernetes.

**Next steps**

1. Review and merge the pull request.
2. Existing stacks: run the SQL under "Updating an existing database" in the [runbook](../ops/runbook.md), then one
   rebuild. A demo stack can be emptied instead.
3. Before production: connect an Alertmanager, rehearse the rebuild on a copy, and repeat the benchmark.
