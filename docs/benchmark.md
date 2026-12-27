# Benchmark and drill results

Measured on 23 December 2026 on one laptop: Intel Core i5-1135G7 (8 threads), 8 GB RAM, Windows 11, Docker
Desktop with 3.8 GB. Postgres, Kafka (one broker), Connect, the service and the load generator shared it, next
to normal desktop programs. The numbers show how the design behaves, not what a server can do.

## Latency and throughput

Time from the commit in Postgres until a `read_committed` consumer has the record. `pgbench` sends at a fixed
rate, so a slow system cannot hide its delay by receiving less work. One run of 40 seconds each, after a
warm-up run.

| Changes per second, delivered | Exactly once: p50 / p95 / p99 | At least once: p50 / p95 / p99 |
|---|---|---|
| 290 | 444 / 729 / 1,163 ms | 299 / 1,163 / 1,751 ms |
| 590 | 533 / 1,473 / 2,051 ms | 277 / 715 / 1,703 ms |
| 1,120 to 1,150 | 463 / 760 / 997 ms | 222 / 1,065 / 2,390 ms |

- **Exactly-once costs 150 to 250 ms at the median.** Results become visible only when a transaction commits,
  every 100 ms, and an enriched order passes through two transactions: before and after the repartition by
  customer.
- **The tail (p95, p99) is noise from the shared laptop.** It shows no order between the two modes.
- **Highest steady rate seen: about 1,100 changes per second.** More could not be tested here. Asked for 2,400,
  Postgres and `pgbench` delivered about 1,000 per second. In that run at-least-once kept up and exactly-once
  fell behind by 20,000 changes, so with exactly-once this machine is at its limit there.
- **One connector setting halved the latency.** Debezium waits up to `poll.interval.ms` before passing on
  changes. Going from the default 500 ms to 100 ms cut the median from 854 to 444 ms and p99 from 2,168 to
  1,163 ms at 300 changes per second.

Repeat it with `./gradlew drill --args="bench 40 300 300 600 1200"`; the first run is the warm-up. For the
second column, first restart the service with
`PROCESSING_GUARANTEE=at_least_once docker compose up -d app`.

## Failure drills

After each drill, the published totals are compared with [`db/segment-totals.sql`](../db/segment-totals.sql),
and every change on the input topic must appear exactly once on `orders.enriched`. Load: 300 changes per
second.

| # | Drill | Result | Measured |
|---|---|---|---|
| 1 (a) | `kill -9` the service 10 times, see the limits below | pass | 65,175 changes, none lost or repeated. From kill to ready again: median 23.6 s, worst 33.4 s |
| 2 (a) | `kill -9` the connector 3 times | pass | **22,281 duplicates on the input, none on the output** |
| 3 | `kill -9` one of three brokers for 60 s | pass | Publishing resumed without the broker. Longest pause 9.5 s with the old 10 s timeout and 17.9 s with the new 30 s one |
| 4 (a) | Send bytes that are not Avro | pass | One dead letter, processing continued |
| 5 (a) | Connector down while the log grows by 1.2 GB | pass | Alert fired with 900 MB left before the slot is lost. The connector then caught up |
| 6 | Delete the service's local state | pass | Restored from Kafka, ready after 26.2 s, and after 31.7 s with the 30 s timeout |

At the end of drill 5, after the benchmark runs as well, the stack had processed 395,965 changes: none were
missing and none appeared twice.

Drill 3 first failed, and that led to a change. While Kafka moved the partitions of the dead broker, the
service's open transaction reached Kafka Streams' default timeout of 10 s and was aborted, so the service had
to rebuild its tasks on top of the failover. Nothing was lost, but nothing was published for the
rest of the outage. The timeout is now 30 s. The change does not make a failover faster. It keeps one that takes
longer than 10 s, like the second run in the table, from ending in an abort.

### Repeated on GitHub's machines

On 25 December 2026 (UTC), with the 30 s timeout and the corrected drills, each group of drills on a machine and an
empty stack of its own ([run](https://github.com/Nandan-k-s-27/springboot-debezium-kafka-streams-cdc/actions/runs/51860229654), commit `43aac2b`). Totals equal to SQL and no change missing or
published twice, in all of them.

| # | Result | Measured |
|---|---|---|
| 1 | pass | 88,397 changes, 10 of 10 kills under load. From kill to ready again: median 6.8 s, worst 7.0 s |
| 2 | pass | 35,759 changes, 3 of 3 kills under load. **22,183 duplicates on the input, none on the output** |
| 3 | pass | 44,367 changes. Publishing resumed without the broker, longest pause 8.5 s |
| 4 | pass | One dead letter, processing continued |
| 5 | pass | Alert fired with 904 MB left, slot kept |
| 6 | pass | Ready after 5.5 s |

The same run rehearsed [`scripts/rebuild.sh`](../scripts/rebuild.sh) twice in a row, the first time after the slot
was dropped and orders were deleted unseen. The totals were equal to SQL each time.

In earlier runs that day the pause in drill 3 was up to 24.5 s.

Limits of this evidence:

- The latencies and rates, and the laptop's drill results marked with (a), were measured before that change. The
  latencies and rates are still to be measured again.
- After that change, drill 4 gave up waiting for the dead letter on the overloaded laptop, after 30 seconds. The
  cause was not established. It passed on GitHub's machines, and now waits as long as the other drills.
- The integration tests ran after that change in GitHub CI, on 25 December 2026 (UTC), and passed, 7 of 7.
- On the laptop it is not proven that all 10 kills of drill 1 happened under load. When the service was ready
  again after the last kill, the load had already finished.
- The laptop's results come from the first version of the drills. Since then, drill 1 asks Postgres right after each kill
  and reports how many kills hit a running load. Every drill now fails when no change arrived, when `pgbench`
  fails or when an unexpected dead letter appears.
- Drill 5 does not test that the connector ignores logical messages. After a restart Debezium skips them anyway
  while it looks for its position. An integration test covers that setting.
- Drill 2 was corrected during these runs. Before, it could kill a connector that was still starting, because
  Postgres shows the old connection for a while after a kill. Its earlier runs on GitHub's machines had only 0 to 3
  duplicates and prove little. The corrected drill has passed twice, the second
  time with 21,822 duplicates on the input and none on the output.
- No drill was repeated ten times in a row.
- Drill 5 fills the log with artificial messages instead of waiting an hour.
- Recovery time was mostly the start of the JVM on a busy laptop, with little state. It grows with the state,
  because after a kill the service reads all of it again from Kafka.
- Three brokers are too much for 8 GB of RAM. In some runs they lost their controller although nothing had been
  killed. Those runs are not counted, and drill 3 now checks that the service publishes steadily before the kill.
