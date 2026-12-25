package dev.ordercdc.drill;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.topology.Topics;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.stream.LongStream;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Measures the time from the commit in Postgres until a read_committed consumer has the record. It
 * starts at the end of the topic and runs on its own thread until closed.
 */
final class LatencyProbe implements AutoCloseable {

  private final KafkaConsumer<String, EnrichedOrder> consumer;
  private final long clockOffsetMs;
  private final Thread thread;
  private final LongStream.Builder latencies = LongStream.builder();
  private volatile boolean running = true;
  private volatile long received;

  LatencyProbe(Stack stack, Deserializer<EnrichedOrder> values) throws SQLException {
    clockOffsetMs = clockOffset(stack);
    consumer = new TopicReader(stack.kafka()).consumer(values);
    var partitions = TopicReader.partitions(consumer, Topics.ENRICHED_ORDERS);
    consumer.assign(partitions);
    consumer.seekToEnd(partitions);
    partitions.forEach(consumer::position); // seeking is lazy; do it before the load starts
    thread = Thread.ofPlatform().name("latency-probe").start(this::run);
  }

  long received() {
    return received;
  }

  /** Percentiles in milliseconds: p50, p95, p99. */
  long[] stop() throws InterruptedException {
    running = false;
    thread.join();
    long[] sorted = latencies.build().toArray();
    Arrays.sort(sorted);
    return new long[] {at(sorted, 0.50), at(sorted, 0.95), at(sorted, 0.99)};
  }

  @Override
  public void close() {
    running = false;
  }

  private void run() {
    try (consumer) {
      while (running) {
        consumer
            .poll(Duration.ofMillis(50))
            .forEach(record -> {
              long now = System.currentTimeMillis() + clockOffsetMs;
              latencies.add(now - record.value().getSourceCommittedAt().toEpochMilli());
              received++;
            });
      }
    }
  }

  /** Database clock minus our clock. Docker's virtual machine can drift from the host. */
  private static long clockOffset(Stack stack) throws SQLException {
    try (Connection database = stack.database();
        Statement statement = database.createStatement()) {
      long best = Long.MAX_VALUE;
      long offset = 0;
      for (int i = 0; i < 20; i++) {
        long before = System.currentTimeMillis();
        try (ResultSet row = statement.executeQuery("SELECT clock_timestamp()")) {
          long after = System.currentTimeMillis();
          row.next();
          if (after - before < best) {
            best = after - before;
            offset = row.getTimestamp(1).getTime() - (before + after) / 2;
          }
        }
      }
      return offset;
    }
  }

  private static long at(long[] sorted, double share) {
    return sorted.length == 0 ? -1 : sorted[(int) Math.ceil(share * sorted.length) - 1];
  }
}
