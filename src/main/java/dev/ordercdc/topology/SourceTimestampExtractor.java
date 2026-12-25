package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.OrderChange;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Uses the commit time in Postgres as event time.
 *
 * <p>The record's own timestamp is when Debezium sent it. A resend would get a new one, and after
 * an outage it says nothing about when the change happened.
 *
 * <p>The exception is a commit time far in the future, from a wrong clock on the database server.
 * Brokers reject such timestamps, so using one would stop the service again and again.
 */
final class SourceTimestampExtractor implements TimestampExtractor {

  /** The default of {@code message.timestamp.after.max.ms} on the brokers. */
  private static final long MAX_AHEAD_MS = Duration.ofHours(1).toMillis();

  @Override
  public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
    long committedAt =
        switch (record.value()) {
          case OrderChange order -> order.getSourceCommittedAt().toEpochMilli();
          case Customer customer -> customer.getSourceCommittedAt().toEpochMilli();
          case null, default -> record.timestamp();
        };
    return committedAt > record.timestamp() + MAX_AHEAD_MS ? record.timestamp() : committedAt;
  }
}
