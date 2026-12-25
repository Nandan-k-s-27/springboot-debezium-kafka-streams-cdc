package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.OrderChange;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Uses the commit time in Postgres as event time.
 *
 * <p>The record's own timestamp is when Debezium sent it. A resend would get a new one, and after
 * an outage it says nothing about when the change happened.
 */
final class SourceTimestampExtractor implements TimestampExtractor {

  @Override
  public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
    return switch (record.value()) {
      case OrderChange order -> order.getSourceCommittedAt().toEpochMilli();
      case Customer customer -> customer.getSourceCommittedAt().toEpochMilli();
      case null, default -> record.timestamp();
    };
  }
}
