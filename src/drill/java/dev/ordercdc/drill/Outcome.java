package dev.ordercdc.drill;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.serde.AvroSerdes;
import dev.ordercdc.topology.Topics;
import dev.ordercdc.topology.TopologySerdes;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

/** Compares what went in with what came out. */
final class Outcome {

  private final Stack stack;
  private final TopicReader reader;
  private final TopologySerdes serdes;

  Outcome(Stack stack) {
    this.stack = stack;
    this.reader = new TopicReader(stack.kafka());
    this.serdes = AvroSerdes.create(Map.of("schema.registry.url", stack.registry()));
  }

  /**
   * @param changes distinct changes on the input topic
   * @param duplicatesIn changes Debezium sent more than once
   * @param duplicatesOut changes published more than once
   * @param missing changes that were never published
   */
  record Events(int changes, long duplicatesIn, long duplicatesOut, int missing) {

    boolean exact() {
      return duplicatesOut == 0 && missing == 0;
    }
  }

  /** Waits until the published totals equal the source. The source must be quiet. */
  boolean totalsMatch(Duration timeout) throws Exception {
    Instant deadline = Instant.now().plus(timeout);
    try (Connection database = stack.database()) {
      Map<String, Totals.Total> source = Totals.inSource(database);
      while (true) {
        Map<String, Totals.Total> published =
            Totals.published(reader, serdes.segmentTotal().deserializer());
        if (published.equals(source)) {
          return true;
        }
        if (Instant.now().isAfter(deadline)) {
          System.out.printf("  source:    %s%n  published: %s%n", source, published);
          return false;
        }
        Thread.sleep(2000);
      }
    }
  }

  Events events() {
    Set<String> in = new HashSet<>();
    long[] read = new long[2];
    reader.readAll(
        Topics.ORDERS,
        readableOrders(),
        record -> {
          if (record.value() != null) {
            read[0]++;
            in.add(record.value().getEventId());
          }
        });
    Set<String> out = new HashSet<>();
    reader.readAll(
        Topics.ENRICHED_ORDERS,
        serdes.enrichedOrder().deserializer(),
        record -> {
          EnrichedOrder order = record.value();
          read[1]++;
          out.add(order.getEventId());
        });
    int changes = in.size();
    in.removeAll(out);
    return new Events(changes, read[0] - changes, read[1] - out.size(), in.size());
  }

  /** Reads unreadable records as null, because drill 4 leaves one on the topic. */
  private Deserializer<OrderChange> readableOrders() {
    Deserializer<OrderChange> orders = serdes.orderRows().deserializer();
    return (topic, data) -> {
      try {
        return orders.deserialize(topic, data);
      } catch (SerializationException e) {
        return null;
      }
    };
  }
}
