package dev.ordercdc.topology;

import dev.ordercdc.avro.OrderChange;
import java.time.Duration;
import java.time.Instant;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;

/**
 * Forwards each event id once.
 *
 * <p>After a crash Debezium resends everything since its last saved log position. The store commits
 * in the same Kafka transaction as the output, so an id is remembered exactly when its record was
 * forwarded.
 */
final class DropDuplicates implements FixedKeyProcessor<String, OrderChange, OrderChange> {

  static final String STORE = "seen-events";

  private final Duration window;
  private final PipelineMetrics metrics;
  private FixedKeyProcessorContext<String, OrderChange> context;
  private WindowStore<String, Long> seen;

  DropDuplicates(Duration window, PipelineMetrics metrics) {
    this.window = window;
    this.metrics = metrics;
  }

  @Override
  public void init(FixedKeyProcessorContext<String, OrderChange> context) {
    this.context = context;
    this.seen = context.getStateStore(STORE);
  }

  @Override
  public void process(FixedKeyRecord<String, OrderChange> record) {
    String eventId = record.value().getEventId();
    Instant at = Instant.ofEpochMilli(record.timestamp());
    try (WindowStoreIterator<Long> hits = seen.fetch(eventId, at.minus(window), at.plus(window))) {
      if (hits.hasNext()) {
        metrics.duplicateDropped();
        return;
      }
    }
    seen.put(eventId, record.timestamp(), record.timestamp());
    context.forward(record);
  }
}
