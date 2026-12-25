package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import java.util.Objects;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Forwards a customer's segment only when it changed, or null when the customer was deleted.
 *
 * <p>Every record that reaches the totals join is joined again to all of the customer's orders. An
 * update to, say, the email address must not cause that work.
 */
final class KeepSegmentChanges implements FixedKeyProcessor<String, Customer, String> {

  static final String STORE = "last-segments";

  private FixedKeyProcessorContext<String, String> context;
  private KeyValueStore<String, String> last;

  @Override
  public void init(FixedKeyProcessorContext<String, String> context) {
    this.context = context;
    this.last = context.getStateStore(STORE);
  }

  @Override
  public void process(FixedKeyRecord<String, Customer> record) {
    String segment = record.value() == null ? null : record.value().getSegment();
    if (!Objects.equals(segment, last.get(record.key()))) {
      last.put(record.key(), segment);
      context.forward(record.withValue(segment));
    }
  }
}
