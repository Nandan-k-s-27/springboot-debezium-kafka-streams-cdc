package dev.ordercdc.serde;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.topology.Operation;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import org.apache.avro.generic.GenericRecord;

/**
 * A flattened Debezium record: the table's columns plus the {@code __} metadata fields.
 *
 * <p>Fields are read by name, so new columns in the source are ignored. A missing or mistyped field
 * raises an exception, which sends the record to the dead-letter topic.
 */
record ChangeRow(GenericRecord fields) {

  OrderChange toOrderChange() {
    long orderId = required("id", Long.class);
    long lsn = required("__lsn", Long.class);
    return OrderChange.newBuilder()
        .setEventId("shop.orders:" + orderId + ":" + lsn)
        .setOperation(operation().name())
        .setOrderId(orderId)
        .setCustomerId(required("customer_id", Long.class))
        .setStatus(text("status"))
        .setAmount(required("amount", BigDecimal.class))
        .setCreatedAt(timestamp(text("created_at")))
        .setPaidAt(optional("paid_at") == null ? null : timestamp(text("paid_at")))
        .setSourceLsn(lsn)
        .setSourceCommittedAt(committedAt())
        .build();
  }

  /**
   * Null for a deleted customer. That row holds only the key, and a table reads null as removal.
   */
  Customer toCustomer() {
    if (operation() == Operation.DELETE) {
      return null;
    }
    return Customer.newBuilder()
        .setCustomerId(required("id", Long.class))
        .setSegment(text("segment"))
        .setCountry(text("country"))
        .setSourceCommittedAt(committedAt())
        .build();
  }

  private Operation operation() {
    return Operation.fromDebezium(text("__op"));
  }

  private Instant committedAt() {
    return Instant.ofEpochMilli(required("__source_ts_ms", Long.class));
  }

  private static Instant timestamp(String value) {
    return OffsetDateTime.parse(value).toInstant();
  }

  private String text(String name) {
    return required(name, CharSequence.class).toString();
  }

  private Object optional(String name) {
    return fields.hasField(name) ? fields.get(name) : null;
  }

  private <T> T required(String name, Class<T> type) {
    Object value = optional(name);
    if (!type.isInstance(value)) {
      throw new IllegalArgumentException(
          "field %s: expected %s but found %s"
              .formatted(
                  name,
                  type.getSimpleName(),
                  value == null ? "nothing" : value.getClass().getSimpleName()));
    }
    return type.cast(value);
  }
}
