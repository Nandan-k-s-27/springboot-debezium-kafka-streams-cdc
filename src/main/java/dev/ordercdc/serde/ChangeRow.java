package dev.ordercdc.serde;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.topology.Operation;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import org.apache.avro.Conversion;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericRecord;

/**
 * A flattened Debezium record: the table's columns plus the {@code __} metadata fields.
 *
 * <p>Fields are read by name, so new columns in the source are ignored. A missing or mistyped field
 * raises an exception, which sends the record to the dead-letter topic. So does a value that does
 * not fit {@code OrderChange.avsc}: found only when the service writes it, it would stop the
 * service again and again.
 */
record ChangeRow(GenericRecord fields) {

  private static final LogicalType AMOUNT_TYPE =
      OrderChange.getClassSchema().getField("amount").schema().getLogicalType();
  private static final Conversion<BigDecimal> DECIMAL = new Conversions.DecimalConversion();
  private static final Conversion<Instant> TIMESTAMP =
      new TimeConversions.TimestampMicrosConversion();

  OrderChange toOrderChange() {
    long orderId = required("id", Long.class);
    long lsn = required("__lsn", Long.class);
    Operation operation = operation();
    return OrderChange.newBuilder()
        .setEventId(eventId(orderId, lsn, operation))
        .setOperation(operation.name())
        .setOrderId(orderId)
        .setCustomerId(required("customer_id", Long.class))
        .setStatus(text("status"))
        .setAmount(amount())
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

  /**
   * The same for a resend, different for every other change. A snapshot row carries the log
   * position at which the snapshot began, and the next change of that order can have the same one.
   */
  private static String eventId(long orderId, long lsn, Operation operation) {
    String id = "shop.orders:" + orderId + ":" + lsn;
    return operation == Operation.SNAPSHOT ? id + ":snapshot" : id;
  }

  private Operation operation() {
    return Operation.fromDebezium(text("__op"));
  }

  private Instant committedAt() {
    return Instant.ofEpochMilli(required("__source_ts_ms", Long.class));
  }

  private BigDecimal amount() {
    BigDecimal amount = required("amount", BigDecimal.class);
    DECIMAL.toBytes(amount, null, AMOUNT_TYPE); // raises if it has too many digits or decimals
    return amount;
  }

  private static Instant timestamp(String value) {
    Instant instant = OffsetDateTime.parse(value).toInstant();
    TIMESTAMP.toLong(instant, null, null); // raises if microseconds do not fit a long
    return instant;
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
