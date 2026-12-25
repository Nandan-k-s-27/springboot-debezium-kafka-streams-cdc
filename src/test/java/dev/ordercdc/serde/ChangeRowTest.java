package dev.ordercdc.serde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ordercdc.avro.OrderChange;
import java.math.BigDecimal;
import java.time.Instant;
import org.apache.avro.AvroTypeException;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ChangeRowTest {

  /** The last year whose microseconds fit a long is 294247. Postgres allows up to 294276. */
  private static final String TOO_LATE = "+294260-01-01T00:00:00Z";

  /** As if the source column had been changed to numeric(14, 3). */
  private static final Schema WIDER_AMOUNT =
      LogicalTypes.decimal(14, 3).addToSchema(Schema.create(Schema.Type.BYTES));

  private static final Schema ORDER =
      SchemaBuilder.record("Value")
          .fields()
          .requiredLong("id")
          .requiredLong("customer_id")
          .requiredString("status")
          .name("amount")
          .type(WIDER_AMOUNT)
          .noDefault()
          .requiredString("created_at")
          .optionalString("paid_at")
          .requiredString("__op")
          .requiredLong("__lsn")
          .requiredLong("__source_ts_ms")
          .endRecord();

  @ParameterizedTest
  @ValueSource(strings = {"0.00", "12.5", "12.500", "9999999999.99", "-9999999999.99"})
  void amountThatFitsPasses(String amount) {
    GenericRecord row = order();
    row.put("amount", new BigDecimal(amount));

    assertThat(new ChangeRow(row).toOrderChange().getAmount()).isEqualByComparingTo(amount);
  }

  @ParameterizedTest
  @ValueSource(strings = {"12345678901.00", "1.005"})
  void amountThatDoesNotFitIsRejected(String amount) {
    GenericRecord row = order();
    row.put("amount", new BigDecimal(amount));

    assertThatThrownBy(() -> new ChangeRow(row).toOrderChange())
        .isInstanceOf(AvroTypeException.class);
  }

  @Test
  void timestampsThatFitPass() {
    OrderChange order = new ChangeRow(order()).toOrderChange();

    assertThat(order.getCreatedAt()).isEqualTo(Instant.parse("2026-01-01T09:00:00.123456Z"));
    assertThat(order.getPaidAt()).isEqualTo(Instant.parse("2026-01-01T10:00:00Z"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"created_at", "paid_at"})
  void timestampThatDoesNotFitIsRejected(String column) {
    GenericRecord row = order();
    row.put(column, TOO_LATE);

    assertThatThrownBy(() -> new ChangeRow(row).toOrderChange())
        .isInstanceOf(ArithmeticException.class);
  }

  private static GenericRecord order() {
    GenericRecord row = new GenericData.Record(ORDER);
    row.put("id", 1L);
    row.put("customer_id", 7L);
    row.put("status", "PAID");
    row.put("amount", new BigDecimal("10.00"));
    row.put("created_at", "2026-01-01T09:00:00.123456Z");
    row.put("paid_at", "2026-01-01T10:00:00Z");
    row.put("__op", "c");
    row.put("__lsn", 500L);
    row.put("__source_ts_ms", 1_767_261_600_000L);
    return row;
  }
}
