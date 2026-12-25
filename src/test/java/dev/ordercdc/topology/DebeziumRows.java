package dev.ordercdc.topology;

import java.math.BigDecimal;
import java.time.Instant;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** Builds records shaped like the ones Debezium writes after flattening. */
final class DebeziumRows {

  private static final Schema DECIMAL =
      LogicalTypes.decimal(12, 2).addToSchema(Schema.create(Schema.Type.BYTES));

  static final Schema ORDER =
      SchemaBuilder.record("Value")
          .namespace("cdc.shop.orders")
          .fields()
          .requiredLong("id")
          .requiredLong("customer_id")
          .requiredString("status")
          .name("amount")
          .type(DECIMAL)
          .noDefault()
          .requiredString("created_at")
          .optionalString("paid_at")
          .optionalString("__op")
          .optionalLong("__lsn")
          .optionalLong("__source_ts_ms")
          .optionalString("__deleted")
          .optionalString("added_later") // a column this service does not know
          .endRecord();

  static final Schema CUSTOMER =
      SchemaBuilder.record("Value")
          .namespace("cdc.shop.customers")
          .fields()
          .requiredLong("id")
          .requiredString("segment")
          .requiredString("country")
          .optionalString("__op")
          .optionalLong("__lsn")
          .optionalLong("__source_ts_ms")
          .optionalString("__deleted")
          .endRecord();

  private DebeziumRows() {}

  static GenericRecord order(
      String op,
      long id,
      long customerId,
      String status,
      String amount,
      Instant paidAt,
      long lsn,
      Instant committedAt) {
    GenericRecord row = new GenericData.Record(ORDER);
    row.put("id", id);
    row.put("customer_id", customerId);
    row.put("status", status);
    row.put("amount", new BigDecimal(amount));
    row.put("created_at", "2026-01-01T09:00:00.123456Z");
    row.put("paid_at", paidAt == null ? null : paidAt.toString());
    row.put("added_later", "ignored");
    return withMetadata(row, op, lsn, committedAt);
  }

  static GenericRecord customer(String op, long id, String segment, long lsn, Instant committedAt) {
    GenericRecord row = new GenericData.Record(CUSTOMER);
    row.put("id", id);
    row.put("segment", segment);
    row.put("country", segment.isEmpty() ? "" : "IN");
    return withMetadata(row, op, lsn, committedAt);
  }

  private static GenericRecord withMetadata(
      GenericRecord row, String op, long lsn, Instant committedAt) {
    row.put("__op", op);
    row.put("__lsn", lsn);
    row.put("__source_ts_ms", committedAt.toEpochMilli());
    row.put("__deleted", Boolean.toString(op.equals("d")));
    return row;
  }
}
