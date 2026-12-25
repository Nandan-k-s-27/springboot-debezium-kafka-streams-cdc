package dev.ordercdc.serde;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ordercdc.avro.OrderChange;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import org.apache.kafka.common.serialization.Serde;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class AvroSerdesTest {

  private static final String REGISTRY_SCOPE = "serdes-test";
  private static final OrderChange CHANGE =
      OrderChange.newBuilder()
          .setEventId("shop.orders:1:500")
          .setOperation("CREATE")
          .setOrderId(1)
          .setCustomerId(7)
          .setStatus("NEW")
          .setAmount(new BigDecimal("10.00"))
          .setCreatedAt(Instant.parse("2026-01-01T09:00:00.123456Z"))
          .setSourceLsn(500)
          .setSourceCommittedAt(Instant.parse("2026-01-01T10:00:00Z"))
          .build();

  private final Serde<OrderChange> orderChanges =
      AvroSerdes.create(Map.of("schema.registry.url", "mock://" + REGISTRY_SCOPE)).orderChange();

  @AfterEach
  void dropRegistry() {
    MockSchemaRegistry.dropScope(REGISTRY_SCOPE);
  }

  /** Avro bytes would hold the schema id, so an edited schema would change the hash. */
  @Test
  void joinHashIsMadeFromTheEventIdOnly() {
    byte[] hashed = orderChanges.serializer().serialize("sales-by-customer-vh", CHANGE);

    assertThat(hashed).isEqualTo("shop.orders:1:500".getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void storedOrdersAreAvro() {
    byte[] stored = orderChanges.serializer().serialize("sold-orders", CHANGE);

    assertThat(orderChanges.deserializer().deserialize("sold-orders", stored)).isEqualTo(CHANGE);
  }

  @Test
  void deletedOrderIsStoredAsNull() {
    assertThat(orderChanges.serializer().serialize("sold-orders", null)).isNull();
  }
}
