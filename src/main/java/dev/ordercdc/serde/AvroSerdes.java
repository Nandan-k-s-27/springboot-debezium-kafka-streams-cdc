package dev.ordercdc.serde;

import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.topology.TopologySerdes;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.util.ClassSecurityValidator;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

/** Builds the topology's serdes from the Schema Registry settings. */
public final class AvroSerdes {

  static {
    // Avro loads classes named in a schema only from trusted packages. Trust our generated ones.
    String generated = OrderChange.class.getPackageName();
    ClassSecurityValidator.setGlobal(
        ClassSecurityValidator.composite(
            ClassSecurityValidator.getGlobal(), type -> type.getPackageName().equals(generated)));
  }

  private AvroSerdes() {}

  /**
   * @param registryConfig {@code schema.registry.url} and any other registry client settings
   */
  public static TopologySerdes create(Map<String, ?> registryConfig) {
    return new TopologySerdes(
        rows(registryConfig, ChangeRow::toOrderChange),
        rows(registryConfig, ChangeRow::toCustomer),
        records(registryConfig),
        records(registryConfig),
        records(registryConfig),
        records(registryConfig),
        records(registryConfig));
  }

  private static <T extends SpecificRecord> Serde<T> records(Map<String, ?> registryConfig) {
    Serde<T> serde = new SpecificAvroSerde<>();
    serde.configure(registryConfig, false);
    return serde;
  }

  private static <T> Serde<T> rows(Map<String, ?> registryConfig, Function<ChangeRow, T> mapper) {
    Map<String, Object> config = new HashMap<>(registryConfig);
    config.put("avro.use.logical.type.converters", true); // decimals arrive as BigDecimal
    KafkaAvroDeserializer avro = new KafkaAvroDeserializer();
    avro.configure(config, false);
    Serializer<T> readOnly =
        (topic, value) -> {
          throw new UnsupportedOperationException("source records are only read");
        };
    return Serdes.serdeFrom(readOnly, new ChangeRowDeserializer<>(avro, mapper));
  }
}
