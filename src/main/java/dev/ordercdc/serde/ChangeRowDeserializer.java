package dev.ordercdc.serde;

import java.util.function.Function;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

/** Reads a Debezium record with the schema it was written with, then maps it to our own type. */
final class ChangeRowDeserializer<T> implements Deserializer<T> {

  private final Deserializer<Object> avro;
  private final Function<ChangeRow, T> mapper;

  ChangeRowDeserializer(Deserializer<Object> avro, Function<ChangeRow, T> mapper) {
    this.avro = avro;
    this.mapper = mapper;
  }

  @Override
  public T deserialize(String topic, byte[] data) {
    Object value = avro.deserialize(topic, data);
    if (value == null) {
      return null;
    }
    if (!(value instanceof GenericRecord fields)) {
      throw new SerializationException("expected an Avro record on " + topic);
    }
    try {
      return mapper.apply(new ChangeRow(fields));
    } catch (RuntimeException e) {
      throw new SerializationException("unusable change record on " + topic, e);
    }
  }

  @Override
  public void close() {
    avro.close();
  }
}
