package dev.ordercdc.serde;

import static org.assertj.core.api.Assertions.assertThat;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.stream.Stream;
import org.apache.avro.AvroRuntimeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class BadRecordHandlerTest {

  static Stream<Exception> registryProblems() {
    return Stream.of(
        new ConnectException("refused"),
        new SocketTimeoutException("timed out"),
        new UnknownHostException("schema-registry"),
        new IOException("connection closed"),
        new TimeoutException("timed out"),
        new RestClientException("unavailable", 503, 50301),
        new RestClientException("unauthorized", 401, 40101));
  }

  static Stream<Exception> recordProblems() {
    return Stream.of(
        new SerializationException("Unknown magic byte!"),
        new RestClientException("Schema 99 not found", 404, 40403),
        new EOFException(),
        new org.apache.avro.InvalidNumberEncodingException("Invalid int encoding"),
        new AvroRuntimeException("Malformed data"),
        new IllegalArgumentException("field __lsn: expected Long but found nothing"));
  }

  @ParameterizedTest
  @MethodSource("registryProblems")
  void registryOutageStopsProcessing(Exception cause) {
    assertThat(BadRecordHandler.isRegistryOutage(new SerializationException("failed", cause)))
        .isTrue();
  }

  @ParameterizedTest
  @MethodSource("recordProblems")
  void badRecordDoesNotStopProcessing(Exception cause) {
    assertThat(BadRecordHandler.isRegistryOutage(new SerializationException("failed", cause)))
        .isFalse();
  }
}
