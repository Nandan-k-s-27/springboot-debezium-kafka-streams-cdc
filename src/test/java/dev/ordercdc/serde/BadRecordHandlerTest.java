package dev.ordercdc.serde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.ordercdc.topology.Topics;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.avro.AvroRuntimeException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler.Response;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler.Result;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.junit.jupiter.api.Test;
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
        new RestClientException("unauthorized", 401, 40101),
        new RestClientException("a proxy's page, not JSON", 404, 50005),
        new RestClientException("HTTP 404 Not Found", 404, 404));
  }

  static Stream<Exception> recordProblems() {
    return Stream.of(
        new SerializationException("Unknown magic byte!"),
        new RestClientException("Schema 99 not found", 404, 40403),
        new RestClientException("Subject not found", 404, 40401),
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

  @Test
  void badSourceRecordIsSkippedAndKept() {
    Response response = handleUnreadableRecordOn("cdc.shop.orders");

    assertThat(response.result()).isEqualTo(Result.RESUME);
    assertThat(response.deadLetterQueueRecords()).hasSize(1);
  }

  @Test
  void badInternalRecordStopsProcessing() {
    Response response = handleUnreadableRecordOn("order-cdc-sales-by-window-repartition");

    assertThat(response.result()).isEqualTo(Result.FAIL);
    assertThat(response.deadLetterQueueRecords()).isEmpty();
  }

  private static Response handleUnreadableRecordOn(String topic) {
    byte[] key = {1};
    byte[] value = {42, 1, 2, 3};
    ErrorHandlerContext context = mock(ErrorHandlerContext.class);
    when(context.topic()).thenReturn(topic);
    when(context.sourceRawKey()).thenReturn(key);
    when(context.sourceRawValue()).thenReturn(value);
    BadRecordHandler handler = new BadRecordHandler();
    handler.configure(
        Map.of(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, Topics.DEAD_LETTERS));

    return handler.handleError(
        context,
        new ConsumerRecord<>(topic, 0, 0, key, value),
        new SerializationException("Unknown magic byte!"));
  }
}
