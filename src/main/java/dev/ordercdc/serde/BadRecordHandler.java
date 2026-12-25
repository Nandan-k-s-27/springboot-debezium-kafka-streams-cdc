package dev.ordercdc.serde;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.io.IOException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;

/**
 * Sends unreadable records to the dead-letter topic, but stops when the Schema Registry is the
 * problem.
 *
 * <p>Both cases reach this handler as a failed deserialization. With the built-in handler alone, a
 * registry outage would move every good record to the dead-letter topic.
 */
public class BadRecordHandler extends LogAndContinueExceptionHandler {

  private static final int NOT_FOUND = 404;

  @Override
  public Response handleError(
      ErrorHandlerContext context, ConsumerRecord<byte[], byte[]> record, Exception exception) {
    return isRegistryOutage(exception)
        ? Response.fail()
        : super.handleError(context, record, exception);
  }

  static boolean isRegistryOutage(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      boolean outage =
          switch (cause) {
            // An id the registry does not know means the bytes were not written by our serializers
            case RestClientException e -> e.getStatus() != NOT_FOUND;
            case RetriableException e -> true;
            // Avro reports truncated or corrupt data as IOExceptions too
            case EOFException e -> false;
            case IOException e -> !e.getClass().getName().startsWith("org.apache.avro.");
            default -> false;
          };
      if (outage) {
        return true;
      }
    }
    return false;
  }
}
