package dev.ordercdc.serde;

import dev.ordercdc.topology.Topics;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.io.IOException;
import java.util.Set;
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
 *
 * <p>Only records of the two source topics may be skipped. A skipped internal record would leave a
 * total wrong for good.
 */
public class BadRecordHandler extends LogAndContinueExceptionHandler {

  private static final Set<String> MAY_SKIP = Set.of(Topics.ORDERS, Topics.CUSTOMERS);

  /**
   * The registry's own codes for an unknown schema id: "subject not found" (older servers, mock
   * registry) and "schema not found". The HTTP status 404 alone may also come from a proxy.
   */
  private static final Set<Integer> UNKNOWN_SCHEMA = Set.of(40401, 40403);

  @Override
  public Response handleError(
      ErrorHandlerContext context, ConsumerRecord<byte[], byte[]> record, Exception exception) {
    boolean mustStop = !MAY_SKIP.contains(context.topic()) || isRegistryOutage(exception);
    return mustStop ? Response.fail() : super.handleError(context, record, exception);
  }

  static boolean isRegistryOutage(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      boolean outage =
          switch (cause) {
            // An id the registry does not know means the bytes were not written by our serializers
            case RestClientException e -> !UNKNOWN_SCHEMA.contains(e.getErrorCode());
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
