package dev.ordercdc.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.avro.SegmentTotal;
import dev.ordercdc.serde.AvroSerdes;
import dev.ordercdc.serde.BadRecordHandler;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OrderEnrichmentTopologyTest {

  private static final String REGISTRY_SCOPE = "topology-test";
  private static final Map<String, String> REGISTRY =
      Map.of("schema.registry.url", "mock://" + REGISTRY_SCOPE);
  private static final String DLQ = "order-cdc.dlq";

  /** Start of a 5-minute window. */
  private static final Instant TEN = Instant.parse("2026-01-01T10:00:00Z");

  private static final Duration DEDUPE_WINDOW = Duration.ofHours(24);
  private static final Duration GRACE = Duration.ofMinutes(1);
  private static final Duration IDLE = Duration.ofMinutes(5);
  private static final long CLOSING_ORDER = 900;
  private static final String RETAIL_AT_TEN = "RETAIL@2026-01-01T10:00:00Z";

  @TempDir Path stateDir;

  private TopologyTestDriver driver;
  private KafkaAvroSerializer avro;
  private TestInputTopic<String, byte[]> orders;
  private TestInputTopic<String, byte[]> customers;
  private TestOutputTopic<String, EnrichedOrder> enriched;
  private TestOutputTopic<String, SegmentTotal> totals;
  private TestOutputTopic<byte[], byte[]> deadLetters;
  private long lsn = 1000;

  @BeforeEach
  void start() {
    Properties config = new Properties();
    config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
    config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
    config.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
    config.put(StreamsConfig.ENSURE_EXPLICIT_INTERNAL_RESOURCE_NAMING_CONFIG, true);
    config.put(
        StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDbConfig.class.getName());
    config.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, DLQ);
    config.put(
        StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, BadRecordHandler.class);

    driver = new TopologyTestDriver(topology(), config, TEN);
    avro = new KafkaAvroSerializer();
    avro.configure(
        Map.of(
            "schema.registry.url",
            "mock://" + REGISTRY_SCOPE,
            "avro.use.logical.type.converters",
            true),
        false);
    TopologySerdes serdes = AvroSerdes.create(REGISTRY);
    orders =
        driver.createInputTopic(Topics.ORDERS, new StringSerializer(), new ByteArraySerializer());
    customers =
        driver.createInputTopic(
            Topics.CUSTOMERS, new StringSerializer(), new ByteArraySerializer());
    enriched = output(Topics.ENRICHED_ORDERS, serdes.enrichedOrder().deserializer());
    totals = output(Topics.SEGMENT_TOTALS, serdes.segmentTotal().deserializer());
    deadLetters =
        driver.createOutputTopic(DLQ, new ByteArrayDeserializer(), new ByteArrayDeserializer());
  }

  @AfterEach
  void stop() {
    driver.close();
    MockSchemaRegistry.dropScope(REGISTRY_SCOPE);
  }

  @Nested
  class EnrichedOrders {

    @Test
    void joinsTheCustomerAndKeysByOrder() {
      customer("c", 7, "PREMIUM", TEN);
      order("c", 1, 7, "NEW", "12.50", null, TEN);

      var record = enriched.readRecord();
      assertThat(record.key()).isEqualTo("1");
      assertThat(record.getValue().getSegment()).isEqualTo("PREMIUM");
      assertThat(record.getValue().getCountry()).isEqualTo("IN");
      assertThat(record.getValue().getAmount()).isEqualByComparingTo("12.50");
      assertThat(record.getValue().getOperation()).isEqualTo("CREATE");
      assertThat(record.getValue().getSourceCommittedAt()).isEqualTo(TEN);
    }

    @Test
    void repeatedEventGivesOneRow() {
      GenericRecord change = DebeziumRows.order("c", 1, 7, "NEW", "10.00", null, 500, TEN);

      sendOrder(change);
      sendOrder(change);

      assertThat(enriched.readValuesToList()).hasSize(1);
    }

    @Test
    void resendOfSeveralChangesKeepsTheLatestState() {
      customer("c", 7, "RETAIL", TEN);
      GenericRecord created = DebeziumRows.order("c", 1, 7, "NEW", "10.00", null, 500, TEN);
      GenericRecord paid = DebeziumRows.order("u", 1, 7, "PAID", "10.00", TEN, 501, TEN);

      List.of(created, paid, created, paid).forEach(change -> sendOrder(change));
      assertThat(enriched.readValuesToList()).hasSize(2);

      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));
    }

    /**
     * Ids are forgotten after the dedupe window, measured in commit time. An older resend is
     * published again. The totals stay right, because a resend ends with the latest state.
     */
    @Test
    void resendOlderThanTheDedupeWindowIsPublishedAgainButNotCountedTwice() {
      customer("c", 7, "RETAIL", TEN);
      GenericRecord created = DebeziumRows.order("c", 1, 7, "NEW", "10.00", null, 500, TEN);
      GenericRecord paid = DebeziumRows.order("u", 1, 7, "PAID", "10.00", TEN, 501, TEN);
      Instant afterTheWindow = TEN.plus(DEDUPE_WINDOW).plusSeconds(1);

      sendOrder(created);
      sendOrder(paid);
      sendOrder(
          DebeziumRows.order("c", 2, 7, "NEW", "1.00", null, 600, afterTheWindow), afterTheWindow);
      assertThat(enriched.readValuesToList()).hasSize(3);

      sendOrder(created);
      sendOrder(paid);
      assertThat(enriched.readValuesToList())
          .extracting(EnrichedOrder::getEventId)
          .containsExactly("shop.orders:1:500", "shop.orders:1:501");

      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));
    }

    /** A snapshot carries the current log position, which the next change can have as well. */
    @Test
    void changeAtTheLogPositionOfASnapshotRowIsKept() {
      customer("c", 7, "RETAIL", TEN);
      sendOrder(DebeziumRows.order("r", 1, 7, "NEW", "10.00", null, 500, TEN));
      sendOrder(DebeziumRows.order("u", 1, 7, "PAID", "10.00", TEN, 500, TEN));

      assertThat(enriched.readValuesToList())
          .extracting(EnrichedOrder::getOperation)
          .containsExactly("SNAPSHOT", "UPDATE");
      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));
    }

    @Test
    void commitTimeFarAheadOfKafkaIsNotUsedAsEventTime() {
      order("c", 1, 7, "NEW", "10.00", null, TEN.plus(Duration.ofHours(2)));
      order("c", 2, 7, "NEW", "10.00", null, TEN);

      assertThat(enriched.readRecordsToList())
          .hasSize(2)
          .allSatisfy(record -> assertThat(record.getRecordTime()).isEqualTo(TEN));
    }

    @Test
    void repeatedDeleteGivesOneRowWithTheLastValues() {
      customer("c", 7, "RETAIL", TEN);
      GenericRecord deleted = DebeziumRows.order("d", 1, 7, "PAID", "10.00", TEN, 500, TEN);

      sendOrder(deleted);
      sendOrder(deleted);

      assertThat(enriched.readValuesToList())
          .singleElement()
          .satisfies(order -> {
            assertThat(order.getOperation()).isEqualTo("DELETE");
            assertThat(order.getSegment()).isEqualTo("RETAIL");
          });
    }

    @Test
    void differentChangesOfOneOrderAreAllKept() {
      order("c", 1, 7, "NEW", "10.00", null, TEN);
      order("u", 1, 7, "PAID", "10.00", TEN, TEN);
      order("u", 1, 7, "SHIPPED", "10.00", TEN, TEN);

      assertThat(enriched.readValuesToList())
          .extracting(EnrichedOrder::getStatus)
          .containsExactly("NEW", "PAID", "SHIPPED");
    }

    @Test
    void unknownCustomerIsKeptAndMarked() {
      order("c", 1, 99, "NEW", "10.00", null, TEN);

      EnrichedOrder order = enriched.readValue();
      assertThat(order.getSegment()).isEqualTo("UNKNOWN");
      assertThat(order.getCountry()).isNull();
    }

    @Test
    void deletedCustomerNoLongerJoins() {
      customer("c", 7, "RETAIL", TEN);
      customer("d", 7, "", TEN); // only the key survives in a deleted customer row
      order("c", 1, 7, "NEW", "10.00", null, TEN);

      assertThat(enriched.readValue().getSegment()).isEqualTo("UNKNOWN");
    }

    @Test
    void tombstoneIsIgnored() {
      orders.pipeInput("1", null);

      assertThat(enriched.isEmpty()).isTrue();
      assertThat(deadLetters.isEmpty()).isTrue();
    }
  }

  @Nested
  class SegmentTotals {

    @BeforeEach
    void knownCustomer() {
      customer("c", 7, "RETAIL", TEN);
    }

    @Test
    void appearOnlyAfterTheWindowCloses() {
      paidOrder(1, "10.00", TEN);
      paidOrder(2, "2.50", TEN.plusSeconds(60));
      checkForClosedWindows();
      assertThat(totals.isEmpty()).isTrue();

      closeWindows();

      SegmentTotal total = totals.readValue();
      assertThat(total.getSegment()).isEqualTo("RETAIL");
      assertThat(total.getWindowStart()).isEqualTo(TEN);
      assertThat(total.getWindowEnd()).isEqualTo(TEN.plus(Duration.ofMinutes(5)));
      assertThat(total.getOrderCount()).isEqualTo(2);
      assertThat(total.getTotalAmount()).isEqualByComparingTo("12.50");
      assertThat(total.getRevision()).isEqualTo(1);
      assertThat(totals.isEmpty()).isTrue();
    }

    @Test
    void countAnOrderOnceHoweverOftenItsStatusChanges() {
      order("c", 1, 7, "NEW", "10.00", null, TEN);
      order("u", 1, 7, "PAID", "10.00", TEN, TEN);
      order("u", 1, 7, "SHIPPED", "10.00", TEN, TEN);
      order("u", 1, 7, "DELIVERED", "10.00", TEN, TEN);
      closeWindows();

      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));
    }

    @Test
    void leaveOutUnpaidOrders() {
      order("c", 1, 7, "NEW", "10.00", null, TEN);
      closeWindows();

      assertThat(totals.isEmpty()).isTrue();
    }

    @Test
    void windowStartIsInclusiveAndEndIsExclusive() {
      paidOrder(1, "1.00", Instant.parse("2026-01-01T10:04:59.999999Z"));
      paidOrder(2, "2.00", Instant.parse("2026-01-01T10:05:00Z"));
      closeWindows();

      assertThat(latestTotals())
          .containsOnly(
              Map.entry(RETAIL_AT_TEN, "1 x 1.00"),
              Map.entry("RETAIL@2026-01-01T10:05:00Z", "1 x 2.00"));
    }

    @Test
    void lateOrderPublishesACorrection() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      assertThat(totals.readValue().getRevision()).isEqualTo(1);

      paidOrder(2, "5.00", TEN); // paid in the closed window, seen only now
      checkForClosedWindows();

      SegmentTotal correction = totals.readValue();
      assertThat(correction.getRevision()).isEqualTo(2);
      assertThat(correction.getOrderCount()).isEqualTo(2);
      assertThat(correction.getTotalAmount()).isEqualByComparingTo("15.00");
    }

    @Test
    void cancelledAndDeletedOrdersAreSubtracted() {
      paidOrder(1, "10.00", TEN);
      paidOrder(2, "20.00", TEN);
      paidOrder(3, "40.00", TEN);
      closeWindows();
      assertThat(latestTotals()).containsEntry(RETAIL_AT_TEN, "3 x 70.00");

      order("u", 1, 7, "CANCELLED", "10.00", TEN, TEN);
      order("d", 2, 7, "PAID", "20.00", TEN, TEN);
      checkForClosedWindows();

      assertThat(latestTotals()).containsEntry(RETAIL_AT_TEN, "1 x 40.00");
    }

    @Test
    void windowThatBecomesEmptyAfterPublishingIsCorrectedToZero() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      order("d", 1, 7, "PAID", "10.00", TEN, TEN);
      checkForClosedWindows();

      assertThat(latestTotals()).containsEntry(RETAIL_AT_TEN, "0 x 0.00");
    }

    @Test
    void windowThatEmptiesBeforeClosingIsNeverPublished() {
      paidOrder(1, "10.00", TEN);
      order("u", 1, 7, "CANCELLED", "10.00", TEN, TEN);
      closeWindows();

      assertThat(totals.isEmpty()).isTrue();
    }

    @Test
    void amountChangeReplacesTheOldAmount() {
      paidOrder(1, "10.00", TEN);
      order("u", 1, 7, "PAID", "12.00", TEN, TEN);
      closeWindows();

      assertThat(latestTotals()).containsEntry(RETAIL_AT_TEN, "1 x 12.00");
    }

    @Test
    void customerThatArrivesLateMovesTheSaleOutOfUnknown() {
      order("c", 1, 8, "PAID", "10.00", TEN, TEN);
      closeWindows();
      assertThat(latestTotals()).containsEntry("UNKNOWN@2026-01-01T10:00:00Z", "1 x 10.00");

      customer("c", 8, "BUSINESS", TEN);
      checkForClosedWindows();

      assertThat(latestTotals())
          .containsEntry("UNKNOWN@2026-01-01T10:00:00Z", "0 x 0.00")
          .containsEntry("BUSINESS@2026-01-01T10:00:00Z", "1 x 10.00");
    }

    @Test
    void customerUpdateMovesSalesOnlyWhenTheSegmentChanges() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      latestTotals();

      customer("u", 7, "RETAIL", TEN);
      checkForClosedWindows();
      assertThat(totals.isEmpty()).isTrue();

      customer("u", 7, "PREMIUM", TEN);
      checkForClosedWindows();
      assertThat(latestTotals())
          .containsEntry(RETAIL_AT_TEN, "0 x 0.00")
          .containsEntry("PREMIUM@2026-01-01T10:00:00Z", "1 x 10.00");
    }

    /**
     * The join compares hashes of the stored order. Hashed as Avro, the order would register its
     * schema for the join's own topic, and an edited schema would break the join.
     */
    @Test
    void joinDoesNotDependOnTheSchemaOfTheStoredOrder() throws Exception {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));

      assertThat(MockSchemaRegistry.getClientForScope(REGISTRY_SCOPE).getAllSubjects())
          .isNotEmpty()
          .noneMatch(subject -> subject.contains("subscription-registration"));
    }

    @Test
    void orderThatMovesToAnotherCustomerMovesToThatSegment() {
      customer("c", 8, "PREMIUM", TEN);
      paidOrder(1, "10.00", TEN);
      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));

      order("u", 1, 8, "PAID", "10.00", TEN, TEN);
      checkForClosedWindows();

      assertThat(latestTotals())
          .containsOnly(
              Map.entry(RETAIL_AT_TEN, "0 x 0.00"),
              Map.entry("PREMIUM@2026-01-01T10:00:00Z", "1 x 10.00"));
    }

    @Test
    void changedPaymentTimeMovesTheSaleToAnotherWindow() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      assertThat(latestTotals()).containsExactlyEntriesOf(Map.of(RETAIL_AT_TEN, "1 x 10.00"));

      order("u", 1, 7, "PAID", "10.00", TEN.plus(Duration.ofMinutes(5)), TEN);
      checkForClosedWindows();

      assertThat(latestTotals())
          .containsOnly(
              Map.entry(RETAIL_AT_TEN, "0 x 0.00"),
              Map.entry("RETAIL@2026-01-01T10:05:00Z", "1 x 10.00"));
    }

    @Test
    void cancelledOrderThatIsPaidAgainCountsAgain() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      order("u", 1, 7, "CANCELLED", "10.00", TEN, TEN);
      checkForClosedWindows();
      order("u", 1, 7, "PAID", "10.00", TEN, TEN);
      checkForClosedWindows();

      assertThat(totals.readValuesToList())
          .extracting(SegmentTotal::getRevision, SegmentTotal::getOrderCount)
          .containsExactly(tuple(1, 1L), tuple(2, 0L), tuple(3, 1L));
    }

    @Test
    void newSnapshotDoesNotCountOrdersAgain() {
      paidOrder(1, "10.00", TEN);
      closeWindows();
      latestTotals();

      order("r", 1, 7, "PAID", "10.00", TEN, TEN.plus(Duration.ofHours(1)));
      checkForClosedWindows();

      assertThat(totals.isEmpty()).isTrue();
    }

    @Test
    void lastWindowIsPublishedEvenIfNoFurtherOrderArrives() {
      paidOrder(1, "10.00", TEN);

      driver.advanceWallClockTime(Duration.ofMinutes(5).plus(GRACE));
      assertThat(totals.isEmpty()).isTrue();
      driver.advanceWallClockTime(IDLE);

      assertThat(latestTotals()).containsEntry(RETAIL_AT_TEN, "1 x 10.00");
    }
  }

  @Nested
  class BadRecords {

    @Test
    void bytesThatAreNotAvroGoToTheDeadLetterTopic() {
      orders.pipeInput("1", new byte[] {42, 1, 2, 3});
      order("c", 2, 7, "NEW", "10.00", null, TEN);

      assertThat(deadLetters.readRecordsToList())
          .singleElement()
          .satisfies(letter -> assertThat(letter.value()).containsExactly(42, 1, 2, 3));
      assertThat(enriched.readValuesToList()).hasSize(1);
    }

    @Test
    void recordWithAMissingFieldGoesToTheDeadLetterTopic() {
      GenericRecord row = DebeziumRows.order("c", 1, 7, "NEW", "10.00", null, 500, TEN);
      row.put("__lsn", null);

      sendOrder(row);

      assertThat(deadLetters.readRecordsToList()).hasSize(1);
      assertThat(enriched.isEmpty()).isTrue();
    }

    @Test
    void timestampThatDoesNotFitOurSchemaGoesToTheDeadLetterTopic() {
      order("c", 1, 7, "PAID", "10.00", Instant.parse("+294260-01-01T00:00:00Z"), TEN);
      order("c", 2, 7, "NEW", "10.00", null, TEN);

      assertThat(deadLetters.readRecordsToList()).hasSize(1);
      assertThat(enriched.readValuesToList()).hasSize(1);
    }

    @Test
    void unknownSchemaIdGoesToTheDeadLetterTopic() {
      orders.pipeInput("1", new byte[] {0, 0, 0, 99, 99, 1, 2, 3});

      assertThat(deadLetters.readRecordsToList()).hasSize(1);
    }
  }

  /**
   * State and internal topics are found by name after an upgrade. If this fails, read "Changing the
   * topology" in ops/runbook.md before updating the file.
   */
  @Test
  void topologyIsUnchanged() throws Exception {
    Path expected = Path.of("src/test/resources/topology.txt");
    String actual = topology().describe().toString().replace("\r\n", "\n");
    if (Boolean.getBoolean("updateTopology")) {
      Files.createDirectories(expected.getParent());
      Files.writeString(expected, actual);
    }
    assertThat(actual).isEqualTo(Files.readString(expected).replace("\r\n", "\n"));
  }

  private static Topology topology() {
    StreamsBuilder builder = new StreamsBuilder();
    OrderEnrichmentTopology.build(
        builder,
        AvroSerdes.create(REGISTRY),
        new TopologySettings(DEDUPE_WINDOW, GRACE, IDLE),
        PipelineMetrics.NONE);
    return builder.build();
  }

  private <V> TestOutputTopic<String, V> output(String topic, Deserializer<V> values) {
    return driver.createOutputTopic(topic, new StringDeserializer(), values);
  }

  private void customer(String op, long id, String segment, Instant committedAt) {
    GenericRecord row = DebeziumRows.customer(op, id, segment, lsn++, committedAt);
    customers.pipeInput(Long.toString(id), avro.serialize(Topics.CUSTOMERS, row));
  }

  private void order(
      String op,
      long id,
      long customer,
      String status,
      String amount,
      Instant paidAt,
      Instant committedAt) {
    sendOrder(DebeziumRows.order(op, id, customer, status, amount, paidAt, lsn++, committedAt));
  }

  private void paidOrder(long id, String amount, Instant paidAt) {
    order("c", id, 7, "PAID", amount, paidAt, TEN);
  }

  private void sendOrder(GenericRecord row) {
    sendOrder(row, TEN);
  }

  private void sendOrder(GenericRecord row, Instant sentAt) {
    orders.pipeInput(row.get("id").toString(), avro.serialize(Topics.ORDERS, row), sentAt);
  }

  /**
   * Moves event time past every window used here. An order that is paid and then cancelled reaches
   * all parts of the topology and leaves no total behind.
   */
  private void closeWindows() {
    Instant later = TEN.plus(Duration.ofMinutes(30));
    order("c", CLOSING_ORDER, 7, "PAID", "1.00", later, later);
    order("u", CLOSING_ORDER, 7, "CANCELLED", "1.00", later, later);
    checkForClosedWindows();
  }

  private void checkForClosedWindows() {
    driver.advanceWallClockTime(PublishClosedWindows.CHECK_INTERVAL);
  }

  private Map<String, String> latestTotals() {
    Map<String, String> latest = new TreeMap<>();
    totals
        .readKeyValuesToList()
        .forEach(total ->
            latest.put(
                total.key,
                total.value.getOrderCount()
                    + " x "
                    + total.value.getTotalAmount().toPlainString()));
    return latest;
  }
}
