package dev.ordercdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.drill.TopicReader;
import dev.ordercdc.drill.Totals;
import dev.ordercdc.serde.AvroSerdes;
import dev.ordercdc.topology.Topics;
import dev.ordercdc.topology.TopologySerdes;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** The whole path from a SQL statement to the output topics, with exactly-once processing. */
@DirtiesContext // stops the service before its state directory is deleted
@SpringBootTest(webEnvironment = WebEnvironment.NONE)
class OrderCdcIntegrationTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);

  @TempDir static Path stateDir;

  private final TopicReader reader = new TopicReader(Pipeline.KAFKA.getBootstrapServers());
  private final TopologySerdes serdes =
      AvroSerdes.create(Map.of("schema.registry.url", Pipeline.registryUrl()));

  @Autowired private StreamsBuilderFactoryBean streams;
  private Connection database;

  @DynamicPropertySource
  static void settings(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", Pipeline.KAFKA::getBootstrapServers);
    registry.add("spring.kafka.streams.state-dir", stateDir::toString);
    registry.add("app.schema-registry-url", Pipeline::registryUrl);
    registry.add("app.window-grace", () -> "PT0S");
    registry.add("app.idle-timeout", () -> "PT2S");
  }

  @BeforeEach
  void connect() throws SQLException {
    database =
        DriverManager.getConnection(
            Pipeline.POSTGRES.getJdbcUrl(),
            Pipeline.POSTGRES.getUsername(),
            Pipeline.POSTGRES.getPassword());
  }

  @AfterEach
  void disconnect() throws SQLException {
    database.close();
  }

  @Test
  void insertUpdateAndDeleteEachArriveOnce() throws SQLException {
    long order = insertPaidOrder(insertCustomer("PREMIUM"), "10.00");
    // Two changes of one row in one transaction must keep different event ids
    execute(
        "BEGIN; UPDATE shop.orders SET status = 'SHIPPED' WHERE id = %1$d;"
            + " UPDATE shop.orders SET status = 'DELIVERED' WHERE id = %1$d; COMMIT",
        order);
    execute("DELETE FROM shop.orders WHERE id = %d", order);

    List<EnrichedOrder> changes = awaitChanges(order, 4);

    assertThat(changes)
        .extracting(EnrichedOrder::getOperation)
        .containsExactly("CREATE", "UPDATE", "UPDATE", "DELETE");
    assertThat(changes)
        .extracting(EnrichedOrder::getStatus)
        .containsExactly("PAID", "SHIPPED", "DELIVERED", "DELIVERED");
    assertThat(changes).extracting(EnrichedOrder::getEventId).doesNotHaveDuplicates();
    assertThat(changes).extracting(EnrichedOrder::getSourceLsn).isSorted();
    assertThat(changes).extracting(EnrichedOrder::getSegment).containsOnly("PREMIUM");
    awaitTotalsEqualSource();
  }

  @Test
  void customerAndOrderCreatedInOneTransactionAreJoined() throws SQLException {
    long order =
        queryForId(
            "WITH customer AS (INSERT INTO shop.customers (full_name, email, segment, country)"
                + " VALUES ('Test', 'test@example.com', 'BUSINESS', 'IN') RETURNING id)"
                + " INSERT INTO shop.orders (customer_id, amount, status, paid_at)"
                + " SELECT id, 5.00, 'PAID', now() - interval '10 minutes' FROM customer"
                + " RETURNING id");

    awaitChanges(order, 1);
    awaitTotalsEqualSource();
  }

  @Test
  void deletedCustomerAndItsOrdersLeaveTheTotals() throws SQLException {
    long customer = insertCustomer("BUSINESS");
    long order = insertPaidOrder(customer, "99.00");
    awaitTotalsEqualSource();

    execute("DELETE FROM shop.orders WHERE id = %d", order);
    execute("DELETE FROM shop.customers WHERE id = %d", customer);

    awaitChanges(order, 2);
    awaitTotalsEqualSource();
    // The insert and the delete. Without a dead letter only the offset shows that both were read
    awaitProcessed(awaitCustomerRecords(customer, 2).getLast());
    // A later transaction of the service. Once it is visible, so is a dead letter from before it
    awaitChanges(insertPaidOrder(insertCustomer("RETAIL"), "1.00"), 1);
    assertThat(reader.readAll(Topics.DEAD_LETTERS, new ByteArrayDeserializer()))
        .noneMatch(letter -> letter.key() != null && letter.key().equals(Long.toString(customer)));
  }

  @Test
  void redeliveredChangeProducesOneOutputRow() throws SQLException {
    long customer = insertCustomer("RETAIL");
    long order = insertPaidOrder(customer, "7.00");
    awaitChanges(order, 1);

    ConsumerRecord<String, byte[]> original =
        reader.readAll(Topics.ORDERS, new ByteArrayDeserializer()).stream()
            .filter(record -> record.key().equals(Long.toString(order)))
            .findFirst()
            .orElseThrow();
    send(original.key(), original.value());
    execute("UPDATE shop.orders SET status = 'SHIPPED' WHERE id = %d", order);

    // The update comes after the repeat on the same partition, so the repeat has been handled
    assertThat(awaitChanges(order, 2))
        .extracting(EnrichedOrder::getStatus)
        .containsExactly("PAID", "SHIPPED");
    awaitTotalsEqualSource();
  }

  @Test
  void unreadableBytesReachTheDeadLetterTopicOnceAndProcessingContinues() throws SQLException {
    send("bad-record", "not avro".getBytes());
    long order = insertPaidOrder(insertCustomer("RETAIL"), "3.00");

    awaitChanges(order, 1);
    await()
        .atMost(TIMEOUT)
        .untilAsserted(() ->
            assertThat(reader.readAll(Topics.DEAD_LETTERS, new ByteArrayDeserializer()))
                .filteredOn(letter -> "bad-record".equals(letter.key()))
                .singleElement()
                .satisfies(letter -> assertThat(letter.value()).isEqualTo("not avro".getBytes())));
  }

  @Test
  void newColumnInTheSourceDoesNotStopTheStream() throws SQLException {
    long customer = insertCustomer("RETAIL");
    insertPaidOrder(customer, "1.00");
    execute("ALTER TABLE shop.orders ADD COLUMN note text");
    long order = insertPaidOrder(customer, "2.00");

    awaitChanges(order, 1);
    awaitTotalsEqualSource();
  }

  @Test
  void newCustomerColumnsAndPersonalDataStayOutOfKafka() throws SQLException {
    execute("ALTER TABLE shop.customers ADD COLUMN phone text");
    long customer =
        queryForId(
            "INSERT INTO shop.customers (full_name, email, phone, segment, country)"
                + " VALUES ('marker-name', 'marker-email', 'marker-phone', 'RETAIL', 'IN')"
                + " RETURNING id");

    awaitCustomerRecords(customer, 1);

    // Avro stores text as plain bytes, so the raw records show every column that got through
    assertThat(reader.readAll(Topics.CUSTOMERS, new ByteArrayDeserializer()))
        .extracting(record -> new String(record.value(), StandardCharsets.ISO_8859_1))
        .noneMatch(value -> value.contains("marker-"));
  }

  @Test
  void logicalMessageInTheLogDoesNotStopTheStream() throws SQLException {
    long customer = insertCustomer("RETAIL");
    // Once a change has arrived, the slot exists, so the connector must read what follows
    awaitChanges(insertPaidOrder(customer, "4.00"), 1);

    execute("SELECT pg_logical_emit_message(false, 'x', 'y')");
    long order = insertPaidOrder(customer, "4.00");

    awaitChanges(order, 1);
  }

  @Test
  void infiniteCreationTimeIsRejected() throws SQLException {
    long customer = insertCustomer("RETAIL");
    String insert =
        "INSERT INTO shop.orders (customer_id, amount, created_at) VALUES (%d, 1.00, 'infinity')";

    assertThatThrownBy(() -> execute(insert, customer))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("orders_created_at_check");
  }

  @Test
  void changesWrittenBeforeAndDuringAStopArriveExactlyOnce() throws Exception {
    long customer = insertCustomer("PREMIUM");
    int before = 40;
    int whileDown = 40;
    long first = insertPaidOrder(customer, "1.00");
    for (int i = 1; i < before; i++) {
      insertPaidOrder(customer, "1.00");
    }
    streams.stop();
    long last = first;
    for (int i = 0; i < whileDown; i++) {
      last = insertPaidOrder(customer, "1.00");
    }
    streams.start();

    awaitChanges(last, 1);
    awaitTotalsEqualSource();
    assertThat(changesOfCustomer(customer))
        .hasSize(before + whileDown)
        .extracting(EnrichedOrder::getEventId)
        .doesNotHaveDuplicates();
  }

  private List<EnrichedOrder> awaitChanges(long order, int count) {
    return await()
        .atMost(TIMEOUT)
        .until(
            () -> enrichedOrders().stream().filter(change -> change.getOrderId() == order).toList(),
            changes -> changes.size() >= count);
  }

  private List<ConsumerRecord<String, byte[]>> awaitCustomerRecords(long customer, int count) {
    return await()
        .atMost(TIMEOUT)
        .until(() -> customerRecords(customer), records -> records.size() >= count);
  }

  private List<ConsumerRecord<String, byte[]>> customerRecords(long customer) {
    return reader.readAll(Topics.CUSTOMERS, new ByteArrayDeserializer()).stream()
        .filter(record -> record.key().equals(Long.toString(customer)))
        .toList();
  }

  /** Waits until the service has committed an offset behind this record. */
  private static void awaitProcessed(ConsumerRecord<?, ?> record) {
    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
    try (Admin admin =
        Admin.create(Map.of("bootstrap.servers", Pipeline.KAFKA.getBootstrapServers()))) {
      await().atMost(TIMEOUT).until(() -> committedOffset(admin, partition) > record.offset());
    }
  }

  private static long committedOffset(Admin admin, TopicPartition partition) throws Exception {
    Map<TopicPartition, OffsetAndMetadata> offsets =
        admin.listConsumerGroupOffsets("order-cdc").partitionsToOffsetAndMetadata().get();
    OffsetAndMetadata committed = offsets.get(partition);
    return committed == null ? -1 : committed.offset();
  }

  private void awaitTotalsEqualSource() {
    await()
        .atMost(TIMEOUT)
        .untilAsserted(() ->
            assertThat(Totals.published(reader, serdes.segmentTotal().deserializer()))
                .isEqualTo(Totals.inSource(database)));
  }

  private List<EnrichedOrder> changesOfCustomer(long customer) {
    return enrichedOrders().stream().filter(change -> change.getCustomerId() == customer).toList();
  }

  private List<EnrichedOrder> enrichedOrders() {
    return reader.readAll(Topics.ENRICHED_ORDERS, serdes.enrichedOrder().deserializer()).stream()
        .map(ConsumerRecord::value)
        .toList();
  }

  private long insertCustomer(String segment) throws SQLException {
    return queryForId(
        "INSERT INTO shop.customers (full_name, email, segment, country)"
            + " VALUES ('Test', 'test@example.com', '%s', 'IN') RETURNING id",
        segment);
  }

  /** Paid ten minutes ago, so that its window is already over. */
  private long insertPaidOrder(long customer, String amount) throws SQLException {
    return queryForId(
        "INSERT INTO shop.orders (customer_id, amount, status, paid_at)"
            + " VALUES (%d, %s, 'PAID', now() - interval '10 minutes') RETURNING id",
        customer, amount);
  }

  private long queryForId(String sql, Object... values) throws SQLException {
    try (Statement statement = database.createStatement();
        ResultSet row = statement.executeQuery(sql.formatted(values))) {
      row.next();
      return row.getLong(1);
    }
  }

  private void execute(String sql, Object... values) throws SQLException {
    try (Statement statement = database.createStatement()) {
      statement.execute(sql.formatted(values));
    }
  }

  private void send(String key, byte[] value) {
    try (var producer =
        new KafkaProducer<>(
            Map.<String, Object>of("bootstrap.servers", Pipeline.KAFKA.getBootstrapServers()),
            new StringSerializer(),
            new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(Topics.ORDERS, key, value));
    }
  }
}
