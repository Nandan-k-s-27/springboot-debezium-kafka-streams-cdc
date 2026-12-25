package dev.ordercdc;

import static org.awaitility.Awaitility.await;

import dev.ordercdc.topology.Topics;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Postgres, Kafka, Schema Registry and Debezium, set up from the same files as the compose stack.
 * Started once and shared by all test classes; Testcontainers removes everything at the end.
 */
final class Pipeline {

  static final String DLQ = "order-cdc.dlq";

  private static final String DEBEZIUM_PASSWORD = "secret";
  private static final Network NETWORK = Network.newNetwork();

  static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer("postgres:18.7")
          .withNetwork(NETWORK)
          .withNetworkAliases("postgres")
          .withDatabaseName("shop")
          .withEnv("DEBEZIUM_PASSWORD", DEBEZIUM_PASSWORD)
          .withEnv("MONITOR_PASSWORD", "unused")
          .withCopyFileToContainer(
              MountableFile.forHostPath("db/schema.sql"), "/docker-entrypoint-initdb.d/schema.sql")
          .withCommand("postgres", "-c", "wal_level=logical");

  static final KafkaContainer KAFKA =
      new KafkaContainer(
              DockerImageName.parse(
                      System.getenv().getOrDefault("KAFKA_IMAGE", "apache/kafka:4.4.0"))
                  .asCompatibleSubstituteFor("apache/kafka"))
          .withNetwork(NETWORK)
          .withListener("kafka:19092")
          .withEnv("KAFKA_HEAP_OPTS", "-Xmx256m")
          .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

  static final GenericContainer<?> SCHEMA_REGISTRY =
      new GenericContainer<>("confluentinc/cp-schema-registry:8.4.1")
          .withNetwork(NETWORK)
          .withNetworkAliases("schema-registry")
          .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
          .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
          .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
          .withEnv("SCHEMA_REGISTRY_HEAP_OPTS", "-Xmx128m")
          .withExposedPorts(8081)
          .waitingFor(Wait.forHttp("/subjects"))
          .dependsOn(KAFKA);

  static final GenericContainer<?> CONNECT =
      new GenericContainer<>("order-cdc-connect") // built by the Gradle task connectImage
          .withNetwork(NETWORK)
          .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
          .withEnv("GROUP_ID", "test")
          .withEnv("CONFIG_STORAGE_TOPIC", "connect.configs")
          .withEnv("OFFSET_STORAGE_TOPIC", "connect.offsets")
          .withEnv("STATUS_STORAGE_TOPIC", "connect.status")
          .withEnv("CONNECT_CONFIG_PROVIDERS", "directory")
          .withEnv(
              "CONNECT_CONFIG_PROVIDERS_DIRECTORY_CLASS",
              "org.apache.kafka.common.config.provider.DirectoryConfigProvider")
          .withEnv("HEAP_OPTS", "-Xmx320m")
          .withCopyToContainer(Transferable.of(DEBEZIUM_PASSWORD), "/run/secrets/debezium_password")
          .withExposedPorts(8083)
          .waitingFor(Wait.forHttp("/connectors").withStartupTimeout(Duration.ofMinutes(3)))
          .dependsOn(KAFKA);

  static {
    Startables.deepStart(POSTGRES, SCHEMA_REGISTRY, CONNECT).join();
    createTopics();
    registerConnector();
  }

  private Pipeline() {}

  static String registryUrl() {
    return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
  }

  private static void createTopics() {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
      List<NewTopic> topics =
          Stream.of(
                  Topics.ORDERS,
                  Topics.CUSTOMERS,
                  Topics.ENRICHED_ORDERS,
                  Topics.SEGMENT_TOTALS,
                  DLQ,
                  "__debezium-heartbeat.cdc")
              .map(name -> new NewTopic(name, 3, (short) 1))
              .toList();
      admin.createTopics(topics).all().toCompletionStage().toCompletableFuture().join();
    }
  }

  private static void registerConnector() {
    String connector =
        "http://"
            + CONNECT.getHost()
            + ":"
            + CONNECT.getMappedPort(8083)
            + "/connectors/shop-connector";
    try (HttpClient http = HttpClient.newHttpClient()) {
      String config = Files.readString(Path.of("connect/shop-connector.json"));
      var put =
          HttpRequest.newBuilder(URI.create(connector + "/config"))
              .header("Content-Type", "application/json")
              .PUT(BodyPublishers.ofString(config))
              .build();
      var response = http.send(put, BodyHandlers.ofString());
      if (response.statusCode() / 100 != 2) {
        throw new IllegalStateException("connector rejected: " + response.body());
      }
      var statusRequest = HttpRequest.newBuilder(URI.create(connector + "/status")).build();
      await("connector task running")
          // Another thread would wait for this class to be initialised, which waits for the result
          .pollInSameThread()
          .atMost(Duration.ofMinutes(1))
          .failFast(
              "connector failed",
              () -> status(http, statusRequest).contains("\"state\":\"FAILED\""))
          .until(
              () -> status(http, statusRequest),
              body -> body.matches("(?s).*\"tasks\":\\[\\{[^]]*\"state\":\"RUNNING\".*"));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static String status(HttpClient http, HttpRequest request)
      throws IOException, InterruptedException {
    String body = http.send(request, BodyHandlers.ofString()).body();
    if (body.contains("\"state\":\"FAILED\"")) {
      System.err.println(body); // holds the stack trace
    }
    return body;
  }
}
