package dev.ordercdc.drill;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Controls the running compose stack. Set COMPOSE_FILE to include compose.ha.yaml. */
final class Stack {

  private final Map<String, String> env = readEnv();
  private final HttpClient http = HttpClient.newHttpClient();

  String kafka() {
    return "127.0.0.1:" + env.getOrDefault("KAFKA_PORT", "9092");
  }

  String registry() {
    return "http://127.0.0.1:" + env.getOrDefault("SCHEMA_REGISTRY_PORT", "8081");
  }

  Connection database() throws SQLException {
    return DriverManager.getConnection(
        "jdbc:postgresql://127.0.0.1:" + env.getOrDefault("POSTGRES_PORT", "5432") + "/shop",
        "postgres",
        env.get("POSTGRES_PASSWORD"));
  }

  /** SIGKILL: no shutdown hook runs, like a crash or a lost machine. */
  void kill(String service) {
    run("docker", "kill", "--signal", "SIGKILL", container(service));
  }

  /** Starts only this container. {@code docker compose start} would run its dependencies again. */
  void start(String service) {
    run("docker", "start", container(service));
  }

  void compose(String... arguments) {
    run(composeCommand(arguments));
  }

  private static String container(String service) {
    return "order-cdc-" + service + "-1";
  }

  private static void run(String... command) {
    try {
      Process process = startProcess(command);
      String output = new String(process.getInputStream().readAllBytes());
      if (process.waitFor() != 0) {
        throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
      }
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * Starts pgbench at a fixed rate. With a fixed rate a slow system cannot hide its delay by
   * receiving less work.
   */
  Process load(int changesPerSecond, Duration duration, int backdateMinutes) {
    int scriptsPerSecond = Math.max(1, changesPerSecond / 3); // db/load.sql makes three changes
    return startProcess(
        composeCommand(
            "exec",
            "-T",
            "postgres",
            "pgbench",
            "-U",
            "postgres",
            "--no-vacuum",
            "--file=/db/load.sql",
            "--define=backdate=" + backdateMinutes,
            "--rate=" + scriptsPerSecond,
            "--client=8",
            "--time=" + duration.toSeconds(),
            "shop"));
  }

  /** The pgbench process starts some time before its connections, so ask Postgres for those. */
  boolean loadIsRunning() {
    return number("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgbench'") > 0;
  }

  boolean appIsReady() {
    String port = env.getOrDefault("APP_PORT", "8080");
    try {
      return get("http://127.0.0.1:" + port + "/actuator/health/readiness").statusCode() == 200;
    } catch (IOException e) {
      return false;
    }
  }

  /** The Postgres process that sends the log to Debezium, or 0 if there is none. */
  long connectorConnection() {
    return number("SELECT active_pid FROM pg_replication_slots WHERE active");
  }

  /** True once the first snapshot is complete and its position is stored in Kafka. */
  boolean connectorPositionIsSaved() {
    String port = env.getOrDefault("CONNECT_PORT", "8083");
    try {
      String offsets =
          get("http://127.0.0.1:" + port + "/connectors/shop-connector/offsets").body();
      return offsets.contains("\"lsn\"") && !offsets.contains("\"snapshot_completed\":false");
    } catch (IOException e) {
      return false;
    }
  }

  /** The number a query returns, or 0 without a row or without an answer. */
  private long number(String query) {
    try (Connection database = database();
        var statement = database.createStatement();
        var row = statement.executeQuery(query)) {
      return row.next() ? row.getLong(1) : 0;
    } catch (SQLException e) {
      return 0;
    }
  }

  boolean alertIsFiring(String name) {
    String port = env.getOrDefault("PROMETHEUS_PORT", "9090");
    try {
      String alerts = get("http://127.0.0.1:" + port + "/api/v1/alerts").body();
      return alerts.matches(
          "(?s).*\"alertname\":\"" + name + "\"[^}]*}[^}]*}[^}]*\"state\":\"firing\".*");
    } catch (IOException e) {
      return false;
    }
  }

  private HttpResponse<String> get(String url) throws IOException {
    try {
      var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).build();
      return http.send(request, BodyHandlers.ofString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static String[] composeCommand(String... arguments) {
    List<String> command = new ArrayList<>(List.of("docker", "compose"));
    command.addAll(List.of(arguments));
    return command.toArray(String[]::new);
  }

  private static Process startProcess(String... command) {
    try {
      return new ProcessBuilder(command).redirectErrorStream(true).start();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Map<String, String> readEnv() {
    Map<String, String> values = new HashMap<>();
    try {
      for (String line : Files.readAllLines(Path.of(".env"))) {
        int equals = line.indexOf('=');
        if (equals > 0 && !line.startsWith("#")) {
          values.put(line.substring(0, equals).trim(), line.substring(equals + 1).trim());
        }
      }
    } catch (IOException e) {
      throw new IllegalStateException("copy .env.example to .env first", e);
    }
    return values;
  }
}
