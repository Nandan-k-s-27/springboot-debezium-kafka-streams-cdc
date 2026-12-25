package dev.ordercdc.drill;

import dev.ordercdc.serde.AvroSerdes;
import dev.ordercdc.topology.Topics;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Failure drills and the load test. The stack must be running; see ops/runbook.md.
 *
 * <pre>
 *   ./gradlew drill --args="1 2"            drills 1 and 2
 *   ./gradlew drill --args="bench 60 300 600"  60 seconds each at 300 and 600 changes per second
 * </pre>
 */
public final class DrillRunner {

  private static final int CHANGES_PER_SECOND = 300;
  private static final int BACKDATE_MINUTES = 30;

  /** Only for telling a hung stack from a slow one. The drills report the times they measure. */
  private static final Duration PATIENCE = Duration.ofMinutes(6);

  private final Stack stack = new Stack();
  private final Outcome outcome = new Outcome(stack);
  private final TopicReader reader = new TopicReader(stack.kafka());
  private final List<String> failures = new ArrayList<>();
  private long enrichedBefore;
  private long deadLettersBefore;

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      System.err.println("usage: <drill number>... | bench <seconds> <changes per second>...");
      System.exit(2);
    }
    DrillRunner runner = new DrillRunner();
    if (args[0].equals("bench")) {
      for (int i = 2; i < args.length; i++) {
        runner.bench(Integer.parseInt(args[i]), Duration.ofSeconds(Long.parseLong(args[1])));
      }
    } else {
      for (String drill : args) {
        runner.drill(drill);
      }
    }
    runner.failures.forEach(failure -> System.out.println("FAILED " + failure));
    System.exit(runner.failures.isEmpty() ? 0 : 1);
  }

  private void drill(String number) throws Exception {
    waitFor("the service to be ready", stack::appIsReady);
    // Until then, a killed connector would start with a new snapshot instead of sending again
    waitFor("the connector to save its position", stack::connectorPositionIsSaved);
    enrichedBefore = enrichedCount();
    deadLettersBefore = deadLetters();
    switch (number) {
      case "1" -> killService(10);
      case "2" -> killConnector();
      case "3" -> killBroker();
      case "4" -> sendBadBytes();
      case "5" -> fillTheLog();
      case "6" -> loseLocalState();
      default -> throw new IllegalArgumentException("unknown drill " + number);
    }
  }

  /**
   * Kills at random moments. Two of three kills hit a service that is processing, the third one
   * that is still starting or restoring its state.
   */
  private void killService(int kills) throws Exception {
    Process load = runningLoad(Duration.ofSeconds(kills * 30L));
    int killsUnderLoad = 0;
    long restarted = 0;
    List<Long> recoveries = new ArrayList<>();
    for (int i = 1; i <= kills; i++) {
      boolean whileStarting = i % 3 == 0;
      if (!whileStarting) {
        waitFor("the service to be ready", stack::appIsReady);
        if (restarted > 0) {
          recoveries.add(System.nanoTime() - restarted);
        }
      }
      if (!load.isAlive()) {
        finish(load);
        load = runningLoad(Duration.ofSeconds((kills - i + 1) * 30L));
      }
      pause(1000, 8000);
      stack.kill("app");
      restarted = System.nanoTime();
      // Asked after the kill, because the load can end during the pause
      if (stack.loadIsRunning()) {
        killsUnderLoad++;
      }
      stack.start("app");
    }
    waitFor("the service to be ready", stack::appIsReady);
    recoveries.add(System.nanoTime() - restarted);
    finish(load);
    boolean exact = settledExactly(0);
    recoveries.sort(null);
    report(
        "1 kill the service " + kills + " times",
        exact,
        "%d changes, %d of %d kills under load, from kill to ready: median %.1f s, worst %.1f s"
            .formatted(
                enrichedCount() - enrichedBefore,
                killsUnderLoad,
                kills,
                recoveries.get(recoveries.size() / 2) / 1e9,
                recoveries.getLast() / 1e9));
  }

  private void killConnector() throws Exception {
    long duplicatesBefore = outcome.events().duplicatesIn();
    Process load = runningLoad(Duration.ofSeconds(120));
    int killsUnderLoad = 0;
    long killed = 0;
    for (int i = 0; i < 3; i++) {
      killed = awaitNewConnection(killed);
      // Offsets are saved every 10 s, so some sent changes are not yet marked as sent
      pause(4000, 9000);
      stack.kill("connect");
      if (stack.loadIsRunning()) {
        killsUnderLoad++;
      }
      stack.start("connect");
    }
    finish(load);
    awaitNewConnection(killed);
    boolean exact = settledExactly(0);
    long resent = outcome.events().duplicatesIn() - duplicatesBefore;
    report(
        "2 kill the connector 3 times",
        exact && resent > 0,
        "%d of 3 kills under load, %d changes sent again".formatted(killsUnderLoad, resent));
  }

  /** For a while after a kill, Postgres still shows the connection of the killed connector. */
  private long awaitNewConnection(long killed) throws InterruptedException {
    long[] current = new long[1];
    waitFor(
        "the connector to stream",
        () -> {
          current[0] = stack.connectorConnection();
          return current[0] != 0 && current[0] != killed;
        });
    return current[0];
  }

  /** Publishing must resume while the broker is still down, not only after it returns. */
  private void killBroker() throws Exception {
    Process load = load(Duration.ofSeconds(150));
    waitForSteadyPublishing();
    long count = enrichedCount();
    stack.kill("kafka-2");
    long killed = System.nanoTime();
    long lastProgress = killed;
    long longestPause = 0;
    boolean resumed;
    try {
      while (System.nanoTime() - killed < Duration.ofSeconds(60).toNanos()) {
        Thread.sleep(500);
        long now = enrichedCount();
        long time = System.nanoTime();
        longestPause = Math.max(longestPause, time - lastProgress);
        if (now > count) {
          count = now;
          lastProgress = time;
        }
      }
      resumed = System.nanoTime() - lastProgress < Duration.ofSeconds(10).toNanos();
    } finally {
      stack.start("kafka-2"); // also after an error, or the stack stays damaged
    }
    finish(load);
    report(
        "3 stop one of three brokers for 60 s",
        settledExactly(0) && resumed,
        "publishing %s without the broker, longest pause %.1f s"
            .formatted(resumed ? "resumed" : "did not resume", longestPause / 1e9));
  }

  /** Without this, a stack that was unhealthy before the kill would be blamed on the kill. */
  private void waitForSteadyPublishing() throws InterruptedException {
    int progress = 0;
    long count = enrichedCount();
    long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    while (progress < 5) {
      if (System.nanoTime() > deadline) {
        throw new IllegalStateException("the service does not publish steadily, before any kill");
      }
      Thread.sleep(2000);
      long now = enrichedCount();
      progress = now > count ? progress + 1 : 0;
      count = now;
    }
  }

  private void sendBadBytes() throws Exception {
    try (var producer =
        new KafkaProducer<>(
            Map.<String, Object>of("bootstrap.servers", stack.kafka()),
            new StringSerializer(),
            new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(Topics.ORDERS, "bad", "not avro".getBytes())).get();
    }
    finish(load(Duration.ofSeconds(5)));
    waitFor("the dead letter", () -> deadLetters() > deadLettersBefore);
    boolean exact = settledExactly(1);
    long added = deadLetters() - deadLettersBefore;
    report("4 send bytes that are not Avro", exact, "dead letters: " + added);
  }

  /**
   * Writes 1.2 GB of log while the connector is down. That is what an hour or more of real load
   * does, without the wait. Debezium skips these messages while it looks for its position, so this
   * drill does not test {@code message.prefix.exclude.list}. An integration test does.
   */
  private void fillTheLog() throws Exception {
    stack.kill("connect");
    boolean slotAlive;
    String detail;
    try (Connection database = stack.database();
        Statement statement = database.createStatement()) {
      for (int megabytes = 0; megabytes < 1200; megabytes += 50) {
        statement.execute(
            "SELECT count(pg_logical_emit_message(false, 'drill', repeat('x', 1000000)))"
                + " FROM generate_series(1, 50)");
      }
      waitFor("the alert", () -> stack.alertIsFiring("ReplicationSlotNearLimit"));
      try (var row =
          statement.executeQuery(
              "SELECT wal_status, pg_size_pretty(safe_wal_size) FROM pg_replication_slots")) {
        row.next();
        detail = "alert fired with %s left, slot %s".formatted(row.getString(2), row.getString(1));
        slotAlive = !row.getString(1).equals("lost");
      }
    } finally {
      stack.start("connect"); // also after an error, or the log keeps growing
    }
    finish(load(Duration.ofSeconds(5)));
    report("5 connector down while the log grows", slotAlive && settledExactly(0), detail);
  }

  private void loseLocalState() throws Exception {
    stack.kill("app");
    stack.compose("rm", "--force", "app");
    stack.compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "find",
        "app",
        "/var/lib/order-cdc",
        "-mindepth",
        "1",
        "-delete");
    long started = System.nanoTime();
    stack.compose("up", "--detach", "--no-deps", "app");
    waitFor("the service to be ready", stack::appIsReady);
    long restoreMs = (System.nanoTime() - started) / 1_000_000;
    finish(load(Duration.ofSeconds(5)));
    report(
        "6 lose the local state",
        settledExactly(0),
        "state restored from Kafka, ready after %.1f s".formatted(restoreMs / 1000.0));
  }

  private void bench(int changesPerSecond, Duration duration) throws Exception {
    waitFor("the service to be ready", stack::appIsReady);
    var values =
        AvroSerdes.create(Map.of("schema.registry.url", stack.registry()))
            .enrichedOrder()
            .deserializer();
    try (LatencyProbe probe = new LatencyProbe(stack, values)) {
      Process load = stack.load(changesPerSecond, duration, 0);
      String pgbench = new String(load.getInputStream().readAllBytes());
      long atEndOfLoad = probe.received();
      finish(load);
      Thread.sleep(5000);
      long total = probe.received();
      long[] percentiles = probe.stop();
      System.out.printf(
          "BENCH offered=%d/s published=%.0f/s backlog at end=%d p50=%d ms p95=%d ms p99=%d ms%n",
          changesPerSecond,
          (double) total / duration.toSeconds(),
          total - atEndOfLoad,
          percentiles[0],
          percentiles[1],
          percentiles[2]);
      pgbench
          .lines()
          .filter(line -> line.matches("(tps|number of transactions act).*"))
          .forEach(line -> System.out.println("  pgbench " + line));
    }
  }

  private Process load(Duration duration) {
    Process process = stack.load(CHANGES_PER_SECOND, duration, BACKDATE_MINUTES);
    Thread.ofVirtual().start(() -> drain(process));
    return process;
  }

  /** Without this, pgbench blocks when the pipe is full. Shows why a load failed. */
  private static void drain(Process load) {
    load.inputReader()
        .lines()
        .filter(line -> line.contains("error"))
        .forEach(line -> System.out.println("  " + line));
  }

  /** A load that has reached the database, or that has failed, which {@link #finish} reports. */
  private Process runningLoad(Duration duration) throws InterruptedException {
    Process load = load(duration);
    waitFor("the load to start", () -> stack.loadIsRunning() || !load.isAlive());
    return load;
  }

  /** Every drill waits for its load here. Without its changes a drill could pass for no reason. */
  private static void finish(Process load) throws InterruptedException {
    int exitCode = load.waitFor();
    if (exitCode != 0) {
      throw new IllegalStateException("the load failed, pgbench exit code " + exitCode);
    }
  }

  /** What every drill checks. If no change arrived, equal totals prove nothing. */
  private boolean settledExactly(long expectedDeadLetters) throws Exception {
    boolean match = outcome.totalsMatch(PATIENCE);
    Outcome.Events events = outcome.events();
    long arrived = enrichedCount() - enrichedBefore;
    long newDeadLetters = deadLetters() - deadLettersBefore;
    System.out.printf(
        "  totals equal the source: %s, %s, new changes: %d, new dead letters: %d%n",
        match, events, arrived, newDeadLetters);
    return match && events.exact() && arrived > 0 && newDeadLetters == expectedDeadLetters;
  }

  private long enrichedCount() {
    long[] count = new long[1];
    reader.readAll(Topics.ENRICHED_ORDERS, new ByteArrayDeserializer(), record -> count[0]++);
    return count[0];
  }

  private long deadLetters() {
    return reader.readAll(Topics.DEAD_LETTERS, new ByteArrayDeserializer()).size();
  }

  private void report(String drill, boolean passed, String detail) {
    System.out.printf("%s drill %s: %s%n", passed ? "PASS" : "FAIL", drill, detail);
    if (!passed) {
      failures.add(drill);
    }
  }

  private static void pause(int minMs, int maxMs) throws InterruptedException {
    Thread.sleep(ThreadLocalRandom.current().nextInt(minMs, maxMs));
  }

  private static void waitFor(String what, BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + PATIENCE.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new IllegalStateException("gave up waiting for " + what);
      }
      Thread.sleep(500);
    }
  }
}
