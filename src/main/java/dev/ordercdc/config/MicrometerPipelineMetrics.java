package dev.ordercdc.config;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.topology.Operation;
import dev.ordercdc.topology.PipelineMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import org.springframework.stereotype.Component;

@Component
class MicrometerPipelineMetrics implements PipelineMetrics {

  private final Counter duplicates;
  private final Counter firstTotals;
  private final Counter corrections;
  private final Timer latency;

  MicrometerPipelineMetrics(MeterRegistry registry) {
    duplicates =
        Counter.builder("order.cdc.duplicates.dropped")
            .description("Resent change events that were dropped")
            .register(registry);
    firstTotals = totals(registry, "first");
    corrections = totals(registry, "correction");
    latency =
        Timer.builder("order.cdc.latency")
            .description("From commit in Postgres to enrichment, before the Kafka commit")
            .serviceLevelObjectives(
                Duration.ofMillis(100),
                Duration.ofMillis(250),
                Duration.ofMillis(500),
                Duration.ofSeconds(1),
                Duration.ofSeconds(2),
                Duration.ofSeconds(5),
                Duration.ofSeconds(30))
            .register(registry);
  }

  private static Counter totals(MeterRegistry registry, String kind) {
    return Counter.builder("order.cdc.totals.published")
        .description("Published window totals")
        .tag("kind", kind)
        .register(registry);
  }

  @Override
  public void duplicateDropped() {
    duplicates.increment();
  }

  @Override
  public void orderEnriched(EnrichedOrder order) {
    // Snapshot rows were committed long ago; their age says nothing about this service
    if (!Operation.SNAPSHOT.name().equals(order.getOperation())) {
      latency.record(Duration.between(order.getSourceCommittedAt(), Instant.now()));
    }
  }

  @Override
  public void totalPublished(int revision) {
    (revision == 1 ? firstTotals : corrections).increment();
  }
}
