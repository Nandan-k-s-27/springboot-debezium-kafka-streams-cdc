package dev.ordercdc.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.topology.Operation;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MicrometerPipelineMetricsTest {

  private final MeterRegistry registry = new SimpleMeterRegistry();
  private final MicrometerPipelineMetrics metrics = new MicrometerPipelineMetrics(registry);

  @Test
  void latencyIsTheAgeOfTheCommit() {
    metrics.orderEnriched(order(Operation.UPDATE, Instant.now().minusSeconds(3)));

    Timer latency = registry.get("order.cdc.latency").timer();
    assertThat(latency.count()).isEqualTo(1);
    assertThat(latency.totalTime(TimeUnit.SECONDS)).isGreaterThanOrEqualTo(3);
  }

  @Test
  void snapshotRowsDoNotCountAsLatency() {
    metrics.orderEnriched(order(Operation.SNAPSHOT, Instant.now().minusSeconds(3)));

    assertThat(registry.get("order.cdc.latency").timer().count()).isZero();
  }

  @Test
  void firstTotalsAndCorrectionsAreCountedApart() {
    metrics.totalPublished(1);
    metrics.totalPublished(2);
    metrics.totalPublished(3);

    assertThat(published("first")).isEqualTo(1);
    assertThat(published("correction")).isEqualTo(2);
  }

  @Test
  void droppedDuplicatesAreCounted() {
    metrics.duplicateDropped();

    assertThat(registry.get("order.cdc.duplicates.dropped").counter().count()).isEqualTo(1);
  }

  private double published(String kind) {
    return registry.get("order.cdc.totals.published").tag("kind", kind).counter().count();
  }

  private static EnrichedOrder order(Operation operation, Instant committedAt) {
    return EnrichedOrder.newBuilder()
        .setEventId("shop.orders:1:500")
        .setOperation(operation.name())
        .setOrderId(1)
        .setCustomerId(7)
        .setSegment("RETAIL")
        .setStatus("NEW")
        .setAmount(new BigDecimal("10.00"))
        .setCreatedAt(committedAt)
        .setSourceLsn(500)
        .setSourceCommittedAt(committedAt)
        .build();
  }
}
