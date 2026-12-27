package dev.ordercdc.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ordercdc.avro.SegmentTotal;
import dev.ordercdc.drill.Totals.Total;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TotalsTest {

  private static final Instant TEN = Instant.parse("2026-01-01T10:00:00Z");
  private static final String RETAIL_AT_TEN = "RETAIL@2026-01-01T10:00:00Z";
  private static final Total FIFTEEN_FROM_TWO = new Total(2, new BigDecimal("15.00"));

  @Test
  void lowerRevisionDoesNotReplaceAHigherOne() {
    Map<String, Total> latest =
        latest(
            total("RETAIL", 1, 1, "10.00"),
            total("RETAIL", 2, 2, "15.00"),
            total("RETAIL", 1, 1, "10.00"));

    assertThat(latest).containsOnly(Map.entry(RETAIL_AT_TEN, FIFTEEN_FROM_TWO));
  }

  @Test
  void laterRecordWinsWhenTheRevisionIsEqual() {
    Map<String, Total> latest =
        latest(total("RETAIL", 1, 1, "10.00"), total("RETAIL", 1, 2, "15.00"));

    assertThat(latest).containsOnly(Map.entry(RETAIL_AT_TEN, FIFTEEN_FROM_TWO));
  }

  @Test
  void windowCorrectedToZeroIsAbsent() {
    Map<String, Total> latest =
        latest(
            total("RETAIL", 1, 1, "10.00"),
            total("PREMIUM", 1, 1, "20.00"),
            total("RETAIL", 2, 0, "0.00"));

    assertThat(latest).containsOnlyKeys("PREMIUM@2026-01-01T10:00:00Z");
  }

  @Test
  void lowerRevisionDoesNotBringBackAWindowCorrectedToZero() {
    Map<String, Total> latest =
        latest(
            total("RETAIL", 1, 1, "10.00"),
            total("RETAIL", 2, 0, "0.00"),
            total("RETAIL", 1, 1, "10.00"));

    assertThat(latest).isEmpty();
  }

  private static Map<String, Total> latest(SegmentTotal... totals) {
    return Totals.latest(List.of(totals));
  }

  private static SegmentTotal total(String segment, int revision, long orders, String amount) {
    return SegmentTotal.newBuilder()
        .setSegment(segment)
        .setWindowStart(TEN)
        .setWindowEnd(TEN.plus(Duration.ofMinutes(5)))
        .setOrderCount(orders)
        .setTotalAmount(new BigDecimal(amount))
        .setRevision(revision)
        .build();
  }
}
