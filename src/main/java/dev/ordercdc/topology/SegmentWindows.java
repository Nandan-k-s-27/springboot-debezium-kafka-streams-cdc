package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.avro.Sale;
import dev.ordercdc.avro.SegmentTotal;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

/**
 * The arithmetic behind the totals: what counts as a sale, in which window, and how sales add up.
 */
final class SegmentWindows {

  static final Duration SIZE = Duration.ofMinutes(5);
  static final String UNKNOWN_SEGMENT = "UNKNOWN";

  private static final Set<String> SOLD_STATUSES = Set.of("PAID", "SHIPPED", "DELIVERED");

  private SegmentWindows() {}

  /** True while the order exists, has been paid and has not been cancelled. */
  static boolean isSold(OrderChange order) {
    return !Operation.DELETE.name().equals(order.getOperation())
        && SOLD_STATUSES.contains(order.getStatus())
        && order.getPaidAt() != null;
  }

  static Sale toSale(OrderChange order, String segment) {
    return Sale.newBuilder()
        .setSegment(segment == null ? UNKNOWN_SEGMENT : segment)
        .setWindowStart(windowStart(order.getPaidAt()))
        .setAmount(order.getAmount())
        .build();
  }

  static String key(Sale sale) {
    return sale.getSegment() + "@" + sale.getWindowStart();
  }

  static SegmentTotal emptyTotal() {
    return total("", Instant.EPOCH, 0, BigDecimal.ZERO.setScale(2));
  }

  static SegmentTotal add(Sale sale, SegmentTotal total) {
    return total(
        sale.getSegment(),
        sale.getWindowStart(),
        total.getOrderCount() + 1,
        total.getTotalAmount().add(sale.getAmount()));
  }

  static SegmentTotal subtract(Sale sale, SegmentTotal total) {
    return total(
        sale.getSegment(),
        sale.getWindowStart(),
        total.getOrderCount() - 1,
        total.getTotalAmount().subtract(sale.getAmount()));
  }

  static String segmentOf(Customer customer) {
    return customer == null ? UNKNOWN_SEGMENT : customer.getSegment();
  }

  private static Instant windowStart(Instant paidAt) {
    long size = SIZE.toMillis();
    return Instant.ofEpochMilli(Math.floorDiv(paidAt.toEpochMilli(), size) * size);
  }

  private static SegmentTotal total(
      String segment, Instant start, long orderCount, BigDecimal amount) {
    return SegmentTotal.newBuilder()
        .setSegment(segment)
        .setWindowStart(start)
        .setWindowEnd(start.plus(SIZE))
        .setOrderCount(orderCount)
        .setTotalAmount(amount)
        .build();
  }
}
