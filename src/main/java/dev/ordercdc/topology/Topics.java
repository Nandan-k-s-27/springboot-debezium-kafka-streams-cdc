package dev.ordercdc.topology;

/** Topic names. All of them are created up front by {@code scripts/create-topics.sh}. */
public final class Topics {

  public static final String ORDERS = "cdc.shop.orders";
  public static final String CUSTOMERS = "cdc.shop.customers";
  public static final String ENRICHED_ORDERS = "orders.enriched";
  public static final String SEGMENT_TOTALS = "orders.segment-totals-5m";

  /** Written by Kafka Streams itself, which takes the name from application.yaml. */
  public static final String DEAD_LETTERS = "order-cdc.dlq";

  private Topics() {}
}
