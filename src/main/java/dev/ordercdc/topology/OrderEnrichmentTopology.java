package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.avro.Sale;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TableJoined;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

/**
 * Turns the change stream into two outputs.
 *
 * <ul>
 *   <li>{@code orders.enriched}: every change, once, joined to the customer as known at that
 *       moment.
 *   <li>{@code orders.segment-totals-5m}: sales per segment and 5-minute window, computed from the
 *       latest state of each order, so a cancelled or deleted order is subtracted again.
 * </ul>
 *
 * <p>Every store, repartition topic and processor has a name. Generated names contain a position
 * number, so adding a step would rename the state of the later ones and lose it.
 */
public final class OrderEnrichmentTopology {

  private static final Serde<String> STRING = Serdes.String();

  private OrderEnrichmentTopology() {}

  public static void build(
      StreamsBuilder builder,
      TopologySerdes serdes,
      TopologySettings settings,
      PipelineMetrics metrics) {
    addStores(builder, serdes, settings);

    // Not builder.table(): that would store customers with the read-only serde of the source topic
    KTable<String, Customer> customers =
        builder.stream(
                Topics.CUSTOMERS,
                Consumed.with(STRING, serdes.customerRows())
                    .withTimestampExtractor(new SourceTimestampExtractor())
                    .withName("read-customers"))
            .toTable(Named.as("latest-customers"), stored("customers", serdes.customer()));

    KStream<String, OrderChange> changes =
        builder.stream(
                Topics.ORDERS,
                Consumed.with(STRING, serdes.orderRows())
                    .withTimestampExtractor(new SourceTimestampExtractor())
                    .withName("read-orders"))
            .filter((id, change) -> change != null, Named.as("skip-tombstones"))
            .processValues(
                () -> new DropDuplicates(settings.dedupeWindow(), metrics),
                Named.as("drop-duplicates"),
                DropDuplicates.STORE);

    publishEnrichedOrders(changes, customers, serdes, metrics);
    publishSegmentTotals(changes, customers, serdes, settings, metrics);
  }

  private static void publishEnrichedOrders(
      KStream<String, OrderChange> changes,
      KTable<String, Customer> customers,
      TopologySerdes serdes,
      PipelineMetrics metrics) {
    changes
        .selectKey((id, change) -> customerKey(change), Named.as("key-by-customer"))
        .leftJoin(
            customers,
            OrderEnrichmentTopology::enrich,
            Joined.with(STRING, serdes.orderChange(), serdes.customer(), "orders-by-customer"))
        .peek((id, order) -> metrics.orderEnriched(order), Named.as("measure-latency"))
        .selectKey((id, order) -> Long.toString(order.getOrderId()), Named.as("key-by-order"))
        .to(
            Topics.ENRICHED_ORDERS,
            Produced.with(STRING, serdes.enrichedOrder()).withName("write-enriched-orders"));
  }

  private static void publishSegmentTotals(
      KStream<String, OrderChange> changes,
      KTable<String, Customer> customers,
      TopologySerdes serdes,
      TopologySettings settings,
      PipelineMetrics metrics) {
    KTable<String, OrderChange> soldOrders =
        changes
            .mapValues(
                change -> SegmentWindows.isSold(change) ? change : null, Named.as("keep-sold"))
            .toTable(Named.as("latest-sold-orders"), stored("sold-orders", serdes.orderChange()));

    KTable<String, String> segments =
        customers
            .toStream(Named.as("customer-changes"))
            .processValues(
                KeepSegmentChanges::new, Named.as("keep-segment-changes"), KeepSegmentChanges.STORE)
            .toTable(Named.as("latest-segments"), stored("customer-segments", STRING));

    // A foreign-key join updates the result from both sides, so a customer that arrives after the
    // order still moves the sale out of UNKNOWN.
    KTable<String, Sale> sales =
        soldOrders.leftJoin(
            segments,
            OrderEnrichmentTopology::customerKey,
            SegmentWindows::toSale,
            TableJoined.as("sales-by-customer"),
            stored("sales", serdes.sale()));

    sales
        .groupBy(
            (orderId, sale) -> KeyValue.pair(SegmentWindows.key(sale), sale),
            Grouped.with("sales-by-window", STRING, serdes.sale()))
        .aggregate(
            SegmentWindows::emptyTotal,
            (key, sale, total) -> SegmentWindows.add(sale, total),
            (key, sale, total) -> SegmentWindows.subtract(sale, total),
            Named.as("sum-sales"),
            stored("segment-totals", serdes.segmentTotal()))
        .toStream(Named.as("total-changes"))
        .process(
            () -> new PublishClosedWindows(settings, metrics),
            Named.as("publish-closed-windows"),
            PublishClosedWindows.PENDING_STORE,
            PublishClosedWindows.PUBLISHED_STORE)
        .to(
            Topics.SEGMENT_TOTALS,
            Produced.with(STRING, serdes.segmentTotal()).withName("write-segment-totals"));
  }

  private static void addStores(
      StreamsBuilder builder, TopologySerdes serdes, TopologySettings settings) {
    builder.addStateStore(
        Stores.windowStoreBuilder(
            Stores.persistentWindowStore(
                DropDuplicates.STORE, settings.dedupeWindow(), settings.dedupeWindow(), false),
            STRING,
            Serdes.Long()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(KeepSegmentChanges.STORE), STRING, STRING));
    builder.addStateStore(
        Stores.timestampedKeyValueStoreBuilder(
            Stores.persistentTimestampedKeyValueStore(PublishClosedWindows.PENDING_STORE),
            STRING,
            serdes.segmentTotal()));
    builder.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(PublishClosedWindows.PUBLISHED_STORE),
            STRING,
            serdes.segmentTotal()));
  }

  private static EnrichedOrder enrich(OrderChange change, Customer customer) {
    return EnrichedOrder.newBuilder()
        .setEventId(change.getEventId())
        .setOperation(change.getOperation())
        .setOrderId(change.getOrderId())
        .setCustomerId(change.getCustomerId())
        .setSegment(SegmentWindows.segmentOf(customer))
        .setCountry(customer == null ? null : customer.getCountry())
        .setStatus(change.getStatus())
        .setAmount(change.getAmount())
        .setCreatedAt(change.getCreatedAt())
        .setPaidAt(change.getPaidAt())
        .setSourceLsn(change.getSourceLsn())
        .setSourceCommittedAt(change.getSourceCommittedAt())
        .build();
  }

  private static String customerKey(OrderChange change) {
    return Long.toString(change.getCustomerId());
  }

  private static <V> Materialized<String, V, KeyValueStore<Bytes, byte[]>> stored(
      String name, Serde<V> valueSerde) {
    return Materialized.<String, V, KeyValueStore<Bytes, byte[]>>as(name)
        .withKeySerde(STRING)
        .withValueSerde(valueSerde);
  }
}
