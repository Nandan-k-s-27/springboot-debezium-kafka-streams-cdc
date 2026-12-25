package dev.ordercdc.topology;

import dev.ordercdc.avro.Customer;
import dev.ordercdc.avro.EnrichedOrder;
import dev.ordercdc.avro.OrderChange;
import dev.ordercdc.avro.Sale;
import dev.ordercdc.avro.SegmentTotal;
import org.apache.kafka.common.serialization.Serde;

/**
 * The serdes the topology needs.
 *
 * @param orderRows reads the Debezium records on the orders topic
 * @param customerRows reads the Debezium records on the customers topic; a deleted row reads as
 *     null
 */
public record TopologySerdes(
    Serde<OrderChange> orderRows,
    Serde<Customer> customerRows,
    Serde<OrderChange> orderChange,
    Serde<Customer> customer,
    Serde<Sale> sale,
    Serde<EnrichedOrder> enrichedOrder,
    Serde<SegmentTotal> segmentTotal) {}
