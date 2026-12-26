package io.github.amarmanthena.cdc.topology;

import io.github.amarmanthena.cdc.Topics;
import io.github.amarmanthena.cdc.model.Customer;
import io.github.amarmanthena.cdc.model.CustomerTotals;
import io.github.amarmanthena.cdc.model.EnrichedOrder;
import io.github.amarmanthena.cdc.model.Order;
import io.github.amarmanthena.cdc.model.RowKey;
import io.github.amarmanthena.cdc.serde.JsonSerdes;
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
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Two flows over the CDC topics:
 * <ol>
 *   <li>Enrichment: each order change is joined with the latest customer row and written to {@code orders.enriched}.</li>
 *   <li>Aggregation: orders are materialised as a table keyed by order id and re-grouped by customer, so status
 *       changes and cancellations correct the totals instead of double counting.</li>
 * </ol>
 */
public final class OrderPipelineTopology {

    public static final String CUSTOMERS_STORE = "customers-by-id";
    public static final String ORDERS_STORE = "orders-by-id";
    public static final String TOTALS_STORE = "totals-by-customer";

    private final Serde<RowKey> rowKeySerde = JsonSerdes.of(RowKey.class);
    private final Serde<Customer> customerSerde = JsonSerdes.of(Customer.class);
    private final Serde<Order> orderSerde = JsonSerdes.of(Order.class);
    private final Serde<EnrichedOrder> enrichedSerde = JsonSerdes.of(EnrichedOrder.class);
    private final Serde<CustomerTotals> totalsSerde = JsonSerdes.of(CustomerTotals.class);
    private final Serde<Long> longSerde = Serdes.Long();

    public void build(StreamsBuilder builder, Topics topics) {
        KTable<Long, Customer> customers = builder
                .stream(topics.customers(), Consumed.with(rowKeySerde, customerSerde))
                .filter((key, value) -> key != null && key.id() != null)
                .map((key, value) -> KeyValue.pair(key.id(), value))
                .toTable(Materialized.<Long, Customer, KeyValueStore<Bytes, byte[]>>as(CUSTOMERS_STORE)
                        .withKeySerde(longSerde)
                        .withValueSerde(customerSerde));

        KStream<Long, Order> orderChanges = builder
                .stream(topics.orders(), Consumed.with(rowKeySerde, orderSerde))
                .filter((key, value) -> key != null && key.id() != null)
                .map((key, value) -> KeyValue.pair(key.id(), value));

        // 1. Enrichment
        orderChanges
                .filter((orderId, order) -> order != null && order.customerId() != null)
                .selectKey((orderId, order) -> order.customerId())
                .leftJoin(customers, EnrichedOrder::of, Joined.with(longSerde, orderSerde, customerSerde))
                .selectKey((customerId, enriched) -> enriched.orderId())
                .to(topics.enrichedOrders(), Produced.with(longSerde, enrichedSerde));

        // 2. Aggregation (tombstones delete the order from the table and subtract it from the totals)
        KTable<Long, Order> ordersById = orderChanges
                .toTable(Materialized.<Long, Order, KeyValueStore<Bytes, byte[]>>as(ORDERS_STORE)
                        .withKeySerde(longSerde)
                        .withValueSerde(orderSerde));

        ordersById
                .filter((orderId, order) -> order.customerId() != null)
                .groupBy((orderId, order) -> KeyValue.pair(order.customerId(), order),
                        Grouped.with(longSerde, orderSerde))
                .aggregate(
                        CustomerTotals::empty,
                        (customerId, order, totals) -> totals.add(customerId, order),
                        (customerId, order, totals) -> totals.subtract(customerId, order),
                        Materialized.<Long, CustomerTotals, KeyValueStore<Bytes, byte[]>>as(TOTALS_STORE)
                                .withKeySerde(longSerde)
                                .withValueSerde(totalsSerde))
                .toStream()
                .to(topics.customerTotals(), Produced.with(longSerde, totalsSerde));
    }
}
