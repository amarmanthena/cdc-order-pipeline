package io.github.amarmanthena.cdc.topology;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.amarmanthena.cdc.Topics;
import io.github.amarmanthena.cdc.model.Customer;
import io.github.amarmanthena.cdc.model.CustomerTotals;
import io.github.amarmanthena.cdc.model.EnrichedOrder;
import io.github.amarmanthena.cdc.model.Order;
import io.github.amarmanthena.cdc.model.RowKey;
import io.github.amarmanthena.cdc.serde.JsonSerdes;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderPipelineTopologyTest {

    private static final Topics TOPICS =
            new Topics("customers", "orders", "orders.enriched", "customer.order-totals");

    private TopologyTestDriver driver;
    private TestInputTopic<RowKey, Customer> customers;
    private TestInputTopic<RowKey, Order> orders;
    private TestOutputTopic<Long, EnrichedOrder> enriched;
    private TestOutputTopic<Long, CustomerTotals> totals;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        new OrderPipelineTopology().build(builder, TOPICS);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        driver = new TopologyTestDriver(builder.build(), props);

        customers = driver.createInputTopic(TOPICS.customers(),
                JsonSerdes.of(RowKey.class).serializer(), JsonSerdes.of(Customer.class).serializer());
        orders = driver.createInputTopic(TOPICS.orders(),
                JsonSerdes.of(RowKey.class).serializer(), JsonSerdes.of(Order.class).serializer());
        enriched = driver.createOutputTopic(TOPICS.enrichedOrders(),
                new LongDeserializer(), JsonSerdes.of(EnrichedOrder.class).deserializer());
        totals = driver.createOutputTopic(TOPICS.customerTotals(),
                new LongDeserializer(), JsonSerdes.of(CustomerTotals.class).deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void enrichesOrderWithLatestCustomer() {
        customers.pipeInput(new RowKey(1L), customer(1L, "Ada", "GOLD"));
        orders.pipeInput(new RowKey(100L), order(100L, 1L, "PLACED", "25.50"));

        KeyValue<Long, EnrichedOrder> out = enriched.readKeyValue();
        assertThat(out.key).isEqualTo(100L);
        assertThat(out.value.customerName()).isEqualTo("Ada");
        assertThat(out.value.customerTier()).isEqualTo("GOLD");
        assertThat(out.value.amount()).isEqualByComparingTo("25.50");
    }

    @Test
    void passesOrderThroughWhenCustomerIsUnknown() {
        orders.pipeInput(new RowKey(101L), order(101L, 99L, "PLACED", "10.00"));

        EnrichedOrder out = enriched.readValue();
        assertThat(out.orderId()).isEqualTo(101L);
        assertThat(out.customerName()).isNull();
    }

    @Test
    void customerChangesApplyToLaterOrders() {
        customers.pipeInput(new RowKey(2L), customer(2L, "Alan", "STANDARD"));
        orders.pipeInput(new RowKey(200L), order(200L, 2L, "PLACED", "5.00"));
        customers.pipeInput(new RowKey(2L), customer(2L, "Alan", "GOLD"));
        orders.pipeInput(new RowKey(201L), order(201L, 2L, "PLACED", "7.00"));

        List<EnrichedOrder> out = enriched.readValuesToList();
        assertThat(out).extracting(EnrichedOrder::customerTier).containsExactly("STANDARD", "GOLD");
    }

    @Test
    void statusUpdatesDoNotDoubleCountTotals() {
        orders.pipeInput(new RowKey(300L), order(300L, 3L, "PLACED", "40.00"));
        orders.pipeInput(new RowKey(301L), order(301L, 3L, "PLACED", "60.00"));
        orders.pipeInput(new RowKey(300L), order(300L, 3L, "SHIPPED", "40.00"));

        CustomerTotals latest = latest(totals.readKeyValuesToMap(), 3L);
        assertThat(latest.orderCount()).isEqualTo(2);
        assertThat(latest.totalAmount()).isEqualByComparingTo("100.00");
    }

    @Test
    void cancellationsAndDeletesAreRemovedFromTotals() {
        orders.pipeInput(new RowKey(400L), order(400L, 4L, "PLACED", "40.00"));
        orders.pipeInput(new RowKey(401L), order(401L, 4L, "PLACED", "60.00"));
        orders.pipeInput(new RowKey(402L), order(402L, 4L, "PLACED", "15.00"));
        orders.pipeInput(new RowKey(400L), order(400L, 4L, "CANCELLED", "40.00"));
        orders.pipeInput(new RowKey(402L), (Order) null); // row deleted at the source

        CustomerTotals latest = latest(totals.readKeyValuesToMap(), 4L);
        assertThat(latest.orderCount()).isEqualTo(1);
        assertThat(latest.totalAmount()).isEqualByComparingTo("60.00");
    }

    @Test
    void orderMovedToAnotherCustomerMovesItsTotal() {
        orders.pipeInput(new RowKey(500L), order(500L, 5L, "PLACED", "30.00"));
        orders.pipeInput(new RowKey(500L), order(500L, 6L, "PLACED", "30.00"));

        Map<Long, CustomerTotals> byCustomer = totals.readKeyValuesToMap();
        assertThat(byCustomer.get(5L).orderCount()).isZero();
        assertThat(byCustomer.get(6L).totalAmount()).isEqualByComparingTo("30.00");
    }

    private static CustomerTotals latest(Map<Long, CustomerTotals> map, long customerId) {
        return map.get(customerId);
    }

    private static Customer customer(long id, String name, String tier) {
        return new Customer(id, name, name.toLowerCase() + "@example.com", tier, 0L);
    }

    private static Order order(long id, long customerId, String status, String amount) {
        return new Order(id, customerId, status, new BigDecimal(amount), 1_700_000_000_000L, 1_700_000_000_000L);
    }
}
