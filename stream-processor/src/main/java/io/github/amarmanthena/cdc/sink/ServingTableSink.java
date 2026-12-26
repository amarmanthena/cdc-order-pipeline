package io.github.amarmanthena.cdc.sink;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.amarmanthena.cdc.model.CustomerTotals;
import io.github.amarmanthena.cdc.model.EnrichedOrder;
import io.github.amarmanthena.cdc.serde.JsonSerdes;
import java.sql.Timestamp;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Writes the processed topics into Postgres serving tables. Every write is an upsert keyed by the
 * record key, so replays and redeliveries are safe (at-least-once delivery, idempotent writes).
 */
@Component
@ConditionalOnProperty(prefix = "app.sink", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ServingTableSink {

    private static final Logger log = LoggerFactory.getLogger(ServingTableSink.class);

    private final JdbcTemplate jdbc;

    public ServingTableSink(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @KafkaListener(topics = "${app.topics.enriched-orders}")
    public void onEnrichedOrder(String json) throws JsonProcessingException {
        if (json == null) {
            return;
        }
        EnrichedOrder o = JsonSerdes.MAPPER.readValue(json, EnrichedOrder.class);
        jdbc.update("""
                INSERT INTO enriched_orders (order_id, customer_id, customer_name, customer_tier, status, amount, created_at, processed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, now())
                ON CONFLICT (order_id) DO UPDATE SET
                  customer_id = EXCLUDED.customer_id, customer_name = EXCLUDED.customer_name,
                  customer_tier = EXCLUDED.customer_tier, status = EXCLUDED.status,
                  amount = EXCLUDED.amount, created_at = EXCLUDED.created_at, processed_at = now()
                """,
                o.orderId(), o.customerId(), o.customerName(), o.customerTier(), o.status(), o.amount(),
                o.createdAt() == null ? null : new Timestamp(o.createdAt()));
        log.debug("upserted order {}", o.orderId());
    }

    @KafkaListener(topics = "${app.topics.customer-totals}")
    public void onCustomerTotals(String json) throws JsonProcessingException {
        if (json == null) {
            return;
        }
        CustomerTotals t = JsonSerdes.MAPPER.readValue(json, CustomerTotals.class);
        jdbc.update("""
                INSERT INTO customer_order_totals (customer_id, order_count, total_amount, updated_at)
                VALUES (?, ?, ?, now())
                ON CONFLICT (customer_id) DO UPDATE SET
                  order_count = EXCLUDED.order_count, total_amount = EXCLUDED.total_amount, updated_at = now()
                """,
                t.customerId(), t.orderCount(), t.totalAmount());
    }
}
