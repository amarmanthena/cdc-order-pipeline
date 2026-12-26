package io.github.amarmanthena.cdc.model;

import java.math.BigDecimal;

/** An order joined with the latest known state of its customer. Customer fields are null if the customer is unknown. */
public record EnrichedOrder(
        Long orderId,
        Long customerId,
        String customerName,
        String customerTier,
        String status,
        BigDecimal amount,
        Long createdAt) {

    public static EnrichedOrder of(Order order, Customer customer) {
        return new EnrichedOrder(
                order.id(),
                order.customerId(),
                customer == null ? null : customer.name(),
                customer == null ? null : customer.tier(),
                order.status(),
                order.amount(),
                order.createdAt());
    }
}
