package io.github.amarmanthena.cdc.model;

import java.math.BigDecimal;

/**
 * Running totals per customer. Cancelled orders do not count. Built from a KTable of orders, so an
 * update to an order replaces its earlier value instead of being counted twice.
 */
public record CustomerTotals(Long customerId, long orderCount, BigDecimal totalAmount) {

    public static CustomerTotals empty() {
        return new CustomerTotals(null, 0, BigDecimal.ZERO);
    }

    public CustomerTotals add(Long customerId, Order order) {
        if (order.isCancelled()) {
            return new CustomerTotals(customerId, orderCount, totalAmount);
        }
        return new CustomerTotals(customerId, orderCount + 1, totalAmount.add(order.amount()));
    }

    public CustomerTotals subtract(Long customerId, Order order) {
        if (order.isCancelled()) {
            return new CustomerTotals(customerId, orderCount, totalAmount);
        }
        return new CustomerTotals(customerId, orderCount - 1, totalAmount.subtract(order.amount()));
    }
}
