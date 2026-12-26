package io.github.amarmanthena.cdc.model;

import java.math.BigDecimal;

/** Row image of dbo.orders. Amounts arrive as strings (decimal.handling.mode=string) to avoid precision loss. */
public record Order(Long id, Long customerId, String status, BigDecimal amount, Long createdAt, Long updatedAt) {

    public boolean isCancelled() {
        return "CANCELLED".equalsIgnoreCase(status);
    }
}
