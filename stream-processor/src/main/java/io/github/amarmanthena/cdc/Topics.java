package io.github.amarmanthena.cdc;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Topic names, bound from {@code app.topics.*}. */
@ConfigurationProperties(prefix = "app.topics")
public record Topics(String customers, String orders, String enrichedOrders, String customerTotals) {
}
