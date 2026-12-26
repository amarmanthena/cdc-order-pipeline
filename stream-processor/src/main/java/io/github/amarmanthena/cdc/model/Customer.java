package io.github.amarmanthena.cdc.model;

/** Row image of dbo.customers after Debezium's ExtractNewRecordState transform. */
public record Customer(Long id, String name, String email, String tier, Long updatedAt) {
}
