package io.github.amarmanthena.cdc.model;

/** Debezium record key: the source table's primary key, e.g. {"id": 42}. */
public record RowKey(Long id) {
}
