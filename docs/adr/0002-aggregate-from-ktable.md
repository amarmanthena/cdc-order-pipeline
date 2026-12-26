# ADR 0002: Aggregate from a KTable, not a KStream

**Status:** Accepted

## Context

Per-customer totals must stay correct when an order is updated, cancelled, deleted, or reassigned.

## Decision

Materialise orders as a `KTable` keyed by order id, then `groupBy` customer and `aggregate` with an adder and a
subtractor. Kafka Streams sends the old value to the subtractor and the new value to the adder on every change.

## Consequences

- Updates never double count, and an order moved to another customer moves its amount with it.
- The orders table is kept in a state store and changelog topic, so storage grows with the number of live orders.
- Aggregating a `KStream` instead would be cheaper but wrong for any table that receives updates.
