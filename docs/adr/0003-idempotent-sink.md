# ADR 0003: Idempotent sink instead of end-to-end exactly-once

**Status:** Accepted

## Context

The Kafka Streams app runs with `exactly_once_v2`, but writes to Postgres happen outside Kafka transactions.

## Decision

Make every Postgres write an upsert keyed by the record key, and read with `isolation.level=read_committed`.

## Consequences

- Redelivered or replayed records rewrite the same row, so the end state is correct.
- Rows reflect the latest event, not every intermediate state; history belongs in the topics or a warehouse.
- Simpler to operate than a two-phase commit or a Kafka Connect sink with its own offset store.
