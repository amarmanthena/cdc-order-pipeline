# ADR 0001: Log-based CDC instead of dual writes

**Status:** Accepted

## Context

Downstream consumers need order and customer changes within seconds. The source application is owned by
another team, and changing it to publish events would put a cross-team dependency on every release.

## Options

1. **Dual writes**: the application writes to the database and publishes to Kafka. Fast, but the two writes
   can disagree after a partial failure, and it needs application changes.
2. **Polling** on an `updated_at` column. Simple, but misses deletes, adds load, and latency equals the poll interval.
3. **Log-based CDC** with SQL Server CDC and Debezium. Captures inserts, updates and deletes in commit order
   with no application change.

## Decision

Use SQL Server CDC with the Debezium connector.

## Consequences

- No change to the owning team's code; the database team enables CDC per table.
- SQL Server Agent must run, and CDC retention must be longer than the longest expected connector outage.
- Schema changes at the source need a short runbook, because SQL Server CDC capture instances are per schema version.
