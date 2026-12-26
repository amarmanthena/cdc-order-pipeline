# cdc-order-pipeline

Stream every change in an OLTP SQL Server database into Kafka, enrich it in flight, and keep a serving
database current without touching the application that owns the source tables.

```mermaid
flowchart LR
    A[(SQL Server<br/>dbo.customers<br/>dbo.orders)] -- CDC --> B[Debezium<br/>Kafka Connect]
    B -- shop.shop.dbo.* --> C{{Kafka}}
    C --> D[Kafka Streams<br/>Spring Boot]
    D -- orders.enriched<br/>customer.order-totals --> C
    C --> E[Serving sink<br/>idempotent upserts]
    E --> F[(Postgres)]
```

## Why this exists

Most integration teams hit the same wall: downstream systems need fresh data from a database they don't own,
and the options are nightly batch jobs, fragile dual writes, or polling. Log-based change data capture removes
all three. This repo is a small, complete reference for that pattern, with the decisions written down.

## What it shows

| Concern | How it's handled |
|---|---|
| Capturing changes without app changes | SQL Server CDC plus the Debezium SQL Server connector |
| Clean event shape | `ExtractNewRecordState` unwraps Debezium envelopes; decimals arrive as strings to keep precision |
| Joining streams to reference data | Order changes are re-keyed by customer and joined to a customer `KTable` |
| Updates and cancellations | Totals are built from a `KTable` of orders, so an update replaces the old value instead of double counting |
| Deletes | Source deletes become tombstones that remove the order and subtract it from the totals |
| Delivery guarantees | `exactly_once_v2` inside Kafka Streams; the Postgres sink is at-least-once with idempotent upserts |
| Testability | The topology is plain Java and is tested with `TopologyTestDriver`, no broker needed |

## Run it

Requires Docker and `jq`.

```bash
docker compose up -d --build
./scripts/register-connector.sh        # starts the Debezium source connector
./scripts/simulate-orders.sh           # inserts and updates some orders

docker compose exec postgres psql -U serving -d serving \
  -c "select * from customer_order_totals order by customer_id;"
```

The passwords in `docker-compose.yml` are local-only defaults. Override them with `MSSQL_SA_PASSWORD` and
`POSTGRES_PASSWORD` environment variables.

## Test it

```bash
cd stream-processor
mvn test
```

The tests cover enrichment, unknown customers, customer changes, status updates, cancellations, deletes, and an
order moving between customers.

## Repo layout

```
docker-compose.yml          local stack: SQL Server, Kafka (KRaft), Debezium Connect, Postgres, app
sqlserver/init.sql          source schema, CDC enablement, seed data
connect/                    Debezium connector config
postgres/init.sql           serving tables
stream-processor/           Spring Boot + Kafka Streams app and tests
docs/adr/                   architecture decision records
scripts/                    connector registration and load simulation
```

## Decisions

- [ADR 0001: Log-based CDC instead of dual writes](docs/adr/0001-log-based-cdc.md)
- [ADR 0002: Aggregate from a KTable, not a KStream](docs/adr/0002-aggregate-from-ktable.md)
- [ADR 0003: Idempotent sink instead of end-to-end exactly-once](docs/adr/0003-idempotent-sink.md)

## What I'd add for production

- Schema Registry with Avro or Protobuf and compatibility checks in CI
- Dead-letter topic and alerting on consumer lag (Datadog or Prometheus)
- Separate credentials per component and secrets from a vault, not environment variables
- Snapshot and backfill runbook for adding a new table to capture
- Load test that measures end-to-end latency at expected peak volume
