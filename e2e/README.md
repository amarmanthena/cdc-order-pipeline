# End-to-end order platform

One `docker compose` that joins three repos into a single working system: new orders taken by .NET services,
written into a legacy SQL Server shop, streamed out with change data capture, and modelled into analytics marts
with dbt. One order can be followed through every stop.

```mermaid
flowchart LR
    client([curl / client]) -->|POST /orders| api

    subgraph new["New services · dotnet-outbox-orders"]
        api[Orders API<br/>.NET 8] -->|order + outbox row<br/>one transaction| odb[(orders DB)]
        pay[Payments worker] --> pdb[(payments DB)]
    end

    subgraph kafka["Kafka"]
        placed{{orders.order-placed.v1}}
        paid{{payments.payment-completed.v1}}
        cdc{{shop.shop.dbo.*}}
        raw{{raw.shop.dbo.*}}
        enriched{{orders.enriched<br/>customer.order-totals}}
    end

    api -.->|outbox dispatcher| placed --> pay
    pay -.->|outbox dispatcher| paid --> api
    placed --> bridge
    paid --> bridge

    subgraph legacy["Legacy shop · cdc-order-pipeline"]
        bridge[Legacy bridge<br/>idempotent] -->|insert / mark PAID| mssql[(SQL Server<br/>dbo.orders)]
        shopapp([legacy app]) -->|ship / cancel| mssql
        mssql -->|CDC| dbz[Debezium<br/>2 connectors]
        streams[Kafka Streams<br/>Spring Boot] --> serving[(Postgres<br/>serving tables)]
    end

    dbz --> cdc --> streams --> enriched --> streams
    dbz --> raw --> lander

    subgraph analytics["Analytics · dbt-snowflake-order-analytics"]
        lander[Warehouse lander] --> wh[(DuckDB<br/>analytics_raw)]
        wh --> dbt[dbt build<br/>SCD2, incremental facts, tests] --> marts[(marts)]
        dbt --> docs[dbt docs<br/>lineage site]
    end
```

## The story it tells

A company is moving order taking out of a legacy SQL Server application, a piece at a time (the strangler-fig
pattern). The new .NET services own new orders, but warehouse staff still ship from the legacy app and every
report still reads its database. So:

1. **New services** take the order and the payment, using a transactional outbox and an idempotent inbox, so no
   event is lost or applied twice. ([dotnet-outbox-orders](https://github.com/amarmanthena/dotnet-outbox-orders))
2. **A bridge** writes each new order into the legacy `dbo.orders` table and marks it `PAID` when the payment
   lands. It doesn't care which event arrives first, and a replay changes nothing (`tools/legacy_bridge.py`).
3. **Change data capture** streams every change in the legacy database into Kafka, whoever made it: the bridge or
   the legacy app shipping and cancelling orders. Kafka Streams enriches each order with its customer and keeps a
   serving database current. (this repo)
4. **The warehouse** gets the same changes from a second Debezium connector shaped for landing raw change logs.
   In production that's the Snowflake Kafka connector; here a small lander writes them to DuckDB
   (`tools/warehouse_lander.py`). dbt builds the type 2 customer history, the incremental order fact and the
   revenue marts, runs its 31 tests, and publishes its docs site.
   ([dbt-snowflake-order-analytics](https://github.com/amarmanthena/dbt-snowflake-order-analytics))

## Run it

Requires Docker with about 4 GB of memory free (the stack used under 3 GB in testing) and `jq`.

```bash
cd e2e
./scripts/demo.sh
```

The script starts everything, registers both connectors, places five orders through the Orders API (plus one for a
guest the legacy shop doesn't know, which the bridge skips and logs), ships and cancels some orders in the legacy
database, runs dbt, and prints the same orders at each stop:

| Stop | What you see |
|---|---|
| Orders API | five orders moved from `Placed` to `Paid` by the payments worker |
| Legacy SQL Server | the same orders as `PAID`, `SHIPPED` or `CANCELLED`, mapped to their new ids, beside walk-in orders |
| Serving Postgres | every legacy order enriched with customer name and tier, plus running totals that drop the cancelled order |
| dbt marts | daily revenue by the customer's tier when they ordered, and lifetime value by customer |

Then open:

- **Traces:** http://localhost:16686, service `orders-api`. Each trace spans the HTTP call, both Kafka hops and both services.
- **dbt docs:** http://localhost:8081, with lineage from the raw change log to the marts.
- **Connectors:** http://localhost:8083/connectors?expand=status

Rerun dbt after more changes with `./scripts/run-dbt.sh`, look again with `./scripts/query.sh`, and stop with
`docker compose down -v`.

The .NET services and the dbt project are built straight from their GitHub repos. To use local clones instead:

```bash
export DOTNET_OUTBOX_ORDERS=../../dotnet-outbox-orders DBT_ORDER_ANALYTICS=../../dbt-snowflake-order-analytics
```

## Design notes

| Decision | Why |
|---|---|
| Bridge writes to the legacy database, not to the legacy app's API | The legacy app has no API for orders; its database is the contract every report already depends on |
| Mapping table `dbo.order_refs` with a `paid_at` column | Makes the bridge idempotent and order-independent: a payment seen before its order is remembered, and the order is inserted as `PAID` |
| Kafka offsets committed after the SQL Server commit | A crash replays events instead of losing them; the mapping table turns replays into no-ops |
| Two Debezium connectors on the same tables | The stream processor wants tombstones for deletes; the warehouse wants every change kept, with the operation and source time, as the Snowflake connector would land it |
| Topics created up front | Kafka Streams fails its first assignment if its input topics don't exist yet |
| One Postgres with a database per owner | Fewer containers for the demo; each service still has its own database and credentials scope |

## Files

```
docker-compose.yml           the whole platform
tools/legacy_bridge.py       new orders and payments into the legacy shop
tools/warehouse_lander.py    raw change topics into DuckDB (Snowflake Kafka connector stand-in)
tools/events.py              parsing and mapping, unit tested in tools/tests
connect/raw-cdc-source.json  second Debezium connector, shaped for the warehouse
sqlserver/order-refs.sql     the bridge's mapping table
dbt/                         dbt image and profile for the local warehouse
scripts/                     demo, connector registration, dbt run and queries
DEMO-SCRIPT.md               a three-minute walkthrough to record
```
