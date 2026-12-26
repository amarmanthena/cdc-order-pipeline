#!/usr/bin/env bash
# Shows the same orders at every stop: the new Orders API, the legacy database, the serving table and the marts.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${MSSQL_SA_PASSWORD:=Local_Dev_Only_1}"

echo "== 1. Orders API (new system of record)"
curl -sf localhost:8080/orders | jq -r '.[] | "\(.id)  customer \(.customerId)  \(.amount) \(.currency)  status \(.status)"'

echo; echo "== 2. Legacy SQL Server: dbo.orders, with the bridge's mapping"
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -d shop -W -s '|' -Q \
  "SET NOCOUNT ON; SELECT o.id, o.customer_id, o.status, o.amount, r.external_order_id AS new_order_id
   FROM dbo.orders o LEFT JOIN dbo.order_refs r ON r.order_id = o.id ORDER BY o.id;"

echo; echo "== 3. Serving Postgres, kept current by Kafka Streams"
docker compose exec -T postgres psql -U app -d serving -c \
  "select order_id, customer_name, customer_tier, status, amount from enriched_orders order by order_id;" \
  -c "select * from customer_order_totals order by customer_id;"

echo; echo "== 4. Warehouse marts built by dbt (run ./scripts/run-dbt.sh first)"
docker compose stop warehouse-lander >/dev/null
trap 'docker compose start warehouse-lander >/dev/null' EXIT
docker compose run --rm --no-deps --entrypoint python dbt -c "
import duckdb
con = duckdb.connect('/warehouse/order_analytics.duckdb', read_only=True)
for sql in ['select * from analytics.fct_daily_revenue order by order_date, customer_tier',
            'select customer_id, customer_name, current_tier, order_count, lifetime_revenue from analytics.customer_lifetime_value order by customer_id']:
    print(con.sql(sql))
"
