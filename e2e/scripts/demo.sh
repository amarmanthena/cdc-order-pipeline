#!/usr/bin/env bash
# One command: start everything, place orders through the new API, make legacy changes, and show the results.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${MSSQL_SA_PASSWORD:=Local_Dev_Only_1}"
export MSSQL_SA_PASSWORD

echo "== Starting the stack (the first build takes a few minutes)"
docker compose up -d --build

./scripts/register-connectors.sh

until curl -sf localhost:8080/healthz >/dev/null; do echo "waiting for the Orders API ..."; sleep 3; done

echo "== Placing orders through the new Orders API"
for order in '1 129.99' '2 42.50' '3 310.00' '1 18.25' '2 75.00'; do
  set -- $order
  curl -sf -X POST localhost:8080/orders -H 'content-type: application/json' \
    -d "{\"customerId\":\"$1\",\"amount\":$2,\"currency\":\"USD\"}" | jq -c '{id, customerId, amount, status}'
done
# Not a legacy customer number, so the bridge skips it and says why in its log.
curl -sf -X POST localhost:8080/orders -H 'content-type: application/json' \
  -d '{"customerId":"web-guest-7","amount":9.99,"currency":"USD"}' | jq -c '{id, customerId, amount, status}'

sql() { docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -d shop -h -1 -W -Q "SET NOCOUNT ON; $1"; }

echo "== Waiting for the bridge to copy the paid orders into the legacy shop"
until [ "$(sql "SELECT COUNT(*) FROM dbo.orders WHERE status = 'PAID';" | tr -d '[:space:]')" -ge 5 ]; do sleep 2; done

echo "== Making changes in the legacy shop, as its own app would"
sql "INSERT INTO dbo.orders (customer_id, amount) VALUES (2, 64.10), (3, 12.00);"           # walk-in orders
sql "UPDATE dbo.orders SET status = 'SHIPPED', updated_at = SYSUTCDATETIME() WHERE id = 1;"   # ships a web order
sql "UPDATE dbo.orders SET status = 'CANCELLED', updated_at = SYSUTCDATETIME() WHERE id = 4;" # cancels one
sql "UPDATE dbo.customers SET tier = 'GOLD', updated_at = SYSUTCDATETIME() WHERE id = 2;"     # upgrades Alan

echo "== Letting the changes flow"
sleep 15

./scripts/run-dbt.sh
./scripts/query.sh

cat <<'MSG'

Open:
  Jaeger traces   http://localhost:16686   (service orders-api: one trace across HTTP, Kafka and both services)
  dbt docs        http://localhost:8081    (lineage from the raw change log to the marts)
  Kafka Connect   http://localhost:8083/connectors?expand=status
Stop with: docker compose down -v
MSG
