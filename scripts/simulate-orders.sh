#!/usr/bin/env bash
# Writes a burst of inserts and updates to SQL Server so you can watch them flow through the pipeline.
set -euo pipefail
: "${MSSQL_SA_PASSWORD:=Local_Dev_Only_1}"
sql() { docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -d shop -Q "$1"; }

for i in $(seq 1 10); do
  customer=$(( (RANDOM % 3) + 1 ))
  amount=$(( (RANDOM % 400) + 20 )).$(( RANDOM % 100 ))
  sql "INSERT INTO dbo.orders (customer_id, amount) VALUES ($customer, $amount);"
done
sql "UPDATE dbo.orders SET status = 'SHIPPED', updated_at = SYSUTCDATETIME() WHERE id % 3 = 0;"
sql "UPDATE dbo.orders SET status = 'CANCELLED', updated_at = SYSUTCDATETIME() WHERE id % 5 = 0;"
sql "UPDATE dbo.customers SET tier = 'GOLD', updated_at = SYSUTCDATETIME() WHERE id = 2;"
echo "done: 10 orders inserted, some shipped, some cancelled, one customer upgraded"
