#!/usr/bin/env bash
# Registers (or updates) both Debezium connectors: one feeds the stream processor, one feeds the warehouse.
set -euo pipefail
: "${MSSQL_SA_PASSWORD:=Local_Dev_Only_1}"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
E2E="$(cd "$(dirname "$0")/.." && pwd)"

until curl -sf "$CONNECT_URL/connectors" >/dev/null; do
  echo "waiting for Kafka Connect at $CONNECT_URL ..."; sleep 3
done

for file in "$E2E/../connect/sqlserver-source.json" "$E2E/connect/raw-cdc-source.json"; do
  name=$(jq -r .name "$file")
  sed "s/\${MSSQL_SA_PASSWORD}/${MSSQL_SA_PASSWORD}/" "$file" | jq .config |
    curl -sf -X PUT -H 'Content-Type: application/json' --data @- "$CONNECT_URL/connectors/$name/config" >/dev/null
  echo "registered $name"
done
