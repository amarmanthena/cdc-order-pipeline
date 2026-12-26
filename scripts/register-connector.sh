#!/usr/bin/env bash
# Registers the Debezium SQL Server source connector with Kafka Connect.
set -euo pipefail
: "${MSSQL_SA_PASSWORD:=Local_Dev_Only_1}"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
DIR="$(cd "$(dirname "$0")/.." && pwd)"

until curl -sf "$CONNECT_URL/connectors" >/dev/null; do
  echo "waiting for Kafka Connect at $CONNECT_URL ..."; sleep 3
done

sed "s/\${MSSQL_SA_PASSWORD}/${MSSQL_SA_PASSWORD}/" "$DIR/connect/sqlserver-source.json" |
  curl -sf -X POST -H 'Content-Type: application/json' --data @- "$CONNECT_URL/connectors" | jq .
