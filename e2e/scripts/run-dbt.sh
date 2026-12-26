#!/usr/bin/env bash
# Builds and tests the dbt marts on the live change log, then refreshes the docs site at http://localhost:8081.
# DuckDB allows one writer, so the lander pauses while dbt runs; it picks up where it left off afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose stop warehouse-lander >/dev/null
trap 'docker compose start warehouse-lander >/dev/null' EXIT
docker compose run --rm dbt
