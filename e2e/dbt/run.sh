#!/usr/bin/env sh
# Builds and tests the marts on the change rows the lander has written, then publishes the docs site.
set -eu
dbt build --exclude resource_type:seed
dbt docs generate --static
mkdir -p /warehouse/docs
cp target/static_index.html /warehouse/docs/index.html
echo "dbt docs: http://localhost:8081"
