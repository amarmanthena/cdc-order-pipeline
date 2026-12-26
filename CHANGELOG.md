# Changelog

All notable changes to this project are written down here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow [Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-26

### Added
- End-to-end platform in `e2e/`: one `docker compose` that runs this pipeline with the .NET outbox services and the
  dbt project, a legacy bridge that writes new orders into SQL Server, a second Debezium connector shaped for the
  warehouse, a DuckDB lander, a demo script and a recording script.
- `e2e` workflow that runs the whole platform and checks each stop.
- SQL Server CDC source with Debezium, unwrapped events and string decimals.
- Kafka Streams topology that enriches orders with their customer and keeps per-customer totals from a `KTable`,
  so updates, cancellations and deletes adjust totals instead of double counting.
- Idempotent Postgres serving sink.
- `TopologyTestDriver` tests, local stack, and ADRs 0001 to 0003.

[1.0.0]: https://github.com/amarmanthena/cdc-order-pipeline/releases/tag/v1.0.0
