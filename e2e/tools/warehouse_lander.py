"""Lands the raw Debezium change topics in a local DuckDB warehouse, standing in for the Snowflake Kafka connector.

Rows are appended to analytics_raw.raw_customers_cdc and analytics_raw.raw_orders_cdc, the same tables and columns
the dbt project's sources read. The DuckDB file is opened only for the moment a batch is written, so dbt can use it
in between. Offsets are committed after the batch is written, so a crash replays rather than loses changes.
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

import duckdb
from confluent_kafka import Consumer, KafkaError, KafkaException

from events import RAW_COLUMNS, raw_row

log = logging.getLogger("warehouse-lander")

DDL = """
create schema if not exists {schema};
create table if not exists {schema}.raw_customers_cdc (
    id bigint, name varchar, email varchar, tier varchar, __op varchar, __source_ts_ms bigint);
create table if not exists {schema}.raw_orders_cdc (
    id bigint, customer_id bigint, status varchar, amount varchar, created_at_ms bigint,
    __op varchar, __source_ts_ms bigint);
"""


def write_batch(path: str, schema: str, rows: list[tuple[str, tuple]]) -> None:
    con = duckdb.connect(path)
    try:
        con.execute(DDL.format(schema=schema))
        con.execute("begin")
        for table, values in rows:
            placeholders = ", ".join("?" for _ in values)
            con.execute(f"insert into {schema}.{table} values ({placeholders})", list(values))
        con.execute("commit")
    finally:
        con.close()


def is_transient(err: KafkaError) -> bool:
    """Topics are created on first write, so 'unknown topic' at startup is expected."""
    return err.retriable() or err.code() in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    # docker stop sends SIGTERM: exit through the finally block so the consumer leaves its group cleanly.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    path = os.environ.get("WAREHOUSE_PATH", "/warehouse/order_analytics.duckdb")
    schema = os.environ.get("RAW_SCHEMA", "analytics_raw")
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        "group.id": "warehouse-lander",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(list(RAW_COLUMNS))
    log.info("landing %s into %s", ", ".join(RAW_COLUMNS), path)
    try:
        while True:
            messages = consumer.consume(num_messages=500, timeout=2.0)
            batch, last = [], None
            for msg in messages:
                if msg.error():
                    if is_transient(msg.error()):
                        continue
                    raise KafkaException(msg.error())
                last = msg
                row = raw_row(msg.topic(), msg.value())
                if row is not None:
                    batch.append(row)
            if last is None:
                continue
            while True:
                try:
                    if batch:
                        write_batch(path, schema, batch)
                    break
                except duckdb.IOException as exc:     # dbt has the file open; try again shortly
                    log.info("warehouse busy (%s), retrying", exc)
                    time.sleep(2)
            consumer.commit(asynchronous=False)
            if batch:
                log.info("landed %d change rows", len(batch))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
