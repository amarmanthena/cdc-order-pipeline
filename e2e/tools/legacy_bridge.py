"""Strangler-fig bridge: copies orders taken by the new .NET services into the legacy SQL Server shop database.

Legacy reports and the CDC pipeline keep reading dbo.orders, so new orders show up there without the new services
knowing the legacy schema exists. The bridge is idempotent and doesn't care which event arrives first:

* OrderPlaced inserts a legacy order (as PAID if its payment was already seen) and records the mapping.
* PaymentCompleted marks the legacy order PAID, or remembers the payment until the order arrives.

Kafka offsets are committed only after the SQL Server transaction commits, so a crash replays events and the
mapping table turns the replays into no-ops.
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

import pymssql
from confluent_kafka import Consumer, KafkaError, KafkaException

from events import (
    ORDER_PLACED_TOPIC,
    PAYMENT_COMPLETED_TOPIC,
    OrderPlaced,
    PaymentCompleted,
    legacy_customer_id,
    parse_integration_event,
)

log = logging.getLogger("legacy-bridge")


def connect_sql():
    while True:
        try:
            return pymssql.connect(
                server=os.environ.get("MSSQL_HOST", "sqlserver"),
                user="sa",
                password=os.environ["MSSQL_SA_PASSWORD"],
                database="shop",
                autocommit=False,
            )
        except pymssql.Error as exc:
            log.info("waiting for SQL Server: %s", exc)
            time.sleep(3)


def handle_order_placed(conn, event: OrderPlaced) -> str:
    customer = legacy_customer_id(event.customer_id)
    with conn.cursor() as cur:
        if customer is None:
            conn.rollback()
            return f"skipped order {event.order_id}: customer '{event.customer_id}' is not a legacy customer number"
        cur.execute("SELECT 1 FROM dbo.customers WHERE id = %d", (customer,))
        if cur.fetchone() is None:
            conn.rollback()
            return f"skipped order {event.order_id}: legacy customer {customer} does not exist"

        cur.execute(
            "SELECT order_id, paid_at FROM dbo.order_refs WITH (UPDLOCK, HOLDLOCK) WHERE external_order_id = %s",
            (str(event.order_id),),
        )
        ref = cur.fetchone()
        if ref is not None and ref[0] is not None:
            conn.rollback()
            return f"order {event.order_id} already bridged as legacy order {ref[0]}"

        status = "PAID" if ref is not None and ref[1] is not None else "PLACED"
        cur.execute(
            "INSERT INTO dbo.orders (customer_id, status, amount) OUTPUT inserted.id VALUES (%d, %s, %s)",
            (customer, status, str(event.amount)),
        )
        legacy_id = cur.fetchone()[0]
        if ref is None:
            cur.execute(
                "INSERT INTO dbo.order_refs (external_order_id, order_id) VALUES (%s, %d)",
                (str(event.order_id), legacy_id),
            )
        else:
            cur.execute(
                "UPDATE dbo.order_refs SET order_id = %d WHERE external_order_id = %s",
                (legacy_id, str(event.order_id)),
            )
    conn.commit()
    return f"order {event.order_id} -> legacy order {legacy_id} ({status})"


def handle_payment_completed(conn, event: PaymentCompleted) -> str:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT order_id, paid_at FROM dbo.order_refs WITH (UPDLOCK, HOLDLOCK) WHERE external_order_id = %s",
            (str(event.order_id),),
        )
        ref = cur.fetchone()
        if ref is None:
            cur.execute(
                "INSERT INTO dbo.order_refs (external_order_id, paid_at) VALUES (%s, SYSUTCDATETIME())",
                (str(event.order_id),),
            )
            conn.commit()
            return f"payment for order {event.order_id} arrived first; remembered until the order arrives"
        if ref[1] is not None:
            conn.rollback()
            return f"payment for order {event.order_id} already seen"

        cur.execute(
            "UPDATE dbo.order_refs SET paid_at = SYSUTCDATETIME() WHERE external_order_id = %s",
            (str(event.order_id),),
        )
        cur.execute(
            "UPDATE dbo.orders SET status = 'PAID', updated_at = SYSUTCDATETIME() "
            "WHERE id = %d AND status = 'PLACED'",
            (ref[0],),
        )
    conn.commit()
    return f"legacy order {ref[0]} marked PAID"


def is_transient(err: KafkaError) -> bool:
    """Topics are created on first write, so 'unknown topic' at startup is expected."""
    return err.retriable() or err.code() in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    # docker stop sends SIGTERM: exit through the finally block so the consumer leaves its group cleanly.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    conn = connect_sql()
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        "group.id": "legacy-bridge",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    consumer.subscribe([ORDER_PLACED_TOPIC, PAYMENT_COMPLETED_TOPIC])
    log.info("bridging %s and %s into SQL Server", ORDER_PLACED_TOPIC, PAYMENT_COMPLETED_TOPIC)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if is_transient(msg.error()):
                    continue
                raise KafkaException(msg.error())
            event = parse_integration_event(msg.topic(), msg.value())
            if isinstance(event, OrderPlaced):
                log.info(handle_order_placed(conn, event))
            elif isinstance(event, PaymentCompleted):
                log.info(handle_payment_completed(conn, event))
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
