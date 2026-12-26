"""Pure functions shared by the bridge and the lander, kept free of Kafka and database code so they are easy to test."""
from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

ORDER_PLACED_TOPIC = "orders.order-placed.v1"
PAYMENT_COMPLETED_TOPIC = "payments.payment-completed.v1"

RAW_CUSTOMERS_TOPIC = "raw.shop.dbo.customers"
RAW_ORDERS_TOPIC = "raw.shop.dbo.orders"


@dataclass(frozen=True)
class OrderPlaced:
    message_id: UUID
    order_id: UUID
    customer_id: str
    amount: Decimal
    currency: str


@dataclass(frozen=True)
class PaymentCompleted:
    message_id: UUID
    order_id: UUID
    amount: Decimal


def parse_integration_event(topic: str, value: bytes | str) -> OrderPlaced | PaymentCompleted | None:
    """Reads the envelope the .NET services publish: {id, type, occurredAt, payload} with payload as a JSON string."""
    envelope = json.loads(value)
    payload = json.loads(envelope["payload"], parse_float=Decimal, parse_int=Decimal)
    message_id = UUID(envelope["id"])
    if topic == ORDER_PLACED_TOPIC:
        return OrderPlaced(
            message_id=message_id,
            order_id=UUID(payload["orderId"]),
            customer_id=str(payload["customerId"]),
            amount=Decimal(payload["amount"]),
            currency=str(payload["currency"]).upper(),
        )
    if topic == PAYMENT_COMPLETED_TOPIC:
        return PaymentCompleted(
            message_id=message_id,
            order_id=UUID(payload["orderId"]),
            amount=Decimal(payload["amount"]),
        )
    return None


def legacy_customer_id(customer_id: str) -> int | None:
    """The legacy shop keys customers by number. Anything else can't be bridged and is skipped."""
    text = customer_id.strip()
    if not text.isdigit():
        return None
    value = int(text)
    return value if value > 0 else None


# Column order of the RAW.CDC tables, matching the seeds in dbt-snowflake-order-analytics.
RAW_COLUMNS = {
    RAW_CUSTOMERS_TOPIC: ("raw_customers_cdc", ["id", "name", "email", "tier", "__op", "__source_ts_ms"]),
    RAW_ORDERS_TOPIC: ("raw_orders_cdc", ["id", "customer_id", "status", "amount", "created_at_ms", "__op", "__source_ts_ms"]),
}


def raw_row(topic: str, value: bytes | str | None) -> tuple[str, tuple] | None:
    """Turns an unwrapped Debezium change event into a row for the warehouse change-log table.

    The raw connector adds __op and __source_ts_ms and rewrites deletes as the last row image with __op = 'd',
    which is the shape the Snowflake Kafka connector would land in production.
    """
    if value is None or topic not in RAW_COLUMNS:
        return None
    record = json.loads(value)
    table, columns = RAW_COLUMNS[topic]
    if topic == RAW_ORDERS_TOPIC:
        record = {**record, "created_at_ms": record.get("created_at")}
    return table, tuple(record.get(c) for c in columns)
