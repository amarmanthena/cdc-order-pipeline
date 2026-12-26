import json
import sys
import unittest
from decimal import Decimal
from pathlib import Path
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import (  # noqa: E402
    ORDER_PLACED_TOPIC,
    PAYMENT_COMPLETED_TOPIC,
    RAW_CUSTOMERS_TOPIC,
    RAW_ORDERS_TOPIC,
    OrderPlaced,
    PaymentCompleted,
    legacy_customer_id,
    parse_integration_event,
    raw_row,
)

ORDER_ID = "6f1c2c1e-7d0b-4b5e-9a57-2f0f6d0c9a11"


def envelope(event_type, payload):
    # Shape written by KafkaMessagePublisher in dotnet-outbox-orders (System.Text.Json web defaults).
    return json.dumps({
        "id": "0b8f3a52-3c55-4a8f-8d2e-6f4a4c1d9e01",
        "type": event_type,
        "occurredAt": "2026-12-26T02:00:00+00:00",
        "payload": json.dumps(payload),
    }).encode()


class IntegrationEventTests(unittest.TestCase):
    def test_order_placed(self):
        event = parse_integration_event(ORDER_PLACED_TOPIC, envelope(
            "OrderPlaced", {"orderId": ORDER_ID, "customerId": "2", "amount": 129.99, "currency": "usd"}))
        self.assertIsInstance(event, OrderPlaced)
        self.assertEqual(event.order_id, UUID(ORDER_ID))
        self.assertEqual(event.amount, Decimal("129.99"))   # no float rounding on money
        self.assertEqual(event.currency, "USD")

    def test_whole_number_amounts_stay_decimal(self):
        event = parse_integration_event(ORDER_PLACED_TOPIC, envelope(
            "OrderPlaced", {"orderId": ORDER_ID, "customerId": "1", "amount": 50, "currency": "USD"}))
        self.assertEqual(event.amount, Decimal("50"))

    def test_payment_completed(self):
        event = parse_integration_event(PAYMENT_COMPLETED_TOPIC, envelope(
            "PaymentCompleted",
            {"paymentId": "9d7c7c4e-1111-4a3b-8f6e-000000000001", "orderId": ORDER_ID, "amount": 10.5, "currency": "USD"}))
        self.assertIsInstance(event, PaymentCompleted)
        self.assertEqual(event.order_id, UUID(ORDER_ID))

    def test_other_topics_are_ignored(self):
        self.assertIsNone(parse_integration_event("something.else", envelope("X", {})))


class LegacyCustomerTests(unittest.TestCase):
    def test_numbers_map(self):
        self.assertEqual(legacy_customer_id(" 3 "), 3)

    def test_non_numbers_and_zero_do_not(self):
        for value in ["cust-42", "", "0", "-1", "2.5"]:
            self.assertIsNone(legacy_customer_id(value), value)


class RawRowTests(unittest.TestCase):
    def test_order_change_matches_dbt_source_columns(self):
        value = json.dumps({"id": 7, "customer_id": 2, "status": "PLACED", "amount": "40.28",
                            "created_at": 1767229200000, "updated_at": 1767229200000,
                            "__op": "c", "__source_ts_ms": 1767229200123}).encode()
        self.assertEqual(raw_row(RAW_ORDERS_TOPIC, value),
                         ("raw_orders_cdc", (7, 2, "PLACED", "40.28", 1767229200000, "c", 1767229200123)))

    def test_customer_change_drops_columns_the_warehouse_does_not_track(self):
        value = json.dumps({"id": 1, "name": "Ada", "email": "ada@example.com", "tier": "GOLD",
                            "updated_at": 1, "__op": "r", "__source_ts_ms": 5}).encode()
        self.assertEqual(raw_row(RAW_CUSTOMERS_TOPIC, value),
                         ("raw_customers_cdc", (1, "Ada", "ada@example.com", "GOLD", "r", 5)))

    def test_rewritten_delete_keeps_last_image(self):
        value = json.dumps({"id": 7, "customer_id": 2, "status": "PLACED", "amount": "40.28",
                            "created_at": 10, "__deleted": "true", "__op": "d", "__source_ts_ms": 20}).encode()
        self.assertEqual(raw_row(RAW_ORDERS_TOPIC, value)[1][5], "d")

    def test_tombstones_and_unknown_topics_are_skipped(self):
        self.assertIsNone(raw_row(RAW_ORDERS_TOPIC, None))
        self.assertIsNone(raw_row("shop.shop.dbo.orders", b"{}"))


if __name__ == "__main__":
    unittest.main()
