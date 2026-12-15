import os
import unittest
from decimal import Decimal
from unittest.mock import patch

from fastapi.testclient import TestClient

from webhook_kafka import app
from webhook_kafka.consumer import KafkaTransactionConsumer, TransactionStore
from webhook_kafka.events import EventConfigurationStore
from webhook_kafka.formula import evaluate_formula

from postgres_support import isolated_database, isolated_database_url


class FakeProducer:
    def flush(self, timeout: int) -> None:
        pass

    def close(self, timeout: int) -> None:
        pass


class FakeConsumer:
    def __init__(self, *args, **kwargs):
        pass

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def status(self) -> dict[str, str | None]:
        return {"state": "connected", "error": None}


class EmptyTopicOffsets:
    def partitions_for_topic(self, topic: str) -> set[int]:
        return {0}

    def beginning_offsets(self, partitions, timeout_ms: int):
        return {partition: 1 for partition in partitions}

    def end_offsets(self, partitions, timeout_ms: int):
        return {partition: 1 for partition in partitions}


class FormulaTests(unittest.TestCase):
    def test_evaluates_arithmetic_using_declared_payload_arguments(self) -> None:
        result = evaluate_formula(
            "(amount * multiplier) + 2",
            ["amount", "multiplier"],
            {"amount": 5, "multiplier": 3},
        )

        self.assertEqual(result, Decimal("17"))

    def test_rejects_missing_arguments_and_executable_python(self) -> None:
        with self.assertRaisesRegex(ValueError, "missing required fields"):
            evaluate_formula("amount * 2", ["amount"], {})

        with self.assertRaisesRegex(ValueError, "arithmetic"):
            evaluate_formula("__import__('os')", [], {})


class EventConfigurationTests(unittest.TestCase):
    def test_removes_local_messages_and_points_when_kafka_offsets_are_empty(self) -> None:
        database = isolated_database(self)
        transaction_store = TransactionStore(database)
        event_store = EventConfigurationStore(database)
        transaction_store.record(
            "transaction", 0, 0, {"amount": 25}, "2026-12-08T00:00:00+00:00"
        )
        event_store.save_event(
            "transaction", "transaction", "amount * 2", ["amount"]
        )
        self.assertEqual(
            event_store.record_calculation(
                "transaction", 0, 0, {"amount": 25}
            ),
            Decimal("50"),
        )

        consumer = KafkaTransactionConsumer(
            transaction_store, "transaction", event_store
        )
        consumer._reconcile_topic_offsets(EmptyTopicOffsets())

        transaction_snapshot = transaction_store.snapshot()
        self.assertEqual(transaction_snapshot["balance"], "0")
        self.assertEqual(transaction_snapshot["message_count"], 0)
        self.assertEqual(transaction_snapshot["messages"], [])
        self.assertEqual(event_store.snapshot()["points_balance"], "0")

    def test_calculates_per_topic_without_an_event_payload_field(self) -> None:
        database = isolated_database(self)
        store = EventConfigurationStore(database)
        store.save_event(
            "orders",
            "orders",
            "amount * multiplier",
            ["amount", "multiplier"],
        )

        payload = {"amount": 5, "multiplier": 3}
        self.assertEqual(store.record_calculation("orders", 0, 2, payload), Decimal("15"))
        self.assertEqual(store.record_calculation("orders", 0, 2, payload), Decimal("15"))
        self.assertIsNone(
            store.record_calculation("orders", 0, 3, {"amount": 5})
        )
        snapshot = store.snapshot()
        self.assertEqual(snapshot["points_balance"], "15")
        self.assertEqual(snapshot["successful_calculations"], 1)
        self.assertEqual(snapshot["failed_calculations"], 1)

    def test_event_page_and_configuration_crud(self) -> None:
        environment = {"DATABASE_URL": isolated_database_url(self)}
        with (
            patch.dict(os.environ, environment),
            patch("webhook_kafka.KafkaProducer", return_value=FakeProducer()),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
            TestClient(app) as client,
        ):
            page = client.get("/configure-events/orders")
            self.assertEqual(page.status_code, 200)
            self.assertIn("Points formula", page.text)

            created = client.post(
                "/api/topics/orders/events",
                json={
                    "event_name": "orders",
                    "calculation_logic": "amount * 2",
                    "required_arguments": ["amount"],
                },
            )
            self.assertEqual(created.status_code, 201)
            self.assertEqual(created.json()["event_name"], "orders")

            duplicate = client.post(
                "/api/topics/orders/events",
                json={
                    "event_name": "orders",
                    "calculation_logic": "amount",
                    "required_arguments": ["amount"],
                },
            )
            self.assertEqual(duplicate.status_code, 409)

            mismatched_name = client.post(
                "/api/topics/orders/events",
                json={
                    "event_name": "order.paid",
                    "calculation_logic": "amount",
                    "required_arguments": ["amount"],
                },
            )
            self.assertEqual(mismatched_name.status_code, 422)

            invalid = client.post(
                "/api/topics/orders/events",
                json={
                    "event_name": "orders",
                    "calculation_logic": "__import__('os')",
                    "required_arguments": [],
                },
            )
            self.assertEqual(invalid.status_code, 422)

            updated = client.put(
                "/api/topics/orders/events/orders",
                json={
                    "event_name": "orders",
                    "calculation_logic": "-amount",
                    "required_arguments": ["amount"],
                },
            )
            self.assertEqual(updated.status_code, 200)
            self.assertEqual(updated.json()["event_name"], "orders")

            deleted = client.delete("/api/topics/orders/events/orders")
            self.assertEqual(deleted.status_code, 204)
            self.assertEqual(client.get("/api/topics/orders/events").json(), [])


if __name__ == "__main__":
    unittest.main()
