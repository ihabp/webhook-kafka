import os
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from kafka.errors import KafkaError

from webhook_kafka import KAFKA_TOPIC, app

from postgres_support import isolated_database_url


class FakeFuture:
    def __init__(self, error: Exception | None = None):
        self.error = error

    def get(self, timeout: int) -> None:
        if self.error:
            raise self.error


class FakeProducer:
    def __init__(self, future: FakeFuture | None = None):
        self.future = future or FakeFuture()
        self.messages: list[tuple[str, dict]] = []

    def send(self, topic: str, value: dict) -> FakeFuture:
        self.messages.append((topic, value))
        return self.future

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


class WebhookTests(unittest.TestCase):
    def setUp(self) -> None:
        self.environment_patch = patch.dict(
            os.environ, {"DATABASE_URL": isolated_database_url(self)}
        )
        self.environment_patch.start()
        self.addCleanup(self.environment_patch.stop)

    def test_dispatch_page_includes_default_payload_and_webhook_target(self) -> None:
        with (
            patch("webhook_kafka.KafkaProducer", return_value=FakeProducer()),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
        ):
            with TestClient(app) as client:
                response = client.get("/dispatch")

        self.assertEqual(response.status_code, 200)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertIn('"amount": 1000', response.text)
        self.assertIn('fetch(`/webhook?topic=${encodeURIComponent(topic)}`', response.text)
        self.assertIn('id="topic-select"', response.text)
        self.assertIn('fetch("/api/topics")', response.text)

    def test_publishes_payload_to_transaction_topic(self) -> None:
        producer = FakeProducer()
        with (
            patch("webhook_kafka.KafkaProducer", return_value=producer),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
        ):
            with TestClient(app) as client:
                response = client.post("/webhook", json={"amount": 1000})

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json(), {"status": "queued"})
        self.assertEqual(producer.messages, [(KAFKA_TOPIC, {"amount": 1000})])

    def test_publishes_to_a_selected_configured_topic(self) -> None:
        producer = FakeProducer()
        with (
            patch("webhook_kafka.KafkaProducer", return_value=producer),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
            TestClient(app) as client,
        ):
            configured = client.post(
                "/api/topics/custom-events/events",
                json={
                    "event_name": "custom-events",
                    "calculation_logic": "amount",
                    "required_arguments": ["amount"],
                },
            )
            self.assertEqual(configured.status_code, 201)
            self.assertEqual(
                client.get("/api/topics").json()["topics"],
                sorted([KAFKA_TOPIC, "custom-events"]),
            )

            response = client.post(
                "/webhook?topic=custom-events", json={"amount": 12}
            )
            rejected = client.post(
                "/webhook?topic=unknown", json={"amount": 12}
            )

        self.assertEqual(response.status_code, 202)
        self.assertEqual(producer.messages, [("custom-events", {"amount": 12})])
        self.assertEqual(rejected.status_code, 422)

    def test_rejects_non_object_payload(self) -> None:
        producer = FakeProducer()
        with (
            patch("webhook_kafka.KafkaProducer", return_value=producer),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
        ):
            with TestClient(app) as client:
                response = client.post("/webhook", json=[{"amount": 1000}])

        self.assertEqual(response.status_code, 422)
        self.assertEqual(producer.messages, [])

    def test_returns_service_unavailable_when_kafka_publish_fails(self) -> None:
        producer = FakeProducer(FakeFuture(KafkaError("broker unavailable")))
        with (
            patch("webhook_kafka.KafkaProducer", return_value=producer),
            patch("webhook_kafka.KafkaTransactionConsumer", FakeConsumer),
        ):
            with TestClient(app) as client:
                response = client.post("/webhook", json={"amount": 1000})

        self.assertEqual(response.status_code, 503)
