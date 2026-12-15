import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import psycopg
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import TopicPartition
from psycopg.types.json import Json

from .db import Database
from .events import SCHEMA_LOCK_ID, EventConfigurationStore


logger = logging.getLogger(__name__)


class TransactionStore:
    def __init__(self, database: Database):
        self.database = database
        with self.database.connection() as connection:
            # Serialise schema creation between processes starting together.
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_ID,))
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS transaction_messages (
                    id BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    message_offset BIGINT NOT NULL,
                    payload JSON NOT NULL,
                    amount NUMERIC,
                    received_at TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (topic, partition_id, message_offset)
                );
                CREATE TABLE IF NOT EXISTS transaction_balance (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    amount NUMERIC NOT NULL,
                    message_count BIGINT NOT NULL
                );
                INSERT INTO transaction_balance (id, amount, message_count)
                VALUES (1, 0, 0)
                ON CONFLICT (id) DO NOTHING;
                """
            )

    @staticmethod
    def _amount(payload: dict[str, Any]) -> Decimal | None:
        value = payload.get("amount")
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            return None
        try:
            amount = Decimal(str(value))
        except InvalidOperation:
            return None
        return amount if amount.is_finite() else None

    def record(
        self,
        topic: str,
        partition: int,
        offset: int,
        payload: dict[str, Any],
        received_at: str,
    ) -> None:
        amount = self._amount(payload)
        with self.database.connection() as connection:
            cursor = connection.execute(
                """
                INSERT INTO transaction_messages
                    (topic, partition_id, message_offset, payload, amount, received_at)
                VALUES (%s, %s, %s, %s, %s, %s::timestamptz)
                ON CONFLICT (topic, partition_id, message_offset) DO NOTHING
                """,
                (topic, partition, offset, Json(payload), amount, received_at),
            )
            if cursor.rowcount == 0:
                return

            connection.execute(
                """
                UPDATE transaction_balance
                SET amount = amount + COALESCE(%s::numeric, 0),
                    message_count = message_count + 1
                WHERE id = 1
                """,
                (amount,),
            )

    def reconcile_topic_offsets(
        self, topic: str, offsets: dict[int, tuple[int, int]]
    ) -> int:
        removed_count = 0
        removed_amount = Decimal(0)
        with self.database.connection() as connection:
            partitions = connection.execute(
                "SELECT DISTINCT partition_id FROM transaction_messages WHERE topic = %s",
                (topic,),
            ).fetchall()
            for (partition,) in partitions:
                if partition in offsets:
                    beginning, end = offsets[partition]
                    stale_rows = connection.execute(
                        """
                        DELETE FROM transaction_messages
                        WHERE topic = %s AND partition_id = %s
                          AND (message_offset < %s OR message_offset >= %s)
                        RETURNING amount
                        """,
                        (topic, partition, beginning, end),
                    ).fetchall()
                else:
                    stale_rows = connection.execute(
                        """
                        DELETE FROM transaction_messages
                        WHERE topic = %s AND partition_id = %s
                        RETURNING amount
                        """,
                        (topic, partition),
                    ).fetchall()
                removed_count += len(stale_rows)
                removed_amount += sum(
                    (amount for (amount,) in stale_rows if amount is not None),
                    Decimal(0),
                )

            if removed_count:
                connection.execute(
                    """
                    UPDATE transaction_balance
                    SET amount = amount - %s, message_count = message_count - %s
                    WHERE id = 1
                    """,
                    (removed_amount, removed_count),
                )
        return removed_count

    def snapshot(self, limit: int = 50) -> dict[str, Any]:
        with self.database.connection() as connection:
            balance, count = connection.execute(
                "SELECT amount, message_count FROM transaction_balance WHERE id = 1"
            ).fetchone()
            messages = connection.execute(
                """
                SELECT payload, amount, received_at
                FROM transaction_messages
                ORDER BY id DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
        return {
            "balance": str(balance),
            "message_count": count,
            "messages": [
                {
                    "payload": payload,
                    "amount": str(amount) if amount is not None else None,
                    "received_at": received_at.astimezone(timezone.utc).isoformat(),
                }
                for payload, amount, received_at in messages
            ],
        }


class KafkaTransactionConsumer:
    def __init__(
        self,
        store: TransactionStore,
        topic: str,
        event_store: EventConfigurationStore | None = None,
    ):
        self.store = store
        self.topic = topic
        self.event_store = event_store
        self.bootstrap_servers = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ).split(",")
        self.group_id = os.getenv("KAFKA_CONSUMER_GROUP", "webhook-kafka-balance")
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._status = "starting"
        self._error: str | None = None
        self._thread = threading.Thread(
            target=self._consume, name="transaction-consumer", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)

    def status(self) -> dict[str, str | None]:
        with self._lock:
            return {"state": self._status, "error": self._error}

    def _set_status(self, state: str, error: str | None = None) -> None:
        with self._lock:
            self._status = state
            self._error = error

    @staticmethod
    def _received_at(timestamp: int | None) -> str:
        if timestamp is not None and timestamp >= 0:
            try:
                return datetime.fromtimestamp(
                    timestamp / 1000, tz=timezone.utc
                ).isoformat()
            except (OSError, OverflowError, ValueError):
                pass
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _payload(value: bytes | None) -> dict[str, Any]:
        raw = value or b"null"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = {"_raw": raw.decode("utf-8", errors="replace")}
        return payload if isinstance(payload, dict) else {"_value": payload}

    def _consume(self) -> None:
        while not self._stop.is_set():
            consumer = None
            self._set_status("connecting")
            try:
                consumer = KafkaConsumer(
                    bootstrap_servers=self.bootstrap_servers,
                    group_id=self.group_id,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                )
                topics = self._subscription_topics()
                consumer.subscribe(topics)
                self._set_status("connected")
                last_maintenance = 0.0
                while not self._stop.is_set():
                    batches = consumer.poll(timeout_ms=1000)
                    for partition, records in batches.items():
                        for message in records:
                            payload = self._payload(message.value)
                            if self.event_store is not None:
                                self.event_store.record_calculation(
                                    topic=message.topic,
                                    partition=partition.partition,
                                    offset=message.offset,
                                    payload=payload,
                                )
                            if message.topic != self.topic:
                                continue
                            self.store.record(
                                topic=message.topic,
                                partition=partition.partition,
                                offset=message.offset,
                                payload=payload,
                                received_at=self._received_at(message.timestamp),
                            )
                    if batches:
                        consumer.commit()
                    current_time = time.monotonic()
                    if current_time - last_maintenance >= 3:
                        updated_topics = self._subscription_topics()
                        if updated_topics != topics:
                            consumer.subscribe(updated_topics)
                            topics = updated_topics
                        self._reconcile_topic_offsets(consumer)
                        last_maintenance = current_time
            except (KafkaError, OSError, psycopg.Error) as exc:
                logger.exception("Kafka transaction consumer failed")
                self._set_status("error", str(exc))
                if not self._stop.wait(3):
                    continue
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except KafkaError:
                        logger.exception("Failed to close Kafka transaction consumer")

    def _subscription_topics(self) -> list[str]:
        topics = {self.topic}
        if self.event_store is not None:
            topics.update(self.event_store.topics())
        return sorted(topics)

    def _reconcile_topic_offsets(self, consumer: KafkaConsumer) -> None:
        partitions = consumer.partitions_for_topic(self.topic)
        if not partitions:
            return

        topic_partitions = [
            TopicPartition(self.topic, partition) for partition in sorted(partitions)
        ]
        beginning_offsets = consumer.beginning_offsets(topic_partitions, timeout_ms=10000)
        end_offsets = consumer.end_offsets(topic_partitions, timeout_ms=10000)
        if any(
            partition not in beginning_offsets or partition not in end_offsets
            for partition in topic_partitions
        ):
            return

        offsets = {
            partition.partition: (
                beginning_offsets[partition],
                end_offsets[partition],
            )
            for partition in topic_partitions
        }
        removed_messages = self.store.reconcile_topic_offsets(self.topic, offsets)
        removed_calculations = (
            self.event_store.reconcile_topic_offsets(self.topic, offsets)
            if self.event_store is not None
            else 0
        )
        if removed_messages or removed_calculations:
            logger.info(
                "Removed %d expired messages and %d point calculations for topic %r",
                removed_messages,
                removed_calculations,
                self.topic,
            )
