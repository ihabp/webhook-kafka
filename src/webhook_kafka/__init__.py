from pathlib import Path
import json
import os
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, FileResponse
from kafka import KafkaProducer
from kafka.errors import KafkaError

from .consumer import KafkaTransactionConsumer, TransactionStore
from .db import Database, database_url
from .events import EventConfigurationStore, router as events_router

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transaction")

BASE_DIR = Path(__file__).resolve().parent
print(BASE_DIR)

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=3,
    )
    app.state.database = Database(database_url())
    app.state.transaction_store = TransactionStore(app.state.database)
    app.state.event_configuration_store = EventConfigurationStore(app.state.database)
    app.state.transaction_consumer = KafkaTransactionConsumer(
        app.state.transaction_store, KAFKA_TOPIC, app.state.event_configuration_store
    )
    app.state.transaction_consumer.start()
    try:
        yield
    finally:
        app.state.transaction_consumer.stop()
        try:
            app.state.producer.flush(timeout=10)
        finally:
            try:
                app.state.producer.close(timeout=10)
            finally:
                app.state.database.close()


app = FastAPI(lifespan=lifespan)
app.include_router(events_router)


@app.get("/balance")
def balance_page() -> FileResponse:
    return FileResponse(BASE_DIR / "templates" / "balance.html", media_type="text/html")


@app.get("/dispatch")
def dispatch_page() -> FileResponse:
    return FileResponse(BASE_DIR / "templates" / "dispatch.html")


@app.get("/api/balance")
def get_balance(request: Request) -> dict[str, Any]:
    return {
        **request.app.state.transaction_store.snapshot(),
        **request.app.state.event_configuration_store.snapshot(),
        "consumer": request.app.state.transaction_consumer.status(),
    }


@app.get("/api/topics")
def list_topics(request: Request) -> dict[str, Any]:
    topics = request.app.state.event_configuration_store.topics()
    topics.add(KAFKA_TOPIC)
    return {"default_topic": KAFKA_TOPIC, "topics": sorted(topics)}


@app.post("/webhook", status_code=202)
def receive_webhook(
    payload: dict[str, Any], request: Request, topic: str = KAFKA_TOPIC
) -> dict[str, str]:
    allowed_topics = request.app.state.event_configuration_store.topics()
    allowed_topics.add(KAFKA_TOPIC)
    if topic not in allowed_topics:
        raise HTTPException(
            status_code=422,
            detail="Choose the default topic or configure an event for this topic first.",
        )
    try:
        request.app.state.producer.send(topic, value=payload).get(timeout=10)
    except KafkaError as exc:
        raise HTTPException(
            status_code=503, detail="Failed to publish message to Kafka"
        ) from exc

    return {"status": "queued"}


def main() -> None:
    uvicorn.run(
        "webhook_kafka:app",
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "6700")),
    )
