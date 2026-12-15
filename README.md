# Webhook Kafka

Live at [https://webhook-kafka-production.up.railway.app/](https://webhook-kafka-production.up.railway.app/)
A PoC for GLS.
This service accepts JSON webhook payloads and publishes them to the Kafka topic.

The default '/' route doesn't have anything attached to it.
Use the app only through '/dispatch' or '/balance'. More information
below on what you will find on those pages.

## Run

The whole stack runs with Docker Compose (project `webhook-kafka`):

```powershell
docker compose up -d --build
```

| Service        | What it is                       | Host address            |
|----------------|----------------------------------|-------------------------|
| `web`          | this server, built from `Dockerfile` | http://localhost:6700 |
| `kafka-native` | Kafka broker (KRaft, single node) | localhost:9092         |
| `kafbat-ui`    | Kafka web UI                     | http://localhost:8080   |
| `postgres`     | PostgreSQL 18                    | localhost:5432          |

Kafka and PostgreSQL keep their data in the `kafka-data` and `postgres-data`
volumes, so it survives `docker compose down`; `docker compose down -v` deletes
it.

To run the server outside Docker instead, start the other services and run it
with uv:

```powershell
docker compose up -d postgres kafka-native kafbat-ui
uv sync
uv run webhook-kafka
```

The service stores its data in PostgreSQL. Outside Docker it connects to
`postgresql://webhook:webhook@localhost:5432/webhook_kafka` by default; set
`DATABASE_URL` to use another database. Tables are created on startup.

`scripts/migrate_sqlite.py` copies data from the SQLite files used by earlier
versions into an empty PostgreSQL database.

Open `http://localhost:6700/dispatch` for a browser page with an editable
example payload and a topic selector. It lists the default topic and topics
with configured events. Sending the payload posts it to `/webhook` and shows
the delivery result.

Open `http://localhost:6700/configure-events` to create event rules, or use
`/configure-events/<topic-name>` to open a topic directly. A topic is an event:
each topic has one formula, applied to every message published there. Payloads
do not need an `event` field. Formulas calculate points from the numeric
payload fields listed as required arguments, using safe arithmetic expressions
such as `amount * multiplier` rather than executable Python scripts. Event
rules and calculated points are stored in PostgreSQL.

The balance view periodically reconciles its local message and points history
against Kafka's retained offsets, so cleared or expired records disappear
within a few seconds.

Send a webhook:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:6700/webhook `
  -ContentType "application/json" -Body '{"amount":1000}'
```

The endpoint accepts any JSON object. It returns `202 Accepted` once Kafka
acknowledges the message, or `503 Service Unavailable` if the message cannot
be published.

## Test

The tests need a reachable PostgreSQL server; each test runs in its own
temporary schema, which is dropped afterwards. They use `TEST_DATABASE_URL`,
then `DATABASE_URL`, then the docker compose default, and are skipped when no
server is reachable.

```powershell
docker compose up -d postgres
uv run python -m unittest discover tests
```
