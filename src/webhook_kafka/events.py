import logging
import re
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import psycopg
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from .db import Database
from .formula import evaluate_formula, validate_arguments, validate_formula

logger = logging.getLogger(__name__)
router = APIRouter()
_TOPIC_NAME = re.compile(r"[A-Za-z0-9._-]{1,249}\Z")
# Advisory lock key used while creating tables ("webhook" in ASCII).
SCHEMA_LOCK_ID = 0x77656268_6F6F6B


class EventConfigurationRequest(BaseModel):
    event_name: str = Field(max_length=249)
    calculation_logic: str = Field(max_length=512)
    required_arguments: list[str] = Field(default_factory=list)


class EventConfigurationStore:
    def __init__(self, database: Database):
        self.database = database
        with self.database.connection() as connection:
            # Serialise schema creation between processes starting together.
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_ID,))
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS topic_event_configurations (
                    topic TEXT PRIMARY KEY,
                    calculation_logic TEXT NOT NULL,
                    required_arguments JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL
                );
                CREATE TABLE IF NOT EXISTS event_calculations (
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    message_offset BIGINT NOT NULL,
                    event_name TEXT NOT NULL,
                    points NUMERIC,
                    error TEXT,
                    calculated_at TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (topic, partition_id, message_offset, event_name)
                );
                CREATE TABLE IF NOT EXISTS event_points_balance (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    points NUMERIC NOT NULL,
                    successful_calculations BIGINT NOT NULL,
                    failed_calculations BIGINT NOT NULL
                );
                INSERT INTO event_points_balance
                    (id, points, successful_calculations, failed_calculations)
                VALUES (1, 0, 0, 0)
                ON CONFLICT (id) DO NOTHING;
                """
            )

    @staticmethod
    def _validate_topic(topic: str) -> str:
        value = topic.strip()
        if (
            not _TOPIC_NAME.fullmatch(value)
            or value in {".", ".."}
        ):
            raise ValueError("Enter a valid Kafka topic name.")
        return value

    @staticmethod
    def _validate_event_name(event_name: str) -> str:
        return EventConfigurationStore._validate_topic(event_name)

    @classmethod
    def _validate_configuration(
        cls,
        topic: str,
        event_name: str,
        calculation_logic: str,
        required_arguments: list[str],
    ) -> tuple[str, str, list[str]]:
        topic = cls._validate_topic(topic)
        event_name = cls._validate_event_name(event_name)
        if event_name != topic:
            raise ValueError("The event name must match its Kafka topic.")
        required_arguments = validate_arguments(required_arguments)
        validate_formula(calculation_logic, required_arguments)
        return topic, event_name, required_arguments

    @staticmethod
    def _configuration(row: tuple[Any, ...]) -> dict[str, Any]:
        topic, logic, arguments, updated_at = row
        return {
            "topic": topic,
            "event_name": topic,
            "calculation_logic": logic,
            "required_arguments": arguments,
            "updated_at": updated_at.astimezone(timezone.utc).isoformat(),
        }

    def list_events(self, topic: str) -> list[dict[str, Any]]:
        topic = self._validate_topic(topic)
        with self.database.connection() as connection:
            rows = connection.execute(
                """
                SELECT topic, calculation_logic, required_arguments, updated_at
                FROM topic_event_configurations
                WHERE topic = %s
                """,
                (topic,),
            ).fetchall()
        return [self._configuration(row) for row in rows]

    def topics(self) -> set[str]:
        with self.database.connection() as connection:
            rows = connection.execute(
                "SELECT topic FROM topic_event_configurations"
            ).fetchall()
        return {row[0] for row in rows}

    def save_event(
        self,
        topic: str,
        event_name: str,
        calculation_logic: str,
        required_arguments: list[str],
        existing_event_name: str | None = None,
    ) -> dict[str, Any] | None:
        topic, event_name, required_arguments = self._validate_configuration(
            topic, event_name, calculation_logic, required_arguments
        )
        if existing_event_name is not None:
            existing_event_name = self._validate_event_name(existing_event_name)
            if existing_event_name != topic:
                raise ValueError("The event name must match its Kafka topic.")
        updated_at = datetime.now(timezone.utc)
        with self.database.connection() as connection:
            if existing_event_name is None:
                row = connection.execute(
                    """
                    INSERT INTO topic_event_configurations
                        (topic, calculation_logic, required_arguments, updated_at)
                    VALUES (%s, %s, %s, %s)
                    RETURNING topic, calculation_logic, required_arguments, updated_at
                    """,
                    (
                        topic,
                        calculation_logic.strip(),
                        Jsonb(required_arguments),
                        updated_at,
                    ),
                ).fetchone()
            else:
                row = connection.execute(
                    """
                    UPDATE topic_event_configurations
                    SET calculation_logic = %s, required_arguments = %s, updated_at = %s
                    WHERE topic = %s
                    RETURNING topic, calculation_logic, required_arguments, updated_at
                    """,
                    (
                        calculation_logic.strip(),
                        Jsonb(required_arguments),
                        updated_at,
                        topic,
                    ),
                ).fetchone()
                if row is None:
                    return None
        return self._configuration(row)

    def delete_event(self, topic: str, event_name: str) -> bool:
        topic = self._validate_topic(topic)
        event_name = self._validate_event_name(event_name)
        if event_name != topic:
            return False
        with self.database.connection() as connection:
            cursor = connection.execute(
                "DELETE FROM topic_event_configurations WHERE topic = %s",
                (topic,),
            )
            return cursor.rowcount > 0

    def record_calculation(
        self,
        topic: str,
        partition: int,
        offset: int,
        payload: dict[str, Any],
    ) -> Decimal | None:
        event_name = topic
        with self.database.connection() as connection:
            configuration = connection.execute(
                """
                SELECT calculation_logic, required_arguments
                FROM topic_event_configurations
                WHERE topic = %s
                """,
                (topic,),
            ).fetchone()
            if configuration is None:
                return None

            existing = connection.execute(
                """
                SELECT points, error FROM event_calculations
                WHERE topic = %s AND partition_id = %s AND message_offset = %s
                  AND event_name = %s
                """,
                (topic, partition, offset, event_name),
            ).fetchone()
            if existing is not None:
                return existing[0]

            logic, arguments = configuration
            try:
                points = evaluate_formula(logic, arguments, payload)
                error = None
            except ValueError as exc:
                points = None
                error = str(exc)
                logger.warning(
                    "Could not calculate points for event %r on topic %r: %s",
                    event_name,
                    topic,
                    error,
                )

            cursor = connection.execute(
                """
                INSERT INTO event_calculations
                    (topic, partition_id, message_offset, event_name, points, error, calculated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (topic, partition_id, message_offset, event_name) DO NOTHING
                """,
                (
                    topic,
                    partition,
                    offset,
                    event_name,
                    points,
                    error,
                    datetime.now(timezone.utc),
                ),
            )
            if cursor.rowcount:
                if points is None:
                    connection.execute(
                        """
                        UPDATE event_points_balance
                        SET failed_calculations = failed_calculations + 1
                        WHERE id = 1
                        """
                    )
                else:
                    connection.execute(
                        """
                        UPDATE event_points_balance
                        SET points = points + %s,
                            successful_calculations = successful_calculations + 1
                        WHERE id = 1
                        """,
                        (points,),
                    )
        return points

    def reconcile_topic_offsets(
        self, topic: str, offsets: dict[int, tuple[int, int]]
    ) -> int:
        removed_count = 0
        removed_points = Decimal(0)
        removed_successes = 0
        removed_failures = 0
        with self.database.connection() as connection:
            partitions = connection.execute(
                "SELECT DISTINCT partition_id FROM event_calculations WHERE topic = %s",
                (topic,),
            ).fetchall()
            for (partition,) in partitions:
                if partition in offsets:
                    beginning, end = offsets[partition]
                    stale_rows = connection.execute(
                        """
                        DELETE FROM event_calculations
                        WHERE topic = %s AND partition_id = %s
                          AND (message_offset < %s OR message_offset >= %s)
                        RETURNING points, error
                        """,
                        (topic, partition, beginning, end),
                    ).fetchall()
                else:
                    stale_rows = connection.execute(
                        """
                        DELETE FROM event_calculations
                        WHERE topic = %s AND partition_id = %s
                        RETURNING points, error
                        """,
                        (topic, partition),
                    ).fetchall()
                removed_count += len(stale_rows)
                for points, error in stale_rows:
                    if points is not None and error is None:
                        removed_points += points
                        removed_successes += 1
                    elif error is not None:
                        removed_failures += 1

            if removed_count:
                connection.execute(
                    """
                    UPDATE event_points_balance
                    SET points = points - %s,
                        successful_calculations = successful_calculations - %s,
                        failed_calculations = failed_calculations - %s
                    WHERE id = 1
                    """,
                    (removed_points, removed_successes, removed_failures),
                )
        return removed_count

    def snapshot(self) -> dict[str, Any]:
        with self.database.connection() as connection:
            total, successes, failures = connection.execute(
                """
                SELECT points, successful_calculations, failed_calculations
                FROM event_points_balance WHERE id = 1
                """
            ).fetchone()
        return {
            "points_balance": str(total),
            "successful_calculations": successes,
            "failed_calculations": failures,
        }


def _event_store(request: Request) -> EventConfigurationStore:
    return request.app.state.event_configuration_store


@router.get("/configure-events", response_class=HTMLResponse)
def configure_events_page() -> str:
    return _CONFIGURE_EVENTS_HTML


@router.get("/configure-events/{topic}", response_class=HTMLResponse)
def configure_topic_events_page(topic: str) -> str:
    return _CONFIGURE_EVENTS_HTML


@router.get("/api/topics/{topic}/events")
def list_topic_events(topic: str, request: Request) -> list[dict[str, Any]]:
    try:
        return _event_store(request).list_events(topic)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/api/topics/{topic}/events", status_code=201)
def create_topic_event(
    topic: str, request: Request, body: EventConfigurationRequest
) -> dict[str, Any]:
    try:
        result = _event_store(request).save_event(
            topic, body.event_name, body.calculation_logic, body.required_arguments
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(status_code=409, detail="An event with that name already exists.") from exc
    if result is None:
        raise RuntimeError("Event configuration was not saved.")
    return result


@router.put("/api/topics/{topic}/events/{event_name}")
def update_topic_event(
    topic: str,
    event_name: str,
    request: Request,
    body: EventConfigurationRequest,
) -> dict[str, Any]:
    try:
        result = _event_store(request).save_event(
            topic,
            body.event_name,
            body.calculation_logic,
            body.required_arguments,
            existing_event_name=event_name,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(status_code=409, detail="An event with that name already exists.") from exc
    if result is None:
        raise HTTPException(status_code=404, detail="Event configuration not found.")
    return result


@router.delete("/api/topics/{topic}/events/{event_name}", status_code=204)
def delete_topic_event(topic: str, event_name: str, request: Request) -> Response:
    try:
        deleted = _event_store(request).delete_event(topic, event_name)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not deleted:
        raise HTTPException(status_code=404, detail="Event configuration not found.")
    return Response(status_code=204)


_CONFIGURE_EVENTS_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light">
  <title>Configure events</title>
  <style>
    :root {
      font-family: "Segoe UI", "Helvetica Neue", sans-serif;
      color: #172d38;
      background: #e9eff1;
      font-synthesis: none;
      text-rendering: optimizeLegibility;
      --ink: #172d38;
      --muted: #647981;
      --paper: #fbfcfa;
      --line: #d3dfe1;
      --signal: #d46b3c;
      --signal-dark: #a64b27;
      --sea: #dce8e7;
    }
    * { box-sizing: border-box; }
    body { margin: 0; min-height: 100vh; }
    button, input, textarea { font: inherit; }
    main { width: min(1120px, calc(100% - 48px)); margin: 0 auto; padding: 46px 0 64px; }
    header { display: flex; justify-content: space-between; align-items: flex-end; gap: 30px; margin-bottom: 30px; }
    h1 { max-width: 600px; margin: 0; font-size: clamp(2.2rem, 5vw, 3.8rem); letter-spacing: -.055em; line-height: 1; }
    header p { max-width: 520px; margin: 13px 0 0; color: var(--muted); line-height: 1.55; }
    .topic-picker { display: flex; gap: 8px; width: min(370px, 42%); }
    .topic-picker input { min-width: 0; flex: 1; }
    input, textarea { width: 100%; padding: 11px 12px; border: 1px solid var(--line); border-radius: 4px; background: var(--paper); color: var(--ink); }
    input:focus-visible, textarea:focus-visible, button:focus-visible { outline: 3px solid #e8a27f; outline-offset: 2px; }
    button { min-height: 42px; padding: 0 15px; border: 0; border-radius: 4px; background: var(--ink); color: white; font-weight: 650; cursor: pointer; }
    button:hover { background: #294552; }
    button:disabled { opacity: .48; cursor: not-allowed; }
    .topic-picker button { background: var(--signal); }
    .topic-picker button:hover, .primary:hover { background: var(--signal-dark); }
    .workspace { display: grid; grid-template-columns: minmax(230px, .7fr) minmax(0, 1.5fr); min-height: 510px; border: 1px solid #cbd9dc; background: var(--paper); }
    .event-rail { padding: 22px 18px; border-right: 1px solid var(--line); background: #f2f6f5; }
    .rail-heading { display: flex; justify-content: space-between; align-items: center; gap: 12px; padding: 0 2px 15px; border-bottom: 1px solid var(--line); }
    h2 { margin: 0; font-size: 1.02rem; letter-spacing: -.015em; }
    .topic-label { margin: 5px 0 0; color: var(--muted); font: 500 .78rem "Cascadia Code", Consolas, monospace; overflow-wrap: anywhere; }
    .add-button { width: 34px; min-height: 34px; padding: 0; background: var(--sea); color: var(--ink); font-size: 1.3rem; line-height: 1; }
    .add-button:hover { background: #c6d9d7; }
    .event-list { display: grid; gap: 5px; margin: 14px 0 0; padding: 0; list-style: none; }
    .event-list button { width: 100%; min-height: 0; padding: 11px 10px; text-align: left; background: transparent; color: var(--ink); font-weight: 600; overflow-wrap: anywhere; }
    .event-list button:hover { background: #e6eeed; }
    .event-list button[aria-current="true"] { border-left: 3px solid var(--signal); border-radius: 0 4px 4px 0; background: #e6eeed; }
    .event-empty { padding: 20px 4px; color: var(--muted); font-size: .88rem; line-height: 1.5; }
    .editor { padding: clamp(22px, 4vw, 38px); }
    .editor-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 20px; margin-bottom: 26px; }
    .editor-head p { margin: 7px 0 0; color: var(--muted); font-size: .88rem; line-height: 1.5; }
    .delete-button { min-height: 36px; border: 1px solid var(--line); background: transparent; color: var(--muted); font-size: .84rem; }
    .delete-button:hover { border-color: #d8a18a; background: #fff6f1; color: var(--signal-dark); }
    .field { margin-top: 21px; }
    .field label { display: block; margin-bottom: 7px; font-size: .9rem; font-weight: 650; }
    .field-help { margin: 6px 0 0; color: var(--muted); font-size: .82rem; line-height: 1.5; }
    textarea { min-height: 155px; resize: vertical; font: 500 .95rem/1.65 "Cascadia Code", Consolas, monospace; tab-size: 2; }
    .formula-note { margin-top: 10px; padding: 12px 14px; border-left: 3px solid var(--signal); background: #f5f1eb; color: #5d554d; font-size: .83rem; line-height: 1.55; }
    .form-actions { display: flex; justify-content: space-between; align-items: center; gap: 16px; margin-top: 24px; padding-top: 19px; border-top: 1px solid var(--line); }
    .status { min-height: 1.4em; margin: 0; color: var(--muted); font-size: .85rem; line-height: 1.4; }
    .status[data-state="error"] { color: #a64b27; }
    .status[data-state="success"] { color: #267466; }
    .primary { min-width: 128px; background: var(--signal); }
    .empty-topic { padding: 35px; border: 1px dashed #b6c8cb; color: var(--muted); line-height: 1.6; }
    @media (max-width: 760px) {
      main { width: min(100% - 28px, 600px); padding-top: 32px; }
      header { align-items: stretch; flex-direction: column; gap: 20px; }
      .topic-picker { width: 100%; }
      .workspace { grid-template-columns: 1fr; }
      .event-rail { border-right: 0; border-bottom: 1px solid var(--line); }
      .event-list { grid-template-columns: repeat(auto-fill, minmax(145px, 1fr)); }
      .editor { min-height: 420px; }
    }
    @media (max-width: 460px) {
      main { width: calc(100% - 24px); padding-top: 26px; }
      .form-actions { align-items: stretch; flex-direction: column; }
      .primary { width: 100%; }
    }
    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after { scroll-behavior: auto !important; }
    }
  </style>
</head>
<body>
  <main>
    <header>
      <div>
        <h1>Configure events</h1>
        <p>Define how messages earn points. A Kafka topic is the event; its formula applies to every message on that topic.</p>
      </div>
      <form id="topic-form" class="topic-picker">
        <input id="topic-input" aria-label="Kafka topic name" placeholder="Kafka topic name" required>
        <button type="submit">Open topic</button>
      </form>
    </header>
    <section id="workspace" class="workspace" aria-label="Event configuration">
      <aside class="event-rail">
        <div class="rail-heading">
          <div>
            <h2>Events</h2>
            <p id="topic-label" class="topic-label">Choose a topic</p>
          </div>
          <button id="add-event" class="add-button" type="button" aria-label="Add event" title="Add event" disabled>+</button>
        </div>
        <p id="event-empty" class="event-empty">Open a Kafka topic to manage its events.</p>
        <ul id="event-list" class="event-list"></ul>
      </aside>
      <form id="event-form" class="editor">
        <div class="editor-head">
          <div>
            <h2 id="editor-title">Choose a topic to begin</h2>
            <p>Set the points formula for messages published to this topic.</p>
          </div>
          <button id="delete-event" class="delete-button" type="button" hidden>Delete event</button>
        </div>
        <div class="field">
          <label for="event-name">Event name / Kafka topic</label>
          <input id="event-name" maxlength="249" readonly required>
          <p class="field-help">The topic selects this event. No event field is needed in the payload.</p>
        </div>
        <div class="field">
          <label for="required-arguments">Required payload fields</label>
          <input id="required-arguments" placeholder="amount, multiplier">
          <p class="field-help">Comma-separated numeric fields that must be present in the payload.</p>
        </div>
        <div class="field">
          <label for="calculation-logic">Points formula</label>
          <textarea id="calculation-logic" spellcheck="false" placeholder="amount * multiplier" required></textarea>
          <div class="formula-note">Use field names above, numbers, parentheses, and arithmetic: <code>+ - * / // % **</code>. This is a safe formula expression, not executable Python.</div>
        </div>
        <div class="form-actions">
          <p id="status" class="status" role="status" aria-live="polite"></p>
          <button id="save-event" class="primary" type="submit" disabled>Save event</button>
        </div>
      </form>
    </section>
  </main>
  <script>
    const topicInput = document.getElementById("topic-input");
    const topicForm = document.getElementById("topic-form");
    const topicLabel = document.getElementById("topic-label");
    const eventList = document.getElementById("event-list");
    const eventEmpty = document.getElementById("event-empty");
    const eventForm = document.getElementById("event-form");
    const eventNameInput = document.getElementById("event-name");
    const argumentsInput = document.getElementById("required-arguments");
    const formulaInput = document.getElementById("calculation-logic");
    const editorTitle = document.getElementById("editor-title");
    const statusMessage = document.getElementById("status");
    const addButton = document.getElementById("add-event");
    const saveButton = document.getElementById("save-event");
    const deleteButton = document.getElementById("delete-event");
    const topic = decodeURIComponent(window.location.pathname.split("/").slice(2).join("/"));
    let activeEvent = null;
    let events = [];

    topicInput.value = topic;
    topicLabel.textContent = topic || "Choose a topic";

    function apiPath() {
      return `/api/topics/${encodeURIComponent(topic)}/events`;
    }

    async function request(url, options) {
      const response = await fetch(url, options);
      if (response.status === 204) return null;
      const body = await response.json();
      if (!response.ok) throw new Error(body.detail || `Request failed (${response.status}).`);
      return body;
    }

    function setStatus(message, state = "") {
      statusMessage.textContent = message;
      statusMessage.dataset.state = state;
    }

    function clearEditor() {
      activeEvent = null;
      eventForm.reset();
      eventNameInput.value = topic;
      editorTitle.textContent = "New event";
      saveButton.textContent = "Create event";
      deleteButton.hidden = true;
      setStatus("");
      formulaInput.focus();
      renderEvents();
    }

    function selectEvent(event) {
      activeEvent = event;
      eventNameInput.value = event.event_name;
      argumentsInput.value = event.required_arguments.join(", ");
      formulaInput.value = event.calculation_logic;
      editorTitle.textContent = event.event_name;
      saveButton.textContent = "Save changes";
      deleteButton.hidden = false;
      setStatus("");
      renderEvents();
    }

    function renderEvents() {
      eventList.replaceChildren();
      eventEmpty.hidden = events.length > 0 || !topic;
      if (!topic) eventEmpty.textContent = "Open a Kafka topic to manage its events.";
      else if (events.length === 0) eventEmpty.textContent = "No events yet. Add one to define its points formula.";
      addButton.disabled = !topic || events.length > 0;
      for (const event of events) {
        const item = document.createElement("li");
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = event.event_name;
        button.setAttribute("aria-current", activeEvent?.event_name === event.event_name ? "true" : "false");
        button.addEventListener("click", () => selectEvent(event));
        item.append(button);
        eventList.append(item);
      }
    }

    async function loadEvents() {
      if (!topic) {
        renderEvents();
        return;
      }
      try {
        events = await request(apiPath());
        renderEvents();
        if (events.length > 0) selectEvent(events[0]);
        else clearEditor();
      } catch (error) {
        setStatus(error.message, "error");
      }
    }

    topicForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const selectedTopic = topicInput.value.trim();
      if (selectedTopic) window.location.assign(`/configure-events/${encodeURIComponent(selectedTopic)}`);
    });

    addButton.disabled = !topic;
    saveButton.disabled = !topic;
    addButton.addEventListener("click", clearEditor);

    eventForm.addEventListener("submit", async (event) => {
      event.preventDefault();
      const argumentsList = argumentsInput.value.split(",").map((value) => value.trim()).filter(Boolean);
      const body = {
        event_name: eventNameInput.value.trim(),
        required_arguments: argumentsList,
        calculation_logic: formulaInput.value.trim()
      };
      saveButton.disabled = true;
      setStatus("Saving event…");
      try {
        const url = activeEvent ? `${apiPath()}/${encodeURIComponent(activeEvent.event_name)}` : apiPath();
        const saved = await request(url, {
          method: activeEvent ? "PUT" : "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body)
        });
        events = await request(apiPath());
        selectEvent(saved);
        setStatus("Event saved.", "success");
      } catch (error) {
        setStatus(error.message, "error");
      } finally {
        saveButton.disabled = !topic;
      }
    });

    deleteButton.addEventListener("click", async () => {
      if (!activeEvent) return;
      deleteButton.disabled = true;
      try {
        await request(`${apiPath()}/${encodeURIComponent(activeEvent.event_name)}`, { method: "DELETE" });
        events = await request(apiPath());
        if (events.length > 0) selectEvent(events[0]);
        else clearEditor();
        setStatus("Event deleted.", "success");
      } catch (error) {
        setStatus(error.message, "error");
      } finally {
        deleteButton.disabled = false;
      }
    });

    loadEvents();
  </script>
</body>
</html>"""


@router.get("/api/balance/event-points")
def get_event_points(request: Request) -> dict[str, Any]:
    return _event_store(request).snapshot()
