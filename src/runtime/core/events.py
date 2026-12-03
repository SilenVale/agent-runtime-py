from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

TERMINAL_TASK_STATUSES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED"})


# --- 1. Contracts ---


@dataclass(frozen=True)
class TaskEvent:
    event_id: str
    task_id: str
    event_seq: int
    event_type: str
    payload: dict[str, Any]
    created_at: datetime


@dataclass(frozen=True)
class TaskSnapshot:
    task_id: str
    status: str
    epoch: int
    result_ref: str | None
    checkpoint_ref: str | None
    is_terminal: bool


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


# --- 2. Row-Locked Monotonic event_seq Allocation ---


def append_task_event(
    conn: psycopg.Connection,
    *,
    task_id: str,
    event_type: str,
    payload: dict[str, Any] | None = None,
) -> TaskEvent:
    """Lock the parent tasks row (FOR UPDATE), allocate the next event_seq, and insert the event."""
    event_id = _new_event_id()
    body = payload or {}

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT task_id FROM tasks WHERE task_id = %s FOR UPDATE", (task_id,))
            if cur.fetchone() is None:
                raise LookupError(f"Task '{task_id}' not found")

            cur.execute(
                "SELECT COALESCE(MAX(event_seq), 0) + 1 FROM events WHERE task_id = %s",
                (task_id,),
            )
            next_seq = int(cur.fetchone()[0])

            cur.execute(
                """
                INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING event_id, task_id, event_seq, event_type, payload, created_at
                """,
                (event_id, task_id, next_seq, event_type, Jsonb(body)),
            )
            row = cur.fetchone()

    return TaskEvent(
        event_id=row[0],
        task_id=row[1],
        event_seq=int(row[2]),
        event_type=row[3],
        payload=row[4],
        created_at=row[5],
    )


# --- 3. Cursor-Based Event Replay & Task Snapshot Queries ---


def fetch_events_after(
    conn: psycopg.Connection,
    *,
    task_id: str,
    after_seq: int = 0,
    limit: int = 100,
) -> list[TaskEvent]:
    """Fetch committed events strictly after after_seq in ascending event_seq order (cursor pagination)."""
    if after_seq < 0:
        raise ValueError(f"after_seq must be >= 0, got {after_seq}")
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}")

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT event_id, task_id, event_seq, event_type, payload, created_at
            FROM events
            WHERE task_id = %s
              AND event_seq > %s
            ORDER BY event_seq ASC
            LIMIT %s
            """,
            (task_id, after_seq, limit),
        )
        rows = cur.fetchall()

    return [
        TaskEvent(
            event_id=row[0],
            task_id=row[1],
            event_seq=int(row[2]),
            event_type=row[3],
            payload=row[4],
            created_at=row[5],
        )
        for row in rows
    ]


def get_task_snapshot(conn: psycopg.Connection, *, task_id: str) -> TaskSnapshot | None:
    """Read current persisted task state and terminal flag for SSE completion / 404 checks."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT task_id, status, epoch, result_ref, checkpoint_ref
            FROM tasks
            WHERE task_id = %s
            """,
            (task_id,),
        )
        row = cur.fetchone()

    if row is None:
        return None
    status = str(row[1])
    return TaskSnapshot(
        task_id=row[0],
        status=status,
        epoch=int(row[2]),
        result_ref=row[3],
        checkpoint_ref=row[4],
        is_terminal=status in TERMINAL_TASK_STATUSES,
    )
