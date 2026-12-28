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
    final_result_ref: str | None
    valid_snapshot_id: str | None
    last_event_seq: int
    is_terminal: bool

    @property
    def result_ref(self) -> str | None:
        return self.final_result_ref

    @property
    def checkpoint_ref(self) -> str | None:
        return self.valid_snapshot_id


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


# --- 2. Row-Locked Monotonic event_seq Allocation via task.last_event_seq ---


def append_task_event(
    conn: psycopg.Connection,
    *,
    task_id: str,
    event_type: str,
    payload: dict[str, Any] | None = None,
    node_execution_id: str | None = None,
    operation_id: str | None = None,
) -> TaskEvent:
    """Lock the parent task row, atomically increment task.last_event_seq, and insert into event."""
    event_id = _new_event_id()
    body = payload or {}

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING tenant_id, last_event_seq
                """,
                (task_id,),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise LookupError(f"Task '{task_id}' not found")
            tenant_id, next_seq = str(task_row[0]), int(task_row[1])

            cur.execute(
                """
                INSERT INTO event (
                    tenant_id, task_id, event_seq, event_id, type, payload,
                    node_execution_id, operation_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING event_id, task_id, event_seq, type, payload, created_at
                """,
                (
                    tenant_id,
                    task_id,
                    next_seq,
                    event_id,
                    event_type,
                    Jsonb(body),
                    node_execution_id,
                    operation_id,
                ),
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
            SELECT event_id, task_id, event_seq, type, payload, created_at
            FROM event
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
            SELECT task_id, status, epoch, final_result_ref, valid_snapshot_id, last_event_seq
            FROM task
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
        final_result_ref=row[3],
        valid_snapshot_id=row[4],
        last_event_seq=int(row[5]),
        is_terminal=status in TERMINAL_TASK_STATUSES,
    )
