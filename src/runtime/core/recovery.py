from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.types.json import Jsonb


# --- 1. Contracts ---


@dataclass(frozen=True)
class RecoveryScheduled:
    task_id: str
    message_id: str
    dispatch_seq: int
    expected_epoch: int


def _new_message_id() -> str:
    return f"msg_{uuid.uuid4().hex[:16]}"


def _enqueue_recovery(
    cur: psycopg.Cursor[Any],
    *,
    task_id: str,
    current_epoch: int,
    current_dispatch_seq: int,
    retry_interval_seconds: float,
) -> RecoveryScheduled:
    new_dispatch_seq = current_dispatch_seq + 1
    message_id = _new_message_id()

    cur.execute(
        """
        UPDATE tasks
        SET dispatch_seq = %s,
            next_check_at = now() + (%s * interval '1 second'),
            updated_at = now()
        WHERE task_id = %s
        """,
        (new_dispatch_seq, retry_interval_seconds, task_id),
    )
    cur.execute(
        """
        INSERT INTO outbox (
            message_id, task_id, op_type, dispatch_seq, expected_epoch, payload, status
        )
        VALUES (%s, %s, 'RECOVER', %s, %s, %s, 'PENDING')
        """,
        (
            message_id,
            task_id,
            new_dispatch_seq,
            current_epoch,
            Jsonb({"task_id": task_id, "reason": "lease_expired"}),
        ),
    )
    return RecoveryScheduled(
        task_id=task_id,
        message_id=message_id,
        dispatch_seq=new_dispatch_seq,
        expected_epoch=current_epoch,
    )


# --- 2. Targeted Task Recovery ---


def schedule_recovery_for_task(
    conn: psycopg.Connection,
    *,
    task_id: str,
    retry_interval_seconds: float = 15.0,
) -> RecoveryScheduled | None:
    """Lock a single task row, re-verify RUNNING + expired lease, advance dispatch_seq, and write RECOVER outbox."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT epoch, dispatch_seq
                FROM tasks
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND lease_expires_at <= now()
                FOR UPDATE
                """,
                (task_id,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            current_epoch, current_dispatch_seq = int(row[0]), int(row[1])
            return _enqueue_recovery(
                cur,
                task_id=task_id,
                current_epoch=current_epoch,
                current_dispatch_seq=current_dispatch_seq,
                retry_interval_seconds=retry_interval_seconds,
            )


# --- 3. Batch Expired-Lease Scanner ---


def scan_and_schedule_recovery_once(
    conn: psycopg.Connection,
    *,
    batch_size: int = 20,
    retry_interval_seconds: float = 15.0,
) -> list[RecoveryScheduled]:
    """Scan due RUNNING tasks with expired leases using FOR UPDATE SKIP LOCKED and enqueue RECOVER outbox rows."""
    scheduled: list[RecoveryScheduled] = []
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id, epoch, dispatch_seq
                FROM tasks
                WHERE status = 'RUNNING'
                  AND next_check_at <= now()
                  AND lease_expires_at <= now()
                ORDER BY next_check_at, task_id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (batch_size,),
            )
            rows = cur.fetchall()
            for task_id, current_epoch, current_dispatch_seq in rows:
                scheduled.append(
                    _enqueue_recovery(
                        cur,
                        task_id=task_id,
                        current_epoch=int(current_epoch),
                        current_dispatch_seq=int(current_dispatch_seq),
                        retry_interval_seconds=retry_interval_seconds,
                    )
                )
    return scheduled
