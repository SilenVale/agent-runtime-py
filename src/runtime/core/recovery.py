from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from runtime.config import get_dispatch_topic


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
    tenant_id: str,
    task_id: str,
    current_epoch: int,
    current_dispatch_seq: int,
    execution_batch_id: str,
    retry_interval_seconds: float,
) -> RecoveryScheduled:
    new_dispatch_seq = current_dispatch_seq + 1
    message_id = _new_message_id()
    dispatch_topic = get_dispatch_topic()

    cur.execute(
        """
        UPDATE task
        SET dispatch_seq = %s,
            next_check_at = now() + (%s * interval '1 second'),
            updated_at = now()
        WHERE tenant_id = %s AND task_id = %s
        """,
        (new_dispatch_seq, retry_interval_seconds, tenant_id, task_id),
    )
    cur.execute(
        """
        INSERT INTO outbox (
            message_id, tenant_id, task_id, kind, topic, partition_key,
            dispatch_seq, expected_epoch, execution_batch_id, payload, status
        )
        VALUES (%s, %s, %s, 'RECOVER', %s, %s, %s, %s, %s, %s, 'PENDING')
        """,
        (
            message_id,
            tenant_id,
            task_id,
            dispatch_topic,
            task_id,
            new_dispatch_seq,
            current_epoch,
            execution_batch_id,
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
                SELECT tenant_id, epoch, dispatch_seq, execution_batch_id
                FROM task
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND lease_expires_at <= now()
                FOR UPDATE
                """,
                (task_id,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            tenant_id, current_epoch, current_dispatch_seq, execution_batch_id = (
                str(row[0]),
                int(row[1]),
                int(row[2]),
                str(row[3]),
            )
            return _enqueue_recovery(
                cur,
                tenant_id=tenant_id,
                task_id=task_id,
                current_epoch=current_epoch,
                current_dispatch_seq=current_dispatch_seq,
                execution_batch_id=execution_batch_id,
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
                SELECT tenant_id, task_id, epoch, dispatch_seq, execution_batch_id
                FROM task
                WHERE status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND next_check_at <= now()
                  AND lease_expires_at <= now()
                ORDER BY next_check_at, task_id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (batch_size,),
            )
            rows = cur.fetchall()
            for tenant_id, task_id, current_epoch, current_dispatch_seq, execution_batch_id in rows:
                scheduled.append(
                    _enqueue_recovery(
                        cur,
                        tenant_id=str(tenant_id),
                        task_id=str(task_id),
                        current_epoch=int(current_epoch),
                        current_dispatch_seq=int(current_dispatch_seq),
                        execution_batch_id=str(execution_batch_id),
                        retry_interval_seconds=retry_interval_seconds,
                    )
                )
    return scheduled
