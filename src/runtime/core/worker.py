from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from psycopg.types.json import Jsonb

from runtime.config import get_dispatch_topic, get_kafka_bootstrap_servers
from runtime.db import open_connection

TERMINAL_STATUSES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED"})


# --- 1. Contracts & Message Deserialization ---


@dataclass(frozen=True)
class DispatchMessage:
    message_id: str
    task_id: str
    op_type: str
    dispatch_seq: int
    expected_epoch: int
    payload: dict[str, Any]


@dataclass(frozen=True)
class TakeoverResult:
    task_id: str
    message_id: str
    decision: str
    decision_reason: str | None
    claimed_epoch: int | None
    deduplicated: bool


def deserialize_dispatch_message(raw: bytes) -> DispatchMessage:
    data = json.loads(raw.decode("utf-8"))
    return DispatchMessage(
        message_id=data["event_id"],
        task_id=data["task_id"],
        op_type=data["op_type"],
        dispatch_seq=int(data["dispatch_seq"]),
        expected_epoch=int(data["expected_epoch"]),
        payload=data.get("payload", {}),
    )


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


def _next_event_seq(cur: psycopg.Cursor[Any], task_id: str) -> int:
    cur.execute("SELECT COALESCE(MAX(event_seq), 0) + 1 FROM events WHERE task_id = %s", (task_id,))
    return int(cur.fetchone()[0])


# --- 2. T2 Atomic Takeover Transaction ---


def takeover_task(
    conn: psycopg.Connection,
    msg: DispatchMessage,
    *,
    consumer_name: str,
    worker_id: str,
    lease_ttl_seconds: float = 30.0,
    before_t2_commit_hook: Callable[[], None] | None = None,
    after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
) -> TakeoverResult:
    """Execute T2 deduplication and lease/epoch takeover in a single short transaction.

    Locks the target tasks row first (SELECT ... FOR UPDATE) so concurrent deliveries for the
    same task serialize cleanly before reading/writing inbox (with ON CONFLICT DO NOTHING fallback).
    """
    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Lock the task row first to serialize concurrent takeovers for the same task
            cur.execute(
                """
                SELECT
                    status,
                    epoch,
                    dispatch_seq,
                    owner,
                    (lease_expires_at IS NULL OR lease_expires_at <= now()) AS lease_expired
                FROM tasks
                WHERE task_id = %s
                FOR UPDATE
                """,
                (msg.task_id,),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise LookupError(f"Task '{msg.task_id}' not found")

            status, current_epoch, current_dispatch_seq, current_owner, lease_expired = task_row

            # 2. Check Inbox under the task row lock (READ COMMITTED sees committed peer writes)
            cur.execute(
                """
                SELECT decision, decision_reason, claimed_epoch
                FROM inbox
                WHERE consumer_name = %s AND message_id = %s
                """,
                (consumer_name, msg.message_id),
            )
            existing_inbox = cur.fetchone()
            if existing_inbox is not None:
                result = TakeoverResult(
                    task_id=msg.task_id,
                    message_id=msg.message_id,
                    decision=existing_inbox[0],
                    decision_reason=existing_inbox[1],
                    claimed_epoch=existing_inbox[2],
                    deduplicated=True,
                )
            else:
                # 3. Validate takeover preconditions for START / RECOVER
                ignore_reason: str | None = None
                if status in TERMINAL_STATUSES:
                    ignore_reason = f"terminal_status:{status}"
                elif current_dispatch_seq != msg.dispatch_seq:
                    ignore_reason = "dispatch_seq_mismatch"
                elif current_epoch != msg.expected_epoch:
                    ignore_reason = "epoch_mismatch"
                elif msg.op_type == "START":
                    if status != "ACCEPTED" or current_owner is not None:
                        ignore_reason = "invalid_start_state"
                elif msg.op_type == "RECOVER":
                    if status != "RUNNING" or not lease_expired:
                        ignore_reason = "lease_still_active_or_invalid_recover_state"
                else:
                    ignore_reason = f"unsupported_op_type:{msg.op_type}"

                if ignore_reason is None:
                    new_epoch = current_epoch + 1
                    cur.execute(
                        """
                        UPDATE tasks
                        SET status = 'RUNNING',
                            owner = %s,
                            epoch = %s,
                            lease_expires_at = now() + (%s * interval '1 second'),
                            next_check_at = now() + (%s * interval '1 second'),
                            updated_at = now()
                        WHERE task_id = %s
                        """,
                        (worker_id, new_epoch, lease_ttl_seconds, lease_ttl_seconds, msg.task_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO inbox (
                            consumer_name, message_id, task_id, decision, decision_reason, claimed_epoch
                        )
                        VALUES (%s, %s, %s, 'CLAIMED', NULL, %s)
                        ON CONFLICT (consumer_name, message_id) DO NOTHING
                        RETURNING inbox_id
                        """,
                        (consumer_name, msg.message_id, msg.task_id, new_epoch),
                    )
                    seq = _next_event_seq(cur, msg.task_id)
                    cur.execute(
                        """
                        INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                        VALUES (%s, %s, %s, 'TASK_CLAIMED', %s)
                        """,
                        (
                            _new_event_id(),
                            msg.task_id,
                            seq,
                            Jsonb(
                                {
                                    "owner": worker_id,
                                    "epoch": new_epoch,
                                    "op_type": msg.op_type,
                                    "message_id": msg.message_id,
                                }
                            ),
                        ),
                    )
                    result = TakeoverResult(
                        task_id=msg.task_id,
                        message_id=msg.message_id,
                        decision="CLAIMED",
                        decision_reason=None,
                        claimed_epoch=new_epoch,
                        deduplicated=False,
                    )
                else:
                    cur.execute(
                        """
                        INSERT INTO inbox (
                            consumer_name, message_id, task_id, decision, decision_reason, claimed_epoch
                        )
                        VALUES (%s, %s, %s, 'IGNORED', %s, NULL)
                        ON CONFLICT (consumer_name, message_id) DO NOTHING
                        RETURNING inbox_id
                        """,
                        (consumer_name, msg.message_id, msg.task_id, ignore_reason),
                    )
                    result = TakeoverResult(
                        task_id=msg.task_id,
                        message_id=msg.message_id,
                        decision="IGNORED",
                        decision_reason=ignore_reason,
                        claimed_epoch=None,
                        deduplicated=False,
                    )

            if before_t2_commit_hook is not None:
                before_t2_commit_hook()

    if after_t2_commit_hook is not None:
        after_t2_commit_hook(result)

    return result


# --- 3. Lease Renewal & Ownership-Guarded Writes ---


def renew_lease(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    lease_ttl_seconds: float = 30.0,
) -> bool:
    """Extend lease only when caller still owns the active RUNNING lease for this epoch."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE tasks
                SET lease_expires_at = now() + (%s * interval '1 second'),
                    next_check_at = now() + (%s * interval '1 second'),
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING task_id
                """,
                (lease_ttl_seconds, lease_ttl_seconds, task_id, owner, epoch),
            )
            return cur.fetchone() is not None


def record_stage_progress(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    stage_name: str,
    payload: dict[str, Any] | None = None,
) -> bool:
    """Append a stage progress event only if caller still holds a valid lease for this epoch."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id
                FROM tasks
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                FOR UPDATE
                """,
                (task_id, owner, epoch),
            )
            if cur.fetchone() is None:
                return False

            seq = _next_event_seq(cur, task_id)
            cur.execute(
                """
                INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                VALUES (%s, %s, %s, 'STAGE_PROGRESS', %s)
                """,
                (
                    _new_event_id(),
                    task_id,
                    seq,
                    Jsonb(
                        {
                            "owner": owner,
                            "epoch": epoch,
                            "stage": stage_name,
                            "data": payload or {},
                        }
                    ),
                ),
            )
            return True


def complete_task(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    terminal_status: str = "SUCCEEDED",
    payload: dict[str, Any] | None = None,
) -> bool:
    """Transition a RUNNING task to a terminal status only when ownership and lease are valid."""
    if terminal_status not in TERMINAL_STATUSES:
        raise ValueError(f"Unsupported terminal_status: {terminal_status}")

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE tasks
                SET status = %s,
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING task_id
                """,
                (terminal_status, task_id, owner, epoch),
            )
            if cur.fetchone() is None:
                return False

            seq = _next_event_seq(cur, task_id)
            cur.execute(
                """
                INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    _new_event_id(),
                    task_id,
                    seq,
                    f"TASK_{terminal_status}",
                    Jsonb({"owner": owner, "epoch": epoch, "data": payload or {}}),
                ),
            )
            return True


# --- 4. Contiguous Partition Offset Tracker & Kafka Consumer ---


class PartitionOffsetTracker:
    """Tracks per-partition completed offsets and only advances across contiguous ranges."""

    def __init__(self) -> None:
        self._next_expected: dict[TopicPartition, int] = {}
        self._completed: dict[TopicPartition, set[int]] = {}
        self._committable: dict[TopicPartition, int] = {}

    def register(self, tp: TopicPartition, offset: int) -> None:
        if tp not in self._next_expected or offset < self._next_expected[tp]:
            self._next_expected[tp] = offset
        self._completed.setdefault(tp, set())

    def mark_done(self, tp: TopicPartition, offset: int) -> int | None:
        if tp not in self._next_expected:
            self.register(tp, offset)
        completed = self._completed[tp]
        completed.add(offset)

        advanced = False
        nxt = self._next_expected[tp]
        while nxt in completed:
            completed.remove(nxt)
            nxt += 1
            advanced = True

        if advanced:
            self._next_expected[tp] = nxt
            self._committable[tp] = nxt
            return nxt
        return None

    def drain_committable(self) -> dict[TopicPartition, OffsetAndMetadata]:
        offsets = {
            tp: OffsetAndMetadata(offset, "")
            for tp, offset in self._committable.items()
        }
        self._committable.clear()
        return offsets


class WorkerConsumer:
    """Manual-commit Kafka consumer driving T2 takeover and contiguous offset commits."""

    def __init__(
        self,
        *,
        consumer_name: str,
        worker_id: str,
        topic: str | None = None,
        bootstrap_servers: str | None = None,
        lease_ttl_seconds: float = 30.0,
        database_url: str | None = None,
    ) -> None:
        self.consumer_name = consumer_name
        self.worker_id = worker_id
        self.lease_ttl_seconds = lease_ttl_seconds
        self.database_url = database_url
        self.tracker = PartitionOffsetTracker()
        self._consumer = KafkaConsumer(
            topic or get_dispatch_topic(),
            bootstrap_servers=bootstrap_servers or get_kafka_bootstrap_servers(),
            group_id=consumer_name,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

    def poll_once(
        self,
        *,
        timeout_ms: int = 1000,
        max_records: int = 10,
        before_t2_commit_hook: Callable[[], None] | None = None,
        after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
    ) -> list[TakeoverResult]:
        polled = self._consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
        results: list[TakeoverResult] = []

        for tp, records in polled.items():
            for rec in records:
                self.tracker.register(tp, rec.offset)
            for rec in records:
                msg = deserialize_dispatch_message(rec.value)
                with open_connection(self.database_url) as conn:
                    res = takeover_task(
                        conn,
                        msg,
                        consumer_name=self.consumer_name,
                        worker_id=self.worker_id,
                        lease_ttl_seconds=self.lease_ttl_seconds,
                        before_t2_commit_hook=before_t2_commit_hook,
                        after_t2_commit_hook=after_t2_commit_hook,
                    )
                results.append(res)
                self.tracker.mark_done(tp, rec.offset)

        to_commit = self.tracker.drain_committable()
        if to_commit:
            self._consumer.commit(offsets=to_commit)

        return results

    def close(self) -> None:
        self._consumer.close()

    def __enter__(self) -> WorkerConsumer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
