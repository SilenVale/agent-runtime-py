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

    @property
    def kind(self) -> str:
        return self.op_type


@dataclass(frozen=True)
class TakeoverResult:
    task_id: str
    message_id: str
    decision: str  # CLAIMED | IGNORED | DEFERRED
    decision_reason: str | None
    claimed_epoch: int | None
    deduplicated: bool

    @property
    def outcome(self) -> str:
        return self.decision

    @property
    def acquired_epoch(self) -> int | None:
        return self.claimed_epoch


def deserialize_dispatch_message(raw: bytes) -> DispatchMessage:
    data = json.loads(raw.decode("utf-8"))
    return DispatchMessage(
        message_id=data["event_id"],
        task_id=data["task_id"],
        op_type=data.get("kind") or data["op_type"],
        dispatch_seq=int(data["dispatch_seq"]),
        expected_epoch=int(data["expected_epoch"]),
        payload=data.get("payload", {}),
    )


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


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

    Locks the target task row first (SELECT ... FOR UPDATE) so concurrent deliveries for the
    same task serialize cleanly before reading/writing inbox (with ON CONFLICT DO NOTHING fallback).
    """
    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Lock the task row first to serialize concurrent takeovers for the same task
            cur.execute(
                """
                SELECT
                    tenant_id,
                    status,
                    epoch,
                    dispatch_seq,
                    owner,
                    recovery_paused,
                    execution_batch_id,
                    (lease_expires_at IS NULL OR lease_expires_at <= now()) AS lease_expired
                FROM task
                WHERE task_id = %s
                FOR UPDATE
                """,
                (msg.task_id,),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise LookupError(f"Task '{msg.task_id}' not found")

            (
                tenant_id,
                status,
                current_epoch,
                current_dispatch_seq,
                current_owner,
                recovery_paused,
                execution_batch_id,
                lease_expired,
            ) = task_row

            # 2. Check inbox under the task row lock (READ COMMITTED sees committed peer writes)
            cur.execute(
                """
                SELECT outcome, outcome_reason, acquired_epoch
                FROM inbox
                WHERE consumer_key = %s AND message_id = %s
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
                if recovery_paused:
                    ignore_reason = "recovery_paused"
                elif status in TERMINAL_STATUSES:
                    ignore_reason = f"terminal_status:{status}"
                elif current_dispatch_seq != msg.dispatch_seq:
                    ignore_reason = "dispatch_seq_mismatch"
                elif current_epoch != msg.expected_epoch:
                    ignore_reason = "epoch_mismatch"
                elif msg.op_type == "START":
                    if status != "ACCEPTED" or current_owner is not None:
                        ignore_reason = "invalid_start_state"
                elif msg.op_type == "RECOVER":
                    if status not in {"RUNNING", "RECONCILING"} or not lease_expired:
                        ignore_reason = "lease_still_active_or_invalid_recover_state"
                else:
                    ignore_reason = f"unsupported_op_type:{msg.op_type}"

                if ignore_reason is None:
                    new_epoch = int(current_epoch) + 1
                    next_status = "RECONCILING" if status == "RECONCILING" else "RUNNING"
                    execution_entry = {
                        "type": msg.op_type,
                        "execution_batch_id": execution_batch_id,
                        "epoch": new_epoch,
                        "message_id": msg.message_id,
                        "dispatch_seq": msg.dispatch_seq,
                    }
                    cur.execute(
                        """
                        UPDATE task
                        SET status = %s,
                            owner = %s,
                            epoch = %s,
                            lease_expires_at = now() + (%s * interval '1 second'),
                            next_check_at = now() + (%s * interval '1 second'),
                            execution_entry = %s,
                            last_event_seq = last_event_seq + 1,
                            updated_at = now()
                        WHERE tenant_id = %s AND task_id = %s
                        RETURNING last_event_seq
                        """,
                        (
                            next_status,
                            worker_id,
                            new_epoch,
                            lease_ttl_seconds,
                            lease_ttl_seconds,
                            Jsonb(execution_entry),
                            tenant_id,
                            msg.task_id,
                        ),
                    )
                    next_seq = int(cur.fetchone()[0])

                    cur.execute(
                        """
                        INSERT INTO inbox (
                            consumer_key, message_id, tenant_id, task_id, dispatch_seq,
                            outcome, outcome_reason, acquired_epoch
                        )
                        VALUES (%s, %s, %s, %s, %s, 'CLAIMED', NULL, %s)
                        ON CONFLICT (consumer_key, message_id) DO NOTHING
                        """,
                        (
                            consumer_name,
                            msg.message_id,
                            tenant_id,
                            msg.task_id,
                            msg.dispatch_seq,
                            new_epoch,
                        ),
                    )
                    cur.execute(
                        """
                        INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                        VALUES (%s, %s, %s, %s, 'TASK_CLAIMED', %s)
                        """,
                        (
                            tenant_id,
                            msg.task_id,
                            next_seq,
                            _new_event_id(),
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
                            consumer_key, message_id, tenant_id, task_id, dispatch_seq,
                            outcome, outcome_reason, acquired_epoch
                        )
                        VALUES (%s, %s, %s, %s, %s, 'IGNORED', %s, NULL)
                        ON CONFLICT (consumer_key, message_id) DO NOTHING
                        """,
                        (
                            consumer_name,
                            msg.message_id,
                            tenant_id,
                            msg.task_id,
                            msg.dispatch_seq,
                            ignore_reason,
                        ),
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
                UPDATE task
                SET lease_expires_at = now() + (%s * interval '1 second'),
                    next_check_at = now() + (%s * interval '1 second'),
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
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
    """Append a stage progress event while atomically incrementing task.last_event_seq."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING tenant_id, last_event_seq
                """,
                (task_id, owner, epoch),
            )
            row = cur.fetchone()
            if row is None:
                return False
            tenant_id, next_seq = str(row[0]), int(row[1])

            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                VALUES (%s, %s, %s, %s, 'STAGE_PROGRESS', %s)
                """,
                (
                    tenant_id,
                    task_id,
                    next_seq,
                    _new_event_id(),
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
    terminal_reason: str | None = None,
) -> bool:
    """Transition a RUNNING task to a terminal status and advance task.last_event_seq atomically."""
    if terminal_status not in TERMINAL_STATUSES:
        raise ValueError(f"Unsupported terminal_status: {terminal_status}")

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET status = %s,
                    terminal_reason = COALESCE(%s, terminal_reason),
                    last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING tenant_id, last_event_seq
                """,
                (terminal_status, terminal_reason, task_id, owner, epoch),
            )
            row = cur.fetchone()
            if row is None:
                return False
            tenant_id, next_seq = str(row[0]), int(row[1])

            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    tenant_id,
                    task_id,
                    next_seq,
                    _new_event_id(),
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


# --- 5. Purchase Workflow Execution Adapter ---


@dataclass(frozen=True)
class PurchaseExecutionResult:
    task_id: str
    owner: str
    epoch: int
    thread_id: str
    task_status: str  # SUCCEEDED | RECONCILING | PAUSED
    operation_id: str | None
    order_no: str | None
    checkpoint_ref: str | None
    resumed_from_bundle: bool


def execute_purchase_task(
    *,
    task_id: str,
    owner: str,
    epoch: int,
    business_client: Any,
    database_url: str | None = None,
    interrupt_before: list[str] | None = None,
    initial_order_status: str = "SUBMITTED",
    drop_response_after_commit: bool = False,
    skip_publish_bundle: bool = False,
) -> PurchaseExecutionResult:
    """Drive the fixed-version purchase graph under a claimed (owner, epoch) lease.

    Imports the published task.valid_snapshot_id bundle into this epoch's isolated thread when present,
    runs T3-T5 inside the purchase node, publishes a new immutable recovery_snapshot (T6), and converges
    the task to SUCCEEDED when the business operation is confirmed.
    """
    from runtime.core.ledger import ACTIVE_LEDGER_TASK_STATUSES, OwnershipLostError
    from runtime.purchase.graph import (
        build_purchase_graph,
        build_recovery_bundle,
        epoch_thread_id,
        import_bundle_to_epoch_thread,
        load_checkpoint_bundle,
        open_checkpointer,
        publish_checkpoint_bundle,
    )

    with open_connection(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, workflow_version, payload, valid_snapshot_id
                FROM task
                WHERE task_id = %s
                  AND status = ANY(%s)
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                """,
                (task_id, list(ACTIVE_LEDGER_TASK_STATUSES), owner, epoch),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise OwnershipLostError(
                    f"Cannot execute task={task_id}: ownership/lease invalid for owner={owner}, epoch={epoch}"
                )
            _, workflow_version, task_payload, existing_snapshot_id = task_row

    thread_id = epoch_thread_id(task_id, epoch)
    config = {"configurable": {"thread_id": thread_id}}
    resumed_from_bundle = False

    with open_checkpointer(database_url) as checkpointer:
        graph = build_purchase_graph(
            checkpointer=checkpointer,
            business_client=business_client,
            database_url=database_url,
            initial_order_status=initial_order_status,
            drop_response_after_commit=drop_response_after_commit,
            interrupt_before=interrupt_before,
        )

        initial_state = {
            "task_id": task_id,
            "owner": owner,
            "epoch": epoch,
            "sku": task_payload["sku"],
            "qty": int(task_payload["qty"]),
        }

        if existing_snapshot_id:
            with open_connection(database_url) as conn:
                bundle = load_checkpoint_bundle(
                    conn,
                    bundle_id=existing_snapshot_id,
                    expected_task_id=task_id,
                    expected_graph_version=workflow_version,
                )
            next_in_bundle = list(bundle.state_snapshot.get("next_nodes", []))
            if next_in_bundle:
                import_bundle_to_epoch_thread(
                    graph=graph,
                    bundle=bundle,
                    new_owner=owner,
                    new_epoch=epoch,
                )
                resumed_from_bundle = True
                graph.invoke(None, config=config)
            else:
                graph.invoke(initial_state, config=config)
        else:
            graph.invoke(initial_state, config=config)

        snapshot = graph.get_state(config)
        values = dict(snapshot.values or {})
        next_nodes = list(snapshot.next or [])

        published_ref = existing_snapshot_id
        if not skip_publish_bundle:
            new_bundle = build_recovery_bundle(graph=graph, task_id=task_id, epoch=epoch)
            with open_connection(database_url) as conn:
                ok_pub = publish_checkpoint_bundle(conn, bundle=new_bundle, owner=owner, epoch=epoch)
            if not ok_pub:
                raise OwnershipLostError(
                    f"Failed to publish recovery snapshot for task={task_id}, owner={owner}, epoch={epoch}"
                )
            published_ref = new_bundle.snapshot_id

    op_status = values.get("op_status")
    order_no = values.get("order_no")
    operation_id = values.get("operation_id")

    if not next_nodes and op_status == "SUCCEEDED":
        with open_connection(database_url) as conn:
            ok_done = complete_task(
                conn,
                task_id=task_id,
                owner=owner,
                epoch=epoch,
                terminal_status="SUCCEEDED",
                payload={"order_no": order_no, "operation_id": operation_id},
            )
        if not ok_done:
            raise OwnershipLostError(
                f"Failed to complete task={task_id} for owner={owner}, epoch={epoch}"
            )
        final_status = "SUCCEEDED"
    elif op_status == "RECONCILING":
        final_status = "RECONCILING"
    else:
        final_status = "PAUSED"

    return PurchaseExecutionResult(
        task_id=task_id,
        owner=owner,
        epoch=epoch,
        thread_id=thread_id,
        task_status=final_status,
        operation_id=operation_id,
        order_no=order_no,
        checkpoint_ref=published_ref,
        resumed_from_bundle=resumed_from_bundle,
    )
