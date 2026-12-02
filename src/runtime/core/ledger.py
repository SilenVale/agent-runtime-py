from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg
from psycopg.types.json import Jsonb

from runtime.db import open_connection

ACTIVE_LEDGER_TASK_STATUSES = frozenset({"RUNNING", "RECONCILING"})


# --- 1. Contracts, Exceptions & Deterministic IDs ---


class OwnershipLostError(Exception):
    """Raised when a Worker no longer holds a valid lease for (task_id, owner, epoch)."""


class OperationParamsConflictError(Exception):
    """Raised when reusing an existing (task_id, action_key) operation with mismatched params_hash."""


@dataclass(frozen=True)
class OperationRecord:
    operation_id: str
    task_id: str
    action_key: str
    params_hash: str
    request_payload: dict[str, Any]
    status: str
    external_ref: str | None
    result_payload: dict[str, Any] | None
    last_epoch: int
    existed: bool


@dataclass(frozen=True)
class StageRecord:
    task_id: str
    stage_key: str
    status: str
    operation_id: str | None
    output_payload: dict[str, Any]
    confirmed_epoch: int


class ExternalBusinessResult(Protocol):
    @property
    def order_no(self) -> str: ...
    @property
    def status(self) -> str: ...
    @property
    def payload(self) -> dict[str, Any]: ...


class ExternalBusinessClient(Protocol):
    def create_purchase_request(
        self,
        *,
        operation_id: str,
        payload: dict[str, Any],
        initial_status: str = "SUBMITTED",
        drop_response_after_commit: bool = False,
    ) -> ExternalBusinessResult: ...

    def query_by_operation_id(self, operation_id: str) -> ExternalBusinessResult | None: ...


@dataclass(frozen=True)
class OperationExecutionOutcome:
    operation_id: str
    status: str  # SUCCEEDED | RECONCILING
    external_ref: str | None
    result_payload: dict[str, Any] | None
    reused_confirmed: bool
    reconciled_from_external: bool


def derive_operation_id(task_id: str, action_key: str) -> str:
    """Derive a stable operation_id from logical action location (independent of payload hash)."""
    digest = hashlib.sha256(f"{task_id}:{action_key}".encode("utf-8")).hexdigest()[:16]
    return f"op_{digest}"


def compute_params_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


def _next_event_seq(cur: psycopg.Cursor[Any], task_id: str) -> int:
    cur.execute("SELECT COALESCE(MAX(event_seq), 0) + 1 FROM events WHERE task_id = %s", (task_id,))
    return int(cur.fetchone()[0])


def _lock_and_verify_ownership(
    cur: psycopg.Cursor[Any],
    *,
    task_id: str,
    owner: str,
    epoch: int,
) -> str | None:
    cur.execute(
        """
        SELECT status
        FROM tasks
        WHERE task_id = %s
          AND status = ANY(%s)
          AND owner = %s
          AND epoch = %s
          AND lease_expires_at > now()
        FOR UPDATE
        """,
        (task_id, list(ACTIVE_LEDGER_TASK_STATUSES), owner, epoch),
    )
    row = cur.fetchone()
    return str(row[0]) if row is not None else None


# --- 2. T3 Action Intent & Stage Lookup ---


def get_confirmed_stage(
    conn: psycopg.Connection,
    *,
    task_id: str,
    stage_key: str,
) -> StageRecord | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT task_id, stage_key, status, operation_id, output_payload, confirmed_epoch
            FROM stages
            WHERE task_id = %s AND stage_key = %s AND status = 'CONFIRMED'
            """,
            (task_id, stage_key),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return StageRecord(
            task_id=row[0],
            stage_key=row[1],
            status=row[2],
            operation_id=row[3],
            output_payload=row[4],
            confirmed_epoch=int(row[5]),
        )


def record_operation_intent(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    action_key: str,
    request_payload: dict[str, Any],
) -> OperationRecord:
    """T3: Persist stable operation_id and params_hash before calling any external business system.

    If (task_id, action_key) already exists, verifies params_hash matches and reuses the existing row.
    """
    operation_id = derive_operation_id(task_id, action_key)
    params_hash = compute_params_hash(request_payload)

    with conn.transaction():
        with conn.cursor() as cur:
            if _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch) is None:
                raise OwnershipLostError(
                    f"Ownership check failed in T3 for task={task_id}, owner={owner}, epoch={epoch}"
                )

            cur.execute(
                """
                INSERT INTO operations (
                    operation_id, task_id, action_key, params_hash, request_payload, status, last_epoch
                )
                VALUES (%s, %s, %s, %s, %s, 'PENDING', %s)
                ON CONFLICT (task_id, action_key) DO NOTHING
                RETURNING
                    operation_id, task_id, action_key, params_hash, request_payload,
                    status, external_ref, result_payload, last_epoch
                """,
                (operation_id, task_id, action_key, params_hash, Jsonb(request_payload), epoch),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                return OperationRecord(
                    operation_id=inserted[0],
                    task_id=inserted[1],
                    action_key=inserted[2],
                    params_hash=inserted[3],
                    request_payload=inserted[4],
                    status=inserted[5],
                    external_ref=inserted[6],
                    result_payload=inserted[7],
                    last_epoch=int(inserted[8]),
                    existed=False,
                )

            cur.execute(
                """
                SELECT
                    operation_id, task_id, action_key, params_hash, request_payload,
                    status, external_ref, result_payload, last_epoch
                FROM operations
                WHERE task_id = %s AND action_key = %s
                """,
                (task_id, action_key),
            )
            existing = cur.fetchone()
            if existing is None:
                raise RuntimeError(f"Conflict occurred but operation missing for ({task_id}, {action_key})")
            if existing[3] != params_hash:
                raise OperationParamsConflictError(
                    f"Existing operation '{existing[0]}' for ({task_id}, {action_key}) has mismatched params_hash"
                )
            return OperationRecord(
                operation_id=existing[0],
                task_id=existing[1],
                action_key=existing[2],
                params_hash=existing[3],
                request_payload=existing[4],
                status=existing[5],
                external_ref=existing[6],
                result_payload=existing[7],
                last_epoch=int(existing[8]),
                existed=True,
            )


# --- 3. T5 Ownership-Guarded Confirmation & Reconciling State ---


def mark_operation_reconciling(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    operation_id: str,
    external_ref: str | None = None,
    reason: str = "external_result_pending",
) -> bool:
    """Mark both operation and task as RECONCILING under valid ownership."""
    with conn.transaction():
        with conn.cursor() as cur:
            if _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch) is None:
                return False

            cur.execute(
                """
                UPDATE operations
                SET status = 'RECONCILING',
                    external_ref = COALESCE(%s, external_ref),
                    last_epoch = %s,
                    updated_at = now()
                WHERE operation_id = %s AND task_id = %s
                """,
                (external_ref, epoch, operation_id, task_id),
            )
            cur.execute(
                """
                UPDATE tasks
                SET status = 'RECONCILING',
                    updated_at = now()
                WHERE task_id = %s
                """,
                (task_id,),
            )
            seq = _next_event_seq(cur, task_id)
            cur.execute(
                """
                INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                VALUES (%s, %s, %s, 'OPERATION_RECONCILING', %s)
                """,
                (
                    _new_event_id(),
                    task_id,
                    seq,
                    Jsonb(
                        {
                            "owner": owner,
                            "epoch": epoch,
                            "operation_id": operation_id,
                            "external_ref": external_ref,
                            "reason": reason,
                        }
                    ),
                ),
            )
            return True


def confirm_operation_and_stage(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    operation_id: str,
    stage_key: str,
    external_ref: str,
    result_payload: dict[str, Any],
) -> bool:
    """T5: Atomically record confirmed business outcome across operations, stages, tasks, and events."""
    with conn.transaction():
        with conn.cursor() as cur:
            if _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch) is None:
                return False

            cur.execute(
                """
                UPDATE operations
                SET status = 'SUCCEEDED',
                    external_ref = %s,
                    result_payload = %s,
                    last_epoch = %s,
                    updated_at = now()
                WHERE operation_id = %s AND task_id = %s
                """,
                (external_ref, Jsonb(result_payload), epoch, operation_id, task_id),
            )
            cur.execute(
                """
                INSERT INTO stages (
                    task_id, stage_key, status, operation_id, output_payload, confirmed_epoch
                )
                VALUES (%s, %s, 'CONFIRMED', %s, %s, %s)
                ON CONFLICT (task_id, stage_key) DO UPDATE
                SET status = 'CONFIRMED',
                    operation_id = EXCLUDED.operation_id,
                    output_payload = EXCLUDED.output_payload,
                    confirmed_epoch = EXCLUDED.confirmed_epoch,
                    updated_at = now()
                """,
                (task_id, stage_key, operation_id, Jsonb(result_payload), epoch),
            )
            cur.execute(
                """
                UPDATE tasks
                SET status = 'RUNNING',
                    result_ref = %s,
                    updated_at = now()
                WHERE task_id = %s
                """,
                (external_ref, task_id),
            )
            seq = _next_event_seq(cur, task_id)
            cur.execute(
                """
                INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                VALUES (%s, %s, %s, 'OPERATION_CONFIRMED', %s)
                """,
                (
                    _new_event_id(),
                    task_id,
                    seq,
                    Jsonb(
                        {
                            "owner": owner,
                            "epoch": epoch,
                            "operation_id": operation_id,
                            "stage_key": stage_key,
                            "external_ref": external_ref,
                        }
                    ),
                ),
            )
            return True


# --- 4. Idempotent Operation & Reconciliation Orchestrator ---


def execute_idempotent_operation(
    *,
    task_id: str,
    owner: str,
    epoch: int,
    action_key: str,
    stage_key: str,
    request_payload: dict[str, Any],
    business_client: ExternalBusinessClient,
    database_url: str | None = None,
    initial_status: str = "SUBMITTED",
    drop_response_after_commit: bool = False,
) -> OperationExecutionOutcome:
    """Run T3 -> (reconcile or T4) -> T5 without ever issuing duplicate business side effects."""
    # Step 1: T3 intent persistence or reuse (also checks ownership & params_hash)
    with open_connection(database_url) as conn:
        op = record_operation_intent(
            conn,
            task_id=task_id,
            owner=owner,
            epoch=epoch,
            action_key=action_key,
            request_payload=request_payload,
        )

    # Already confirmed in ledger -> reuse without touching external system
    if op.status == "SUCCEEDED" and op.external_ref is not None:
        return OperationExecutionOutcome(
            operation_id=op.operation_id,
            status="SUCCEEDED",
            external_ref=op.external_ref,
            result_payload=op.result_payload,
            reused_confirmed=True,
            reconciled_from_external=False,
        )

    # Step 2: If an unconfirmed intent already existed, query external system first before retrying T4
    reconciled = False
    ext_res: ExternalBusinessResult | None = None
    if op.existed:
        ext_res = business_client.query_by_operation_id(op.operation_id)
        if ext_res is not None:
            reconciled = True

    # Step 3: Only call T4 if no external side effect was found
    if ext_res is None:
        ext_res = business_client.create_purchase_request(
            operation_id=op.operation_id,
            payload=request_payload,
            initial_status=initial_status,
            drop_response_after_commit=drop_response_after_commit,
        )

    # Step 4: Branch on authoritative business status (SUBMITTED -> T5 confirm; ACCEPTED -> RECONCILING)
    if ext_res.status == "SUBMITTED":
        result_payload = {
            "order_no": ext_res.order_no,
            "operation_id": op.operation_id,
            "status": ext_res.status,
            "payload": ext_res.payload,
        }
        with open_connection(database_url) as conn:
            ok = confirm_operation_and_stage(
                conn,
                task_id=task_id,
                owner=owner,
                epoch=epoch,
                operation_id=op.operation_id,
                stage_key=stage_key,
                external_ref=ext_res.order_no,
                result_payload=result_payload,
            )
        if not ok:
            raise OwnershipLostError(
                f"Ownership check failed in T5 for task={task_id}, owner={owner}, epoch={epoch}"
            )
        return OperationExecutionOutcome(
            operation_id=op.operation_id,
            status="SUCCEEDED",
            external_ref=ext_res.order_no,
            result_payload=result_payload,
            reused_confirmed=False,
            reconciled_from_external=reconciled,
        )

    if ext_res.status == "ACCEPTED":
        with open_connection(database_url) as conn:
            ok = mark_operation_reconciling(
                conn,
                task_id=task_id,
                owner=owner,
                epoch=epoch,
                operation_id=op.operation_id,
                external_ref=ext_res.order_no,
                reason="purchase_accepted_202",
            )
        if not ok:
            raise OwnershipLostError(
                f"Ownership check failed marking RECONCILING for task={task_id}, owner={owner}, epoch={epoch}"
            )
        return OperationExecutionOutcome(
            operation_id=op.operation_id,
            status="RECONCILING",
            external_ref=ext_res.order_no,
            result_payload=None,
            reused_confirmed=False,
            reconciled_from_external=reconciled,
        )

    raise RuntimeError(f"External purchase operation {op.operation_id} ended in status={ext_res.status}")
