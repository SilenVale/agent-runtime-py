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
    """Raised when reusing an existing (task_id, action_slot) operation with mismatched params_digest."""


@dataclass(frozen=True)
class OperationRecord:
    operation_id: str
    tenant_id: str
    task_id: str
    node_execution_id: str
    action_slot: str
    params_digest: str
    request_payload: dict[str, Any]
    status: str  # PLANNED | DISPATCHING | ACCEPTED | SUCCEEDED | FAILED | UNKNOWN
    receipt_ref: str | None
    result_ref: str | None
    result_payload: dict[str, Any] | None
    last_epoch: int
    existed: bool

    @property
    def action_key(self) -> str:
        return self.action_slot

    @property
    def params_hash(self) -> str:
        return self.params_digest

    @property
    def external_ref(self) -> str | None:
        return self.result_ref or self.receipt_ref


@dataclass(frozen=True)
class StageRecord:
    tenant_id: str
    task_id: str
    node_execution_id: str
    node_key: str
    status: str
    stage_revision: int
    output_ref: str | None
    output_payload: dict[str, Any]
    last_committed_epoch: int

    @property
    def stage_key(self) -> str:
        return self.node_key

    @property
    def confirmed_epoch(self) -> int:
        return self.last_committed_epoch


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


def derive_node_execution_id(
    task_id: str,
    node_key: str,
    *,
    branch_key: str = "main",
    iteration_no: int = 0,
) -> str:
    digest = hashlib.sha256(
        f"{task_id}:{node_key}:{branch_key}:{iteration_no}".encode("utf-8")
    ).hexdigest()[:16]
    return f"nex_{digest}"


def derive_operation_id(task_id: str, action_key: str) -> str:
    """Derive a stable operation_id from logical action location (independent of payload hash)."""
    digest = hashlib.sha256(f"{task_id}:{action_key}".encode("utf-8")).hexdigest()[:16]
    return f"op_{digest}"


def compute_params_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex[:16]}"


def _lock_and_verify_ownership(
    cur: psycopg.Cursor[Any],
    *,
    task_id: str,
    owner: str,
    epoch: int,
) -> tuple[str, str] | None:
    """Lock task row and return (tenant_id, status) if ownership and active lease hold."""
    cur.execute(
        """
        SELECT tenant_id, status
        FROM task
        WHERE task_id = %s
          AND status = ANY(%s)
          AND recovery_paused = FALSE
          AND owner = %s
          AND epoch = %s
          AND lease_expires_at > now()
        FOR UPDATE
        """,
        (task_id, list(ACTIVE_LEDGER_TASK_STATUSES), owner, epoch),
    )
    row = cur.fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1])


# --- 2. T3 Action Intent & Stage Lookup ---


def get_confirmed_stage(
    conn: psycopg.Connection,
    *,
    task_id: str,
    stage_key: str,
    branch_key: str = "main",
    iteration_no: int = 0,
) -> StageRecord | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                tenant_id, task_id, node_execution_id, node_key, status,
                stage_revision, output_ref, output_payload, last_committed_epoch
            FROM task_stage
            WHERE task_id = %s
              AND node_key = %s
              AND branch_key = %s
              AND iteration_no = %s
              AND status = 'COMPLETED'
            """,
            (task_id, stage_key, branch_key, iteration_no),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return StageRecord(
            tenant_id=row[0],
            task_id=row[1],
            node_execution_id=row[2],
            node_key=row[3],
            status=row[4],
            stage_revision=int(row[5]),
            output_ref=row[6],
            output_payload=row[7],
            last_committed_epoch=int(row[8]),
        )


def record_operation_intent(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    action_key: str,
    request_payload: dict[str, Any],
    stage_key: str = "create_purchase_request",
    branch_key: str = "main",
    iteration_no: int = 0,
) -> OperationRecord:
    """T3: Upsert RUNNING task_stage and persist stable operation_id + params_digest in one tx.

    If (tenant_id, task_id, node_execution_id, action_slot) already exists, verifies params_digest
    matches and reuses the existing operation row.
    """
    node_execution_id = derive_node_execution_id(
        task_id, stage_key, branch_key=branch_key, iteration_no=iteration_no
    )
    operation_id = derive_operation_id(task_id, action_key)
    params_digest = compute_params_hash(request_payload)

    with conn.transaction():
        with conn.cursor() as cur:
            locked = _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch)
            if locked is None:
                raise OwnershipLostError(
                    f"Ownership check failed in T3 for task={task_id}, owner={owner}, epoch={epoch}"
                )
            tenant_id, _ = locked

            # 1. Upsert RUNNING task_stage first so operation FK (tenant_id, task_id, node_execution_id) holds
            cur.execute(
                """
                INSERT INTO task_stage (
                    tenant_id, task_id, node_execution_id, plan_version,
                    node_key, branch_key, iteration_no, status,
                    stage_revision, last_committed_epoch
                )
                VALUES (%s, %s, %s, 1, %s, %s, %s, 'RUNNING', 1, %s)
                ON CONFLICT (tenant_id, task_id, node_execution_id) DO UPDATE
                SET status = CASE
                        WHEN task_stage.status = 'COMPLETED' THEN 'COMPLETED'
                        ELSE 'RUNNING'
                    END,
                    last_committed_epoch = EXCLUDED.last_committed_epoch,
                    updated_at = now()
                """,
                (tenant_id, task_id, node_execution_id, stage_key, branch_key, iteration_no, epoch),
            )

            # 2. Claim or reuse stable operation_id in operation table
            cur.execute(
                """
                INSERT INTO operation (
                    tenant_id, task_id, operation_id, node_execution_id, action_slot,
                    params_digest, request_payload, status, last_epoch
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'PLANNED', %s)
                ON CONFLICT (tenant_id, task_id, node_execution_id, action_slot) DO NOTHING
                RETURNING
                    operation_id, tenant_id, task_id, node_execution_id, action_slot,
                    params_digest, request_payload, status, receipt_ref, result_ref,
                    result_payload, last_epoch
                """,
                (
                    tenant_id,
                    task_id,
                    operation_id,
                    node_execution_id,
                    action_key,
                    params_digest,
                    Jsonb(request_payload),
                    epoch,
                ),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                return OperationRecord(
                    operation_id=inserted[0],
                    tenant_id=inserted[1],
                    task_id=inserted[2],
                    node_execution_id=inserted[3],
                    action_slot=inserted[4],
                    params_digest=inserted[5],
                    request_payload=inserted[6],
                    status=inserted[7],
                    receipt_ref=inserted[8],
                    result_ref=inserted[9],
                    result_payload=inserted[10],
                    last_epoch=int(inserted[11]),
                    existed=False,
                )

            cur.execute(
                """
                SELECT
                    operation_id, tenant_id, task_id, node_execution_id, action_slot,
                    params_digest, request_payload, status, receipt_ref, result_ref,
                    result_payload, last_epoch
                FROM operation
                WHERE tenant_id = %s
                  AND task_id = %s
                  AND node_execution_id = %s
                  AND action_slot = %s
                """,
                (tenant_id, task_id, node_execution_id, action_key),
            )
            existing = cur.fetchone()
            if existing is None:
                raise RuntimeError(f"Conflict occurred but operation missing for ({task_id}, {action_key})")
            if existing[5] != params_digest:
                raise OperationParamsConflictError(
                    f"Existing operation '{existing[0]}' for ({task_id}, {action_key}) has mismatched params_digest"
                )
            return OperationRecord(
                operation_id=existing[0],
                tenant_id=existing[1],
                task_id=existing[2],
                node_execution_id=existing[3],
                action_slot=existing[4],
                params_digest=existing[5],
                request_payload=existing[6],
                status=existing[7],
                receipt_ref=existing[8],
                result_ref=existing[9],
                result_payload=existing[10],
                last_epoch=int(existing[11]),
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
    stage_key: str = "create_purchase_request",
) -> bool:
    """Mark operation ACCEPTED and task RECONCILING, advancing task.last_event_seq atomically."""
    node_execution_id = derive_node_execution_id(task_id, stage_key)
    with conn.transaction():
        with conn.cursor() as cur:
            locked = _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch)
            if locked is None:
                return False
            tenant_id, _ = locked

            cur.execute(
                """
                UPDATE operation
                SET status = 'ACCEPTED',
                    receipt_ref = COALESCE(%s, receipt_ref),
                    reconcile_attempts = reconcile_attempts + 1,
                    last_epoch = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND task_id = %s AND operation_id = %s
                """,
                (external_ref, epoch, tenant_id, task_id, operation_id),
            )
            cur.execute(
                """
                UPDATE task
                SET status = 'RECONCILING',
                    last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE tenant_id = %s AND task_id = %s
                RETURNING last_event_seq
                """,
                (tenant_id, task_id),
            )
            next_seq = int(cur.fetchone()[0])

            cur.execute(
                """
                INSERT INTO event (
                    tenant_id, task_id, event_seq, event_id, type, payload,
                    node_execution_id, operation_id
                )
                VALUES (%s, %s, %s, %s, 'OPERATION_RECONCILING', %s, %s, %s)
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
                            "operation_id": operation_id,
                            "external_ref": external_ref,
                            "reason": reason,
                        }
                    ),
                    node_execution_id,
                    operation_id,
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
    branch_key: str = "main",
    iteration_no: int = 0,
) -> bool:
    """T5: Atomically mark operation SUCCEEDED, task_stage COMPLETED, advance task.last_event_seq, and write event."""
    node_execution_id = derive_node_execution_id(
        task_id, stage_key, branch_key=branch_key, iteration_no=iteration_no
    )
    with conn.transaction():
        with conn.cursor() as cur:
            locked = _lock_and_verify_ownership(cur, task_id=task_id, owner=owner, epoch=epoch)
            if locked is None:
                return False
            tenant_id, _ = locked

            cur.execute(
                """
                UPDATE operation
                SET status = 'SUCCEEDED',
                    receipt_ref = COALESCE(receipt_ref, %s),
                    result_ref = %s,
                    result_payload = %s,
                    last_epoch = %s,
                    updated_at = now()
                WHERE tenant_id = %s AND task_id = %s AND operation_id = %s
                """,
                (external_ref, external_ref, Jsonb(result_payload), epoch, tenant_id, task_id, operation_id),
            )
            cur.execute(
                """
                INSERT INTO task_stage (
                    tenant_id, task_id, node_execution_id, plan_version,
                    node_key, branch_key, iteration_no, status,
                    stage_revision, output_ref, output_payload,
                    last_committed_epoch, completed_at
                )
                VALUES (%s, %s, %s, 1, %s, %s, %s, 'COMPLETED', 1, %s, %s, %s, now())
                ON CONFLICT (tenant_id, task_id, node_execution_id) DO UPDATE
                SET status = 'COMPLETED',
                    stage_revision = task_stage.stage_revision + 1,
                    output_ref = EXCLUDED.output_ref,
                    output_payload = EXCLUDED.output_payload,
                    last_committed_epoch = EXCLUDED.last_committed_epoch,
                    completed_at = now(),
                    updated_at = now()
                """,
                (
                    tenant_id,
                    task_id,
                    node_execution_id,
                    stage_key,
                    branch_key,
                    iteration_no,
                    external_ref,
                    Jsonb(result_payload),
                    epoch,
                ),
            )
            cur.execute(
                """
                UPDATE task
                SET status = 'RUNNING',
                    final_result_ref = %s,
                    last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE tenant_id = %s AND task_id = %s
                RETURNING last_event_seq
                """,
                (external_ref, tenant_id, task_id),
            )
            next_seq = int(cur.fetchone()[0])

            cur.execute(
                """
                INSERT INTO event (
                    tenant_id, task_id, event_seq, event_id, type, payload,
                    node_execution_id, operation_id
                )
                VALUES (%s, %s, %s, %s, 'OPERATION_CONFIRMED', %s, %s, %s)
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
                            "operation_id": operation_id,
                            "stage_key": stage_key,
                            "external_ref": external_ref,
                        }
                    ),
                    node_execution_id,
                    operation_id,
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
    with open_connection(database_url) as conn:
        op = record_operation_intent(
            conn,
            task_id=task_id,
            owner=owner,
            epoch=epoch,
            action_key=action_key,
            request_payload=request_payload,
            stage_key=stage_key,
        )

    if op.status == "SUCCEEDED" and op.external_ref is not None:
        return OperationExecutionOutcome(
            operation_id=op.operation_id,
            status="SUCCEEDED",
            external_ref=op.external_ref,
            result_payload=op.result_payload,
            reused_confirmed=True,
            reconciled_from_external=False,
        )

    reconciled = False
    ext_res: ExternalBusinessResult | None = None
    if op.existed:
        ext_res = business_client.query_by_operation_id(op.operation_id)
        if ext_res is not None:
            reconciled = True

    if ext_res is None:
        ext_res = business_client.create_purchase_request(
            operation_id=op.operation_id,
            payload=request_payload,
            initial_status=initial_status,
            drop_response_after_commit=drop_response_after_commit,
        )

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
                stage_key=stage_key,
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
