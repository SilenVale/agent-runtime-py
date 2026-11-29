from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.types.json import Jsonb


class IdempotencyConflictError(Exception):
    """Raised when the same (tenant_id, actor_id, idempotency_key) is reused with different parameters."""

    def __init__(self, *, task_id: str, idempotency_key: str) -> None:
        self.task_id = task_id
        self.idempotency_key = idempotency_key
        super().__init__(
            f"Idempotency key '{idempotency_key}' already bound to task '{task_id}' with different parameters"
        )


@dataclass(frozen=True)
class AcceptRequest:
    tenant_id: str
    actor_id: str
    idempotency_key: str
    workflow_name: str
    payload: dict[str, Any]
    budget_limit: int
    workflow_version: str = "v1"


@dataclass(frozen=True)
class AcceptOutcome:
    task_id: str
    created: bool
    status: str


def compute_request_hash(
    *,
    workflow_name: str,
    workflow_version: str,
    payload: dict[str, Any],
    budget_limit: int,
) -> str:
    """Compute a deterministic SHA-256 hex digest from canonicalized request parameters."""
    canonical = json.dumps(
        {
            "workflow_name": workflow_name,
            "workflow_version": workflow_version,
            "payload": payload,
            "budget_limit": budget_limit,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def accept_task(
    conn: psycopg.Connection,
    req: AcceptRequest,
    *,
    before_commit_hook: Callable[[], None] | None = None,
    after_commit_hook: Callable[[AcceptOutcome], None] | None = None,
) -> AcceptOutcome:
    """Execute T1 idempotent task acceptance in a single short PostgreSQL transaction.

    1. Claim first-write ownership with INSERT ... ON CONFLICT DO NOTHING RETURNING.
    2. If claimed, insert initial Event (event_seq=1) and START Outbox (dispatch_seq=1, expected_epoch=0)
       within the same transaction.
    3. If conflicted, SELECT the committed row under READ COMMITTED and compare request_hash:
       - same hash -> return original task_id (created=False)
       - different hash -> raise IdempotencyConflictError
    4. Trigger optional after_commit_hook only after COMMIT completes.
    """
    request_hash = compute_request_hash(
        workflow_name=req.workflow_name,
        workflow_version=req.workflow_version,
        payload=req.payload,
        budget_limit=req.budget_limit,
    )
    candidate_task_id = _new_id("t")
    event_id = _new_id("evt")
    message_id = _new_id("msg")

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO tasks (
                    task_id,
                    tenant_id,
                    actor_id,
                    idempotency_key,
                    request_hash,
                    workflow_name,
                    workflow_version,
                    payload,
                    status,
                    epoch,
                    dispatch_seq,
                    budget_limit,
                    budget_used
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s,
                    'ACCEPTED', 0, 1, %s, 0
                )
                ON CONFLICT (tenant_id, actor_id, idempotency_key) DO NOTHING
                RETURNING task_id, status
                """,
                (
                    candidate_task_id,
                    req.tenant_id,
                    req.actor_id,
                    req.idempotency_key,
                    request_hash,
                    req.workflow_name,
                    req.workflow_version,
                    Jsonb(req.payload),
                    req.budget_limit,
                ),
            )
            inserted = cur.fetchone()

            if inserted is not None:
                task_id, status = inserted
                cur.execute(
                    """
                    INSERT INTO events (event_id, task_id, event_seq, event_type, payload)
                    VALUES (%s, %s, 1, 'TASK_ACCEPTED', %s)
                    """,
                    (event_id, task_id, Jsonb({"status": status})),
                )
                cur.execute(
                    """
                    INSERT INTO outbox (
                        message_id, task_id, op_type, dispatch_seq, expected_epoch, payload, status
                    )
                    VALUES (%s, %s, 'START', 1, 0, %s, 'PENDING')
                    """,
                    (message_id, task_id, Jsonb({"task_id": task_id})),
                )
                if before_commit_hook is not None:
                    before_commit_hook()
                outcome = AcceptOutcome(task_id=task_id, created=True, status=status)
            else:
                cur.execute(
                    """
                    SELECT task_id, request_hash, status
                    FROM tasks
                    WHERE tenant_id = %s AND actor_id = %s AND idempotency_key = %s
                    """,
                    (req.tenant_id, req.actor_id, req.idempotency_key),
                )
                existing = cur.fetchone()
                if existing is None:
                    raise RuntimeError("Idempotency conflict occurred but existing task row was not found")
                existing_task_id, existing_hash, existing_status = existing
                if existing_hash != request_hash:
                    raise IdempotencyConflictError(
                        task_id=existing_task_id,
                        idempotency_key=req.idempotency_key,
                    )
                outcome = AcceptOutcome(
                    task_id=existing_task_id,
                    created=False,
                    status=existing_status,
                )

    if after_commit_hook is not None:
        after_commit_hook(outcome)

    return outcome
