from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from runtime.config import get_dispatch_topic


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

    1. Claim first-write ownership with INSERT INTO task ... ON CONFLICT DO NOTHING RETURNING.
    2. If claimed, insert initial event (event_seq=1) and START outbox (dispatch_seq=1, expected_epoch=0)
       within the same transaction.
    3. If conflicted, SELECT the committed row under READ COMMITTED and compare request_digest.
    4. Trigger optional after_commit_hook only after COMMIT completes.
    """
    request_digest = compute_request_hash(
        workflow_name=req.workflow_name,
        workflow_version=req.workflow_version,
        payload=req.payload,
        budget_limit=req.budget_limit,
    )
    candidate_task_id = _new_id("t")
    event_id = _new_id("evt")
    message_id = _new_id("msg")
    run_versions = {
        "graph": req.workflow_name,
        "graph_version": req.workflow_version,
    }
    dispatch_topic = get_dispatch_topic()

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO task (
                    tenant_id,
                    task_id,
                    actor_id,
                    idempotency_key,
                    request_digest,
                    workflow_name,
                    workflow_version,
                    run_versions,
                    payload,
                    status,
                    epoch,
                    execution_batch_id,
                    recovery_paused,
                    dispatch_seq,
                    last_event_seq,
                    budget_limit,
                    budget_used
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    'ACCEPTED', 0, 'batch-default', FALSE, 1, 1, %s, 0
                )
                ON CONFLICT (tenant_id, actor_id, idempotency_key) DO NOTHING
                RETURNING task_id, status
                """,
                (
                    req.tenant_id,
                    candidate_task_id,
                    req.actor_id,
                    req.idempotency_key,
                    request_digest,
                    req.workflow_name,
                    req.workflow_version,
                    Jsonb(run_versions),
                    Jsonb(req.payload),
                    req.budget_limit,
                ),
            )
            inserted = cur.fetchone()

            if inserted is not None:
                task_id, status = inserted
                cur.execute(
                    """
                    INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                    VALUES (%s, %s, 1, %s, 'TASK_ACCEPTED', %s)
                    """,
                    (req.tenant_id, task_id, event_id, Jsonb({"status": status})),
                )
                cur.execute(
                    """
                    INSERT INTO outbox (
                        message_id, tenant_id, task_id, kind, topic, partition_key,
                        dispatch_seq, expected_epoch, execution_batch_id, payload, status
                    )
                    VALUES (%s, %s, %s, 'START', %s, %s, 1, 0, 'batch-default', %s, 'PENDING')
                    """,
                    (
                        message_id,
                        req.tenant_id,
                        task_id,
                        dispatch_topic,
                        task_id,
                        Jsonb({"task_id": task_id}),
                    ),
                )
                if before_commit_hook is not None:
                    before_commit_hook()
                outcome = AcceptOutcome(task_id=task_id, created=True, status=status)
            else:
                cur.execute(
                    """
                    SELECT task_id, request_digest, status
                    FROM task
                    WHERE tenant_id = %s AND actor_id = %s AND idempotency_key = %s
                    """,
                    (req.tenant_id, req.actor_id, req.idempotency_key),
                )
                existing = cur.fetchone()
                if existing is None:
                    raise RuntimeError("Idempotency conflict occurred but existing task row was not found")
                existing_task_id, existing_digest, existing_status = existing
                if existing_digest != request_digest:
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
