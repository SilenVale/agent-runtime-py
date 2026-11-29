from __future__ import annotations

from collections.abc import Callable
from typing import Any

import psycopg
from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field

from runtime.core.accept import (
    AcceptOutcome,
    AcceptRequest,
    IdempotencyConflictError,
    accept_task,
)
from runtime.db import open_connection

router = APIRouter(prefix="/v1", tags=["tasks"])


# --- 1. Request & Response Contracts ---


class CreateTaskRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    tenant_id: str = Field(..., min_length=1)
    actor_id: str = Field(..., min_length=1)
    idempotency_key: str = Field(..., min_length=1)
    workflow_name: str = Field(..., min_length=1)
    workflow_version: str = Field(default="v1", min_length=1)
    payload: dict[str, Any]
    budget_limit: int = Field(..., ge=0)


class CreateTaskResponse(BaseModel):
    task_id: str
    status: str
    created: bool


# --- 2. Test Fault-Injection Hooks ---


def _get_hooks(
    request: Request,
) -> tuple[
    Callable[[], None] | None,
    Callable[[AcceptOutcome], None] | None,
    str | None,
]:
    before_commit_hook = getattr(request.app.state, "before_commit_hook", None)
    after_commit_hook = getattr(request.app.state, "after_commit_hook", None)
    database_url = getattr(request.app.state, "database_url", None)
    return before_commit_hook, after_commit_hook, database_url


# --- 3. POST /v1/tasks Acceptance Route ---


@router.post(
    "/tasks",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=CreateTaskResponse,
)
def create_task(body: CreateTaskRequest, request: Request) -> CreateTaskResponse:
    accept_req = AcceptRequest(
        tenant_id=body.tenant_id,
        actor_id=body.actor_id,
        idempotency_key=body.idempotency_key,
        workflow_name=body.workflow_name,
        workflow_version=body.workflow_version,
        payload=body.payload,
        budget_limit=body.budget_limit,
    )
    before_commit_hook, after_commit_hook, database_url = _get_hooks(request)

    try:
        with open_connection(database_url) as conn:
            outcome = accept_task(
                conn,
                accept_req,
                before_commit_hook=before_commit_hook,
                after_commit_hook=after_commit_hook,
            )
    except IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except psycopg.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable; retry with the same idempotency_key",
        ) from exc

    return CreateTaskResponse(
        task_id=outcome.task_id,
        status=outcome.status,
        created=outcome.created,
    )
