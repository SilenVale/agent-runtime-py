from __future__ import annotations

import json
import time
from collections.abc import Iterator

import psycopg
from fastapi import APIRouter, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse

from runtime.core.events import TaskEvent, fetch_events_after, get_task_snapshot
from runtime.db import open_connection

router = APIRouter(prefix="/v1", tags=["events"])


# --- 1. Cursor Resolution & SSE Frame Formatting ---


def _resolve_after_cursor(after: int | None, last_event_id: str | None) -> int:
    """Resolve starting cursor from query param `after` (preferred) or HTTP `Last-Event-ID`."""
    if after is not None:
        if after < 0:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Query parameter 'after' must be >= 0",
            )
        return after

    if last_event_id is not None and last_event_id.strip() != "":
        try:
            parsed = int(last_event_id.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Header 'Last-Event-ID' must be a non-negative integer",
            ) from exc
        if parsed < 0:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Header 'Last-Event-ID' must be >= 0",
            )
        return parsed

    return 0


def format_sse_event(evt: TaskEvent) -> str:
    """Serialize a persisted TaskEvent into a standard Server-Sent Events frame."""
    data = json.dumps(
        {
            "event_id": evt.event_id,
            "task_id": evt.task_id,
            "event_seq": evt.event_seq,
            "event_type": evt.event_type,
            "payload": evt.payload,
            "created_at": evt.created_at.isoformat(),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"id: {evt.event_seq}\nevent: {evt.event_type}\ndata: {data}\n\n"


# --- 2. Short-Connection Event Stream Generator ---


def _event_stream(
    *,
    task_id: str,
    start_after: int,
    database_url: str | None,
    batch_size: int,
    poll_interval_seconds: float,
    max_wait_seconds: float,
) -> Iterator[str]:
    cursor = start_after
    idle_since: float | None = None

    while True:
        # Open a short-lived PG connection only for this batch read, then close before yielding/sleeping
        with open_connection(database_url) as conn:
            batch = fetch_events_after(conn, task_id=task_id, after_seq=cursor, limit=batch_size)
            snapshot = get_task_snapshot(conn, task_id=task_id)

        if batch:
            idle_since = None
            for evt in batch:
                cursor = evt.event_seq
                yield format_sse_event(evt)
            continue

        if snapshot is None or snapshot.is_terminal:
            return

        now = time.monotonic()
        if idle_since is None:
            idle_since = now
        if now - idle_since >= max_wait_seconds:
            return

        time.sleep(poll_interval_seconds)


# --- 3. GET /v1/tasks/{task_id}/events SSE Endpoint ---


@router.get("/tasks/{task_id}/events")
def stream_task_events(
    task_id: str,
    request: Request,
    after: int | None = Query(default=None),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    start_after = _resolve_after_cursor(after, last_event_id)
    database_url: str | None = getattr(request.app.state, "database_url", None)
    batch_size: int = int(getattr(request.app.state, "sse_batch_size", 100))
    poll_interval: float = float(getattr(request.app.state, "sse_poll_interval_seconds", 0.05))
    max_wait: float = float(getattr(request.app.state, "sse_max_wait_seconds", 5.0))

    try:
        with open_connection(database_url) as conn:
            snapshot = get_task_snapshot(conn, task_id=task_id)
    except psycopg.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable; retry event stream later",
        ) from exc

    if snapshot is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task '{task_id}' not found",
        )

    return StreamingResponse(
        _event_stream(
            task_id=task_id,
            start_after=start_after,
            database_url=database_url,
            batch_size=batch_size,
            poll_interval_seconds=poll_interval,
            max_wait_seconds=max_wait,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )
