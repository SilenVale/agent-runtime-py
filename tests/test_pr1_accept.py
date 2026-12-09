from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from runtime.api.app import create_app
from runtime.core.accept import AcceptOutcome
from runtime.db import apply_migration, open_connection

MIGRATION_001 = Path(__file__).resolve().parents[1] / "migrations" / "001_t1_accept.sql"


# --- 1. Test Fixtures & DB Verification Helpers ---


@pytest.fixture(scope="module", autouse=True)
def ensure_schema() -> None:
    with open_connection() as conn:
        apply_migration(conn, MIGRATION_001)


@pytest.fixture()
def test_prefix() -> str:
    prefix = f"pr1_test_{uuid.uuid4().hex[:10]}_"
    yield prefix
    _cleanup_by_prefix(prefix)


def _cleanup_by_prefix(prefix: str) -> None:
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT task_id FROM task WHERE idempotency_key LIKE %s",
                    (f"{prefix}%",),
                )
                task_ids = [row[0] for row in cur.fetchall()]
                if task_ids:
                    cur.execute("DELETE FROM event WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM outbox WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM task WHERE task_id = ANY(%s)", (task_ids,))


def _fetch_three_table_snapshot(
    *, tenant_id: str, actor_id: str, idempotency_key: str
) -> dict[str, object]:
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id, status, epoch, dispatch_seq, request_digest, budget_limit, budget_used, last_event_seq
                FROM task
                WHERE tenant_id = %s AND actor_id = %s AND idempotency_key = %s
                """,
                (tenant_id, actor_id, idempotency_key),
            )
            tasks = cur.fetchall()
            if not tasks:
                return {"tasks": [], "events": [], "outbox": []}

            task_ids = [row[0] for row in tasks]
            cur.execute(
                """
                SELECT task_id, event_seq, type
                FROM event
                WHERE task_id = ANY(%s)
                ORDER BY event_seq
                """,
                (task_ids,),
            )
            events = cur.fetchall()

            cur.execute(
                """
                SELECT task_id, kind, dispatch_seq, expected_epoch, status
                FROM outbox
                WHERE task_id = ANY(%s)
                ORDER BY created_at
                """,
                (task_ids,),
            )
            outbox = cur.fetchall()
            return {"tasks": tasks, "events": events, "outbox": outbox}


# --- 2. F01: Idempotent Task Acceptance ---


def test_concurrent_same_params_creates_single_task(test_prefix: str) -> None:
    app = create_app()
    idem_key = f"{test_prefix}concurrent"
    body = {
        "tenant_id": "tenant_acme",
        "actor_id": "actor_buyer",
        "idempotency_key": idem_key,
        "workflow_name": "purchase_request",
        "payload": {"sku": "DOCK-01", "qty": 3},
        "budget_limit": 120000,
    }

    workers = 8
    barrier = threading.Barrier(workers)

    def send_once() -> tuple[int, dict[str, object]]:
        with TestClient(app) as client:
            barrier.wait()
            resp = client.post("/v1/tasks", json=body)
            return resp.status_code, resp.json()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = [future.result() for future in [pool.submit(send_once) for _ in range(workers)]]

    assert all(code == 202 for code, _ in results)
    task_ids = {payload["task_id"] for _, payload in results}
    assert len(task_ids) == 1
    assert sum(1 for _, payload in results if payload["created"] is True) == 1
    assert all(payload["status"] == "ACCEPTED" for _, payload in results)

    only_task_id = next(iter(task_ids))
    snap = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert len(snap["tasks"]) == 1
    assert snap["tasks"][0][:4] == (only_task_id, "ACCEPTED", 0, 1)
    assert snap["tasks"][0][7] == 1
    assert snap["events"] == [(only_task_id, 1, "TASK_ACCEPTED")]
    assert snap["outbox"] == [(only_task_id, "START", 1, 0, "PENDING")]


def test_same_key_different_params_returns_409(test_prefix: str) -> None:
    app = create_app()
    idem_key = f"{test_prefix}conflict"

    with TestClient(app) as client:
        first = client.post(
            "/v1/tasks",
            json={
                "tenant_id": "tenant_acme",
                "actor_id": "actor_buyer",
                "idempotency_key": idem_key,
                "workflow_name": "purchase_request",
                "payload": {"sku": "DOCK-01", "qty": 3},
                "budget_limit": 120000,
            },
        )
        assert first.status_code == 202
        first_body = first.json()
        assert first_body["created"] is True

        # Reordered JSON keys with identical semantics must still match the original task
        reordered = client.post(
            "/v1/tasks",
            json={
                "tenant_id": "tenant_acme",
                "actor_id": "actor_buyer",
                "idempotency_key": idem_key,
                "workflow_name": "purchase_request",
                "payload": {"qty": 3, "sku": "DOCK-01"},
                "budget_limit": 120000,
            },
        )
        assert reordered.status_code == 202
        assert reordered.json()["task_id"] == first_body["task_id"]
        assert reordered.json()["created"] is False

        # Modified payload with the same idempotency_key must be rejected with 409
        diff_payload = client.post(
            "/v1/tasks",
            json={
                "tenant_id": "tenant_acme",
                "actor_id": "actor_buyer",
                "idempotency_key": idem_key,
                "workflow_name": "purchase_request",
                "payload": {"sku": "DOCK-01", "qty": 5},
                "budget_limit": 120000,
            },
        )
        assert diff_payload.status_code == 409

        # Modified budget_limit with the same idempotency_key must also be rejected with 409
        diff_budget = client.post(
            "/v1/tasks",
            json={
                "tenant_id": "tenant_acme",
                "actor_id": "actor_buyer",
                "idempotency_key": idem_key,
                "workflow_name": "purchase_request",
                "payload": {"sku": "DOCK-01", "qty": 3},
                "budget_limit": 999999,
            },
        )
        assert diff_budget.status_code == 409

    snap = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert len(snap["tasks"]) == 1
    assert len(snap["events"]) == 1
    assert len(snap["outbox"]) == 1
    assert snap["tasks"][0][5] == 120000


# --- 3. R01: T1 Acceptance Transaction Faults ---


def test_crash_before_commit_rolls_back_all_three_tables(test_prefix: str) -> None:
    app = create_app()
    idem_key = f"{test_prefix}before_commit"
    body = {
        "tenant_id": "tenant_acme",
        "actor_id": "actor_buyer",
        "idempotency_key": idem_key,
        "workflow_name": "purchase_request",
        "payload": {"sku": "DOCK-02", "qty": 2},
        "budget_limit": 80000,
    }

    def fail_before_commit() -> None:
        raise RuntimeError("simulated API crash before COMMIT")

    app.state.before_commit_hook = fail_before_commit
    with TestClient(app, raise_server_exceptions=False) as client:
        failed = client.post("/v1/tasks", json=body)
        assert failed.status_code == 500

    snap_after_crash = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert snap_after_crash == {"tasks": [], "events": [], "outbox": []}

    # Retry after recovery must succeed cleanly with the same idempotency_key
    app.state.before_commit_hook = None
    with TestClient(app) as client:
        recovered = client.post("/v1/tasks", json=body)
        assert recovered.status_code == 202
        rec_body = recovered.json()
        assert rec_body["created"] is True

    snap_after_retry = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert len(snap_after_retry["tasks"]) == 1
    assert len(snap_after_retry["events"]) == 1
    assert len(snap_after_retry["outbox"]) == 1


def test_response_lost_after_commit_retry_returns_original_task(test_prefix: str) -> None:
    app = create_app()
    idem_key = f"{test_prefix}after_commit"
    body = {
        "tenant_id": "tenant_acme",
        "actor_id": "actor_buyer",
        "idempotency_key": idem_key,
        "workflow_name": "purchase_request",
        "payload": {"sku": "DOCK-03", "qty": 1},
        "budget_limit": 50000,
    }

    committed_task_ids: list[str] = []

    def drop_http_response(outcome: AcceptOutcome) -> None:
        committed_task_ids.append(outcome.task_id)
        raise ConnectionResetError("simulated HTTP response lost after COMMIT")

    app.state.after_commit_hook = drop_http_response
    with TestClient(app, raise_server_exceptions=False) as client:
        lost = client.post("/v1/tasks", json=body)
        assert lost.status_code == 500

    assert len(committed_task_ids) == 1
    original_task_id = committed_task_ids[0]

    # DB already has all three committed records despite lost HTTP response
    snap_after_loss = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert len(snap_after_loss["tasks"]) == 1
    assert snap_after_loss["tasks"][0][0] == original_task_id
    assert snap_after_loss["events"] == [(original_task_id, 1, "TASK_ACCEPTED")]
    assert snap_after_loss["outbox"] == [(original_task_id, "START", 1, 0, "PENDING")]

    # Client retries with original idempotency_key and retrieves original task_id
    app.state.after_commit_hook = None
    with TestClient(app) as client:
        retried = client.post("/v1/tasks", json=body)
        assert retried.status_code == 202
        retry_body = retried.json()
        assert retry_body["task_id"] == original_task_id
        assert retry_body["created"] is False
        assert retry_body["status"] == "ACCEPTED"

    snap_after_retry = _fetch_three_table_snapshot(
        tenant_id="tenant_acme",
        actor_id="actor_buyer",
        idempotency_key=idem_key,
    )
    assert len(snap_after_retry["tasks"]) == 1
    assert len(snap_after_retry["events"]) == 1
    assert len(snap_after_retry["outbox"]) == 1
