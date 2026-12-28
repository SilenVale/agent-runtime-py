from __future__ import annotations

import importlib.util
import json
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from runtime.api.app import create_app
from runtime.core.accept import AcceptRequest, accept_task
from runtime.core.events import append_task_event, get_task_snapshot
from runtime.core.worker import DispatchMessage, execute_purchase_task, takeover_task
from runtime.db import apply_migration, open_connection
from runtime.purchase.graph import open_checkpointer
from runtime.purchase.mock_service import MockPurchaseService

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "migrations"


# --- 1. Test Fixtures & SSE Frame Parsing Helpers ---


def _load_seed_and_explain_module():
    script_path = REPO_ROOT / "scripts" / "seed_and_explain.py"
    spec = importlib.util.spec_from_file_location("seed_and_explain_mod", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["seed_and_explain_mod"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module", autouse=True)
def ensure_schema() -> None:
    with open_connection() as conn:
        for name in (
            "001_t1_accept.sql",
            "002_t2_takeover.sql",
            "003_t3_ops_stage.sql",
            "004_sse_indexes.sql",
        ):
            apply_migration(conn, MIGRATIONS_DIR / name)
    with open_checkpointer():
        pass


@pytest.fixture()
def test_prefix() -> str:
    prefix = f"pr4_test_{uuid.uuid4().hex[:10]}_"
    yield prefix
    _cleanup_by_prefix(prefix)


def _cleanup_by_prefix(prefix: str) -> None:
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT task_id FROM task WHERE idempotency_key LIKE %s OR task_id LIKE %s",
                    (f"{prefix}%", f"{prefix}%"),
                )
                task_ids = [row[0] for row in cur.fetchall()]
                if task_ids:
                    for tid in task_ids:
                        for tbl in ("checkpoint_writes", "checkpoint_blobs", "checkpoints"):
                            cur.execute(f"DELETE FROM {tbl} WHERE thread_id LIKE %s", (f"{tid}:%",))
                    cur.execute("SELECT operation_id FROM operation WHERE task_id = ANY(%s)", (task_ids,))
                    op_ids = [row[0] for row in cur.fetchall()]
                    if op_ids:
                        cur.execute("DELETE FROM purchase_orders WHERE operation_id = ANY(%s)", (op_ids,))
                    cur.execute("DELETE FROM operation WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM task_stage WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM recovery_snapshot WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM inbox WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM event WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM outbox WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM task WHERE task_id = ANY(%s)", (task_ids,))


def _parse_sse_frames(body: str) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    for block in body.strip().split("\n\n"):
        if not block.strip():
            continue
        frame: dict[str, Any] = {}
        for line in block.splitlines():
            if line.startswith("id: "):
                frame["id"] = int(line[4:])
            elif line.startswith("event: "):
                frame["event"] = line[7:]
            elif line.startswith("data: "):
                frame["data"] = json.loads(line[6:])
        frames.append(frame)
    return frames


# --- 2. S01: Cross-Replica SSE Replay, Client Dedup & Terminal Snapshot Consistency ---


def test_s01_cross_replica_sse_replay_dedup_and_terminal_snapshot(test_prefix: str) -> None:
    replica_a = create_app()
    replica_a.state.sse_max_wait_seconds = 0.08
    replica_a.state.sse_poll_interval_seconds = 0.02

    replica_b = create_app()
    replica_b.state.sse_max_wait_seconds = 0.08
    replica_b.state.sse_poll_interval_seconds = 0.02

    # Step 1 (PR1): submit task through HTTP on replica A -> event_seq=1 (TASK_ACCEPTED)
    with TestClient(replica_a) as client_a:
        post_resp = client_a.post(
            "/v1/tasks",
            json={
                "tenant_id": "tenant_acme",
                "actor_id": "actor_buyer",
                "idempotency_key": f"{test_prefix}s01",
                "workflow_name": "purchase_request",
                "payload": {"sku": "DOCK-01", "qty": 3},
                "budget_limit": 120000,
            },
        )
        assert post_resp.status_code == 202
        task_id = post_resp.json()["task_id"]

    # Step 2 (PR2): Worker claims task -> event_seq=2 (TASK_CLAIMED)
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT message_id FROM outbox WHERE task_id = %s", (task_id,))
            start_msg_id = cur.fetchone()[0]
    with open_connection() as conn:
        claimed = takeover_task(
            conn,
            DispatchMessage(start_msg_id, task_id, "START", 1, 0, {}),
            consumer_name=f"grp-{test_prefix}",
            worker_id="worker-s01",
            lease_ttl_seconds=60.0,
        )
        assert claimed.decision == "CLAIMED" and claimed.claimed_epoch == 1

    # Step 3: Client reads events [1, 2] from replica A, advances cursor n=2, and disconnects
    seen_events: dict[tuple[str, int], dict[str, Any]] = {}
    client_cursor = 0

    with TestClient(replica_a) as client_a:
        resp_a = client_a.get(f"/v1/tasks/{task_id}/events?after=0")
        assert resp_a.status_code == 200
        assert "text/event-stream" in resp_a.headers["content-type"]
        frames_a = _parse_sse_frames(resp_a.text)
        assert [f["id"] for f in frames_a] == [1, 2]
        for f in frames_a:
            key = (f["data"]["task_id"], f["data"]["event_seq"])
            seen_events[key] = f
            client_cursor = max(client_cursor, f["data"]["event_seq"])

    assert client_cursor == 2

    # Step 4 (PR3): While client is disconnected, task runs purchase workflow to SUCCEEDED (events 3, 4)
    svc = MockPurchaseService()
    exec_res = execute_purchase_task(
        task_id=task_id,
        owner="worker-s01",
        epoch=1,
        business_client=svc,
    )
    assert exec_res.task_status == "SUCCEEDED" and exec_res.order_no is not None

    # Step 5: Client reconnects to independent replica B from cursor n=2 (?after=2)
    with TestClient(replica_b) as client_b:
        resp_b = client_b.get(f"/v1/tasks/{task_id}/events?after={client_cursor}")
        assert resp_b.status_code == 200
        frames_b = _parse_sse_frames(resp_b.text)
        assert [f["id"] for f in frames_b] == [3, 4]
        assert [f["event"] for f in frames_b] == ["OPERATION_CONFIRMED", "TASK_SUCCEEDED"]
        for f in frames_b:
            key = (f["data"]["task_id"], f["data"]["event_seq"])
            seen_events[key] = f
            client_cursor = max(client_cursor, f["data"]["event_seq"])

        # Step 6: Deliberately replay already-processed events via older Last-Event-ID=1 -> client dedups
        resp_replay = client_b.get(
            f"/v1/tasks/{task_id}/events",
            headers={"Last-Event-ID": "1"},
        )
        assert resp_replay.status_code == 200
        replay_frames = _parse_sse_frames(resp_replay.text)
        assert [f["id"] for f in replay_frames] == [2, 3, 4]
        for f in replay_frames:
            key = (f["data"]["task_id"], f["data"]["event_seq"])
            if key not in seen_events:
                seen_events[key] = f

    # Final verification: contiguous events [1, 2, 3, 4] matching terminal TaskSnapshot
    ordered_seqs = sorted(seq for _, seq in seen_events)
    assert ordered_seqs == [1, 2, 3, 4]
    terminal_event = seen_events[(task_id, 4)]
    assert terminal_event["event"] == "TASK_SUCCEEDED"
    assert terminal_event["data"]["payload"]["data"]["order_no"] == exec_res.order_no

    with open_connection() as conn:
        snap = get_task_snapshot(conn, task_id=task_id)
    assert snap is not None and snap.is_terminal is True
    assert snap.status == "SUCCEEDED" and snap.final_result_ref == exec_res.order_no
    assert snap.last_event_seq == 4


def test_sse_status_codes_and_invalid_cursors() -> None:
    app = create_app()
    with TestClient(app) as client:
        assert client.get("/v1/tasks/t_missing_pr4/events").status_code == 404
        assert client.get("/v1/tasks/t_missing_pr4/events?after=-1").status_code == 422
        assert (
            client.get("/v1/tasks/t_missing_pr4/events", headers={"Last-Event-ID": "not_a_number"}).status_code
            == 422
        )
        assert (
            client.get("/v1/tasks/t_missing_pr4/events", headers={"Last-Event-ID": "-5"}).status_code
            == 422
        )


# --- 3. Concurrent event_seq Allocation Under Task Row Lock ---


def test_concurrent_event_seq_allocation_under_task_row_lock(test_prefix: str) -> None:
    with open_connection() as conn:
        task_id = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_prefix}conc_seq",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-01", "qty": 1},
                budget_limit=10000,
            ),
        ).task_id

    workers = 8
    barrier = threading.Barrier(workers)

    def write_one(idx: int) -> int:
        with open_connection() as conn:
            barrier.wait()
            evt = append_task_event(
                conn,
                task_id=task_id,
                event_type="STAGE_PROGRESS",
                payload={"idx": idx},
            )
            return evt.event_seq

    with ThreadPoolExecutor(max_workers=workers) as pool:
        seqs = sorted(f.result() for f in [pool.submit(write_one, i) for i in range(workers)])

    assert seqs == list(range(2, 10))

    # Mark terminal and verify SSE streams all 9 events in exact order
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("UPDATE task SET status = 'SUCCEEDED' WHERE task_id = %s", (task_id,))
        snap = get_task_snapshot(conn, task_id=task_id)
        assert snap is not None and snap.last_event_seq == 9

    app = create_app()
    with TestClient(app) as client:
        resp = client.get(f"/v1/tasks/{task_id}/events?after=0")
        assert resp.status_code == 200
        frames = _parse_sse_frames(resp.text)
        assert [f["id"] for f in frames] == list(range(1, 10))


# --- 4. Three Hot Queries EXPLAIN (ANALYZE, BUFFERS) Index Verification ---


def test_three_hot_queries_use_expected_indexes_in_explain(test_prefix: str) -> None:
    mod = _load_seed_and_explain_module()
    bench_prefix = f"{test_prefix}bench_"

    with open_connection() as conn:
        try:
            sse_target_id = mod.seed_benchmark_data(
                conn,
                prefix=bench_prefix,
                history_tasks=3000,
                active_pending_outbox=10,
                active_due_running=10,
                sse_event_count=50,
            )
            report = mod.run_explain_suite(
                conn,
                prefix=bench_prefix,
                history_tasks=3000,
                sse_target_task_id=sse_target_id,
            )
        finally:
            mod.cleanup_benchmark_data(conn, prefix=bench_prefix)

    assert len(report.queries) == 3
    for q in report.queries:
        assert q.expected_index in q.index_names, f"{q.name} missed {q.expected_index}:\n{q.plan_text}"
        assert "Seq Scan" not in q.node_types, f"{q.name} fell back to Seq Scan:\n{q.plan_text}"
        assert "Sort" not in q.node_types, f"{q.name} needed an extra Sort:\n{q.plan_text}"
        assert q.actual_rows > 0
