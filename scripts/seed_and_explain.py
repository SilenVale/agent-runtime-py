from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from runtime.db import apply_migration, open_connection

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


# --- 1. Contracts & Plan Tree Extraction ---


@dataclass(frozen=True)
class QueryPlanSummary:
    name: str
    expected_index: str
    index_names: tuple[str, ...]
    node_types: tuple[str, ...]
    actual_rows: int
    shared_hit_blocks: int
    shared_read_blocks: int
    execution_time_ms: float
    plan_text: str


@dataclass(frozen=True)
class ExplainReport:
    prefix: str
    history_tasks: int
    sse_target_task_id: str
    queries: tuple[QueryPlanSummary, ...]


def _collect_plan_nodes(
    node: dict[str, Any],
    *,
    node_types: list[str],
    index_names: list[str],
) -> None:
    node_type = node.get("Node Type")
    if isinstance(node_type, str):
        node_types.append(node_type)
    idx = node.get("Index Name")
    if isinstance(idx, str):
        index_names.append(idx)
    for child in node.get("Plans", []):
        _collect_plan_nodes(child, node_types=node_types, index_names=index_names)


# --- 2. Repeatable Data Seeding & Cleanup ---


def ensure_all_migrations(conn: psycopg.Connection) -> None:
    for name in (
        "001_t1_accept.sql",
        "002_t2_takeover.sql",
        "003_t3_ops_stage.sql",
        "004_sse_indexes.sql",
    ):
        apply_migration(conn, MIGRATIONS_DIR / name)


def cleanup_benchmark_data(conn: psycopg.Connection, *, prefix: str = "bench_pr4_") -> int:
    """Remove all seeded benchmark rows matching `prefix` from event, outbox, and task."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                "SELECT task_id FROM task WHERE task_id LIKE %s",
                (f"{prefix}%",),
            )
            task_ids = [row[0] for row in cur.fetchall()]
            if not task_ids:
                return 0
            cur.execute("DELETE FROM event WHERE task_id = ANY(%s)", (task_ids,))
            cur.execute("DELETE FROM outbox WHERE task_id = ANY(%s)", (task_ids,))
            cur.execute("DELETE FROM task WHERE task_id = ANY(%s)", (task_ids,))
            return len(task_ids)


def seed_benchmark_data(
    conn: psycopg.Connection,
    *,
    prefix: str = "bench_pr4_",
    history_tasks: int = 5000,
    active_pending_outbox: int = 10,
    active_due_running: int = 10,
    sse_event_count: int = 50,
) -> str:
    """Seed historical terminal noise + small active working set, then ANALYZE all three tables."""
    ensure_all_migrations(conn)
    cleanup_benchmark_data(conn, prefix=prefix)

    sse_target_task_id = f"{prefix}sse_target"

    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Historical terminal tasks (SUCCEEDED)
            cur.execute(
                """
                INSERT INTO task (
                    tenant_id, task_id, actor_id, idempotency_key, request_digest,
                    workflow_name, payload, status, epoch, dispatch_seq, last_event_seq,
                    budget_limit, budget_used, owner, lease_expires_at, next_check_at
                )
                SELECT
                    'tenant_bench',
                    %s || 'hist_' || g,
                    'actor_bench',
                    %s || 'idem_hist_' || g,
                    md5(g::text),
                    'purchase_request',
                    jsonb_build_object('sku', 'DOCK-01', 'qty', 1),
                    'SUCCEEDED',
                    1,
                    1,
                    2,
                    10000,
                    1000,
                    'worker-hist',
                    now() - interval '1 day',
                    now() - interval '1 day'
                FROM generate_series(1, %s) AS g
                """,
                (prefix, prefix, history_tasks),
            )

            # 2. Historical SENT outbox rows
            cur.execute(
                """
                INSERT INTO outbox (
                    message_id, tenant_id, task_id, kind, topic, partition_key,
                    dispatch_seq, expected_epoch, execution_batch_id,
                    payload, status, available_at, claim_generation, sent_at
                )
                SELECT
                    %s || 'msg_hist_' || g,
                    'tenant_bench',
                    %s || 'hist_' || g,
                    'START',
                    'task-dispatch',
                    %s || 'hist_' || g,
                    1,
                    0,
                    'batch-default',
                    jsonb_build_object('task_id', %s || 'hist_' || g),
                    'SENT',
                    now() - interval '1 day',
                    1,
                    now() - interval '1 day'
                FROM generate_series(1, %s) AS g
                """,
                (prefix, prefix, prefix, prefix, history_tasks),
            )

            # 3. Historical events (2 per historical task)
            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                SELECT
                    'tenant_bench',
                    %s || 'hist_' || g,
                    s,
                    %s || 'evt_hist_' || g || '_' || s,
                    CASE WHEN s = 1 THEN 'TASK_ACCEPTED' ELSE 'TASK_SUCCEEDED' END,
                    jsonb_build_object('seq', s)
                FROM generate_series(1, %s) AS g
                CROSS JOIN generate_series(1, 2) AS s
                """,
                (prefix, prefix, history_tasks),
            )

            # 4. Small set of due RUNNING tasks (expired leases for recovery scan)
            cur.execute(
                """
                INSERT INTO task (
                    tenant_id, task_id, actor_id, idempotency_key, request_digest,
                    workflow_name, payload, status, epoch, dispatch_seq, last_event_seq,
                    budget_limit, budget_used, owner, lease_expires_at, next_check_at
                )
                SELECT
                    'tenant_bench',
                    %s || 'due_' || g,
                    'actor_bench',
                    %s || 'idem_due_' || g,
                    md5('due_' || g::text),
                    'purchase_request',
                    jsonb_build_object('sku', 'DOCK-01', 'qty', 2),
                    'RUNNING',
                    1,
                    1,
                    1,
                    10000,
                    0,
                    'worker-stale',
                    now() - (g * interval '1 second'),
                    now() - (g * interval '1 second')
                FROM generate_series(1, %s) AS g
                """,
                (prefix, prefix, active_due_running),
            )

            # 5. Small set of due PENDING outbox rows (for Outbox relay claiming)
            cur.execute(
                """
                INSERT INTO outbox (
                    message_id, tenant_id, task_id, kind, topic, partition_key,
                    dispatch_seq, expected_epoch, execution_batch_id,
                    payload, status, available_at
                )
                SELECT
                    %s || 'msg_due_' || g,
                    'tenant_bench',
                    %s || 'due_' || g,
                    'RECOVER',
                    'task-dispatch',
                    %s || 'due_' || g,
                    2,
                    1,
                    'batch-default',
                    jsonb_build_object('task_id', %s || 'due_' || g),
                    'PENDING',
                    now() - (g * interval '1 second')
                FROM generate_series(1, %s) AS g
                """,
                (prefix, prefix, prefix, prefix, active_pending_outbox),
            )

            # 6. Target task with continuous events for SSE cursor replay
            cur.execute(
                """
                INSERT INTO task (
                    tenant_id, task_id, actor_id, idempotency_key, request_digest,
                    workflow_name, payload, status, epoch, dispatch_seq, last_event_seq,
                    budget_limit, budget_used
                )
                VALUES (
                    'tenant_bench', %s, 'actor_bench', %s, md5('sse_target'),
                    'purchase_request', '{"sku":"DOCK-01","qty":3}'::jsonb,
                    'SUCCEEDED', 1, 1, %s, 10000, 990
                )
                """,
                (sse_target_task_id, f"{prefix}idem_sse_target", sse_event_count),
            )
            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                SELECT
                    'tenant_bench',
                    %s,
                    s,
                    %s || 'evt_sse_' || s,
                    CASE
                        WHEN s = 1 THEN 'TASK_ACCEPTED'
                        WHEN s = %s THEN 'TASK_SUCCEEDED'
                        ELSE 'STAGE_PROGRESS'
                    END,
                    jsonb_build_object('step', s)
                FROM generate_series(1, %s) AS s
                """,
                (sse_target_task_id, prefix, sse_event_count, sse_event_count),
            )

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("ANALYZE task")
            cur.execute("ANALYZE outbox")
            cur.execute("ANALYZE event")

    return sse_target_task_id


# --- 3. Three-Query EXPLAIN (ANALYZE, BUFFERS) Runner ---


def _explain_query(
    conn: psycopg.Connection,
    *,
    name: str,
    expected_index: str,
    sql: str,
    params: tuple[Any, ...] = (),
) -> QueryPlanSummary:
    """Run EXPLAIN (ANALYZE, BUFFERS) inside a rolled-back transaction (safe for FOR UPDATE SKIP LOCKED)."""
    with conn.cursor() as cur:
        try:
            cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", params)
            json_doc = cur.fetchone()[0][0]
            plan = json_doc["Plan"]

            cur.execute(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", params)
            plan_text = "\n".join(row[0] for row in cur.fetchall())
        finally:
            conn.rollback()

    node_types: list[str] = []
    index_names: list[str] = []
    _collect_plan_nodes(plan, node_types=node_types, index_names=index_names)

    return QueryPlanSummary(
        name=name,
        expected_index=expected_index,
        index_names=tuple(index_names),
        node_types=tuple(node_types),
        actual_rows=int(plan.get("Actual Rows", 0)),
        shared_hit_blocks=int(plan.get("Shared Hit Blocks", 0)),
        shared_read_blocks=int(plan.get("Shared Read Blocks", 0)),
        execution_time_ms=float(json_doc.get("Execution Time", 0.0)),
        plan_text=plan_text,
    )


def run_explain_suite(
    conn: psycopg.Connection,
    *,
    prefix: str = "bench_pr4_",
    history_tasks: int = 5000,
    sse_target_task_id: str,
) -> ExplainReport:
    q1 = _explain_query(
        conn,
        name="1. Outbox claim (FOR UPDATE SKIP LOCKED)",
        expected_index="idx_outbox_pending_due",
        sql="""
            SELECT message_id
            FROM outbox
            WHERE status = 'PENDING'
              AND available_at <= now()
            ORDER BY available_at, created_at
            LIMIT 10
            FOR UPDATE SKIP LOCKED
        """,
    )
    q2 = _explain_query(
        conn,
        name="2. Recovery expired-lease scan (FOR UPDATE SKIP LOCKED)",
        expected_index="idx_task_running_due",
        sql="""
            SELECT task_id, epoch, dispatch_seq
            FROM task
            WHERE status = 'RUNNING'
              AND recovery_paused = FALSE
              AND next_check_at <= now()
              AND lease_expires_at <= now()
            ORDER BY next_check_at, task_id
            LIMIT 20
            FOR UPDATE SKIP LOCKED
        """,
    )
    q3 = _explain_query(
        conn,
        name="3. SSE cursor replay (event_seq > after)",
        expected_index="uq_event_task_seq",
        sql="""
            SELECT event_id, task_id, event_seq, type, payload, created_at
            FROM event
            WHERE task_id = %s
              AND event_seq > %s
            ORDER BY event_seq ASC
            LIMIT 20
        """,
        params=(sse_target_task_id, 20),
    )
    return ExplainReport(
        prefix=prefix,
        history_tasks=history_tasks,
        sse_target_task_id=sse_target_task_id,
        queries=(q1, q2, q3),
    )


# --- 4. CLI Entrypoint ---


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Seed repeatable benchmark data and verify EXPLAIN (ANALYZE, BUFFERS) for 3 hot queries."
    )
    parser.add_argument("--prefix", default="bench_pr4_", help="Task ID prefix for isolated benchmark data")
    parser.add_argument("--history-count", type=int, default=5000, help="Number of historical terminal tasks")
    parser.add_argument("--keep-data", action="store_true", help="Keep seeded rows after running EXPLAIN")
    parser.add_argument("--cleanup-only", action="store_true", help="Only delete seeded rows and exit")
    args = parser.parse_args()

    with open_connection() as conn:
        if args.cleanup_only:
            removed = cleanup_benchmark_data(conn, prefix=args.prefix)
            print(f"Cleaned up {removed} benchmark tasks for prefix={args.prefix!r}.")
            return

        try:
            sse_task_id = seed_benchmark_data(
                conn,
                prefix=args.prefix,
                history_tasks=args.history_count,
            )
            report = run_explain_suite(
                conn,
                prefix=args.prefix,
                history_tasks=args.history_count,
                sse_target_task_id=sse_task_id,
            )
            print(f"=== EXPLAIN (ANALYZE, BUFFERS) REPORT (history_tasks={report.history_tasks}) ===\n")
            for q in report.queries:
                print(f"--- {q.name} ---")
                print(
                    f"expected_index={q.expected_index} | used_indexes={list(q.index_names)} | "
                    f"nodes={list(q.node_types)} | rows={q.actual_rows} | "
                    f"shared_hit={q.shared_hit_blocks} shared_read={q.shared_read_blocks} | "
                    f"time={q.execution_time_ms:.3f}ms"
                )
                print(q.plan_text)
                print()
        finally:
            if not args.keep_data:
                removed = cleanup_benchmark_data(conn, prefix=args.prefix)
                print(f"Cleanup complete: removed {removed} benchmark tasks.")


if __name__ == "__main__":
    main()
