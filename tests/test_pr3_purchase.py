from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import pytest

from runtime.core.accept import AcceptRequest, accept_task
from runtime.core.ledger import (
    OperationParamsConflictError,
    confirm_operation_and_stage,
    record_operation_intent,
)
from runtime.core.outbox_relay import KafkaProducerPublisher, relay_once
from runtime.core.recovery import scan_and_schedule_recovery_once
from runtime.core.worker import (
    DispatchMessage,
    TakeoverResult,
    WorkerConsumer,
    execute_purchase_task,
    takeover_task,
)
from runtime.db import apply_migration, open_connection
from runtime.purchase.graph import (
    PURCHASE_ACTION_KEY,
    PURCHASE_STAGE_KEY,
    BundleIntegrityError,
    build_purchase_graph,
    build_recovery_bundle,
    epoch_thread_id,
    load_checkpoint_bundle,
    open_checkpointer,
    publish_checkpoint_bundle,
)
from runtime.purchase.mock_service import MockPurchaseService, PurchaseResponseLostError

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


# --- 1. Test Fixtures & Cleanup Helpers ---


@dataclass(frozen=True)
class Pr3TestEnv:
    prefix: str
    topic: str
    group: str


@pytest.fixture(scope="module", autouse=True)
def ensure_schema() -> None:
    with open_connection() as conn:
        apply_migration(conn, MIGRATIONS_DIR / "001_t1_accept.sql")
        apply_migration(conn, MIGRATIONS_DIR / "002_t2_takeover.sql")
        apply_migration(conn, MIGRATIONS_DIR / "003_t3_ops_stage.sql")
    with open_checkpointer():
        pass


@pytest.fixture()
def test_env() -> Pr3TestEnv:
    token = uuid.uuid4().hex[:10]
    env = Pr3TestEnv(
        prefix=f"pr3_test_{token}_",
        topic=f"pr3-dispatch-{token}",
        group=f"pr3-group-{token}",
    )
    yield env
    _cleanup_by_prefix(env.prefix)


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


def _poll_until(consumer: WorkerConsumer, *, predicate, timeout: float = 12.0) -> list[TakeoverResult]:
    collected: list[TakeoverResult] = []
    deadline = time.time() + timeout
    while time.time() < deadline:
        batch = consumer.poll_once(timeout_ms=500, max_records=10)
        if batch:
            collected.extend(batch)
            if predicate(collected):
                return collected
    raise AssertionError(f"Timed out waiting for expected Kafka records; got={collected}")


def _accept_and_claim_directly(env: Pr3TestEnv, *, suffix: str, worker_id: str = "worker-a") -> str:
    with open_connection() as conn:
        out = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{env.prefix}{suffix}",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-01", "qty": 3},
                budget_limit=120000,
            ),
        )
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT message_id FROM outbox WHERE task_id = %s", (out.task_id,))
            mid = cur.fetchone()[0]
    with open_connection() as conn:
        claimed = takeover_task(
            conn,
            DispatchMessage(mid, out.task_id, "START", 1, 0, {}),
            consumer_name=env.group,
            worker_id=worker_id,
            lease_ttl_seconds=60.0,
        )
        assert claimed.decision == "CLAIMED" and claimed.claimed_epoch == 1
    return out.task_id


def _expire_and_handoff_directly(env: Pr3TestEnv, *, task_id: str, new_worker: str = "worker-b") -> int:
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE task
                    SET lease_expires_at = now() - interval '2 seconds',
                        next_check_at = now() - interval '2 seconds',
                        dispatch_seq = dispatch_seq + 1
                    WHERE task_id = %s
                    RETURNING epoch, dispatch_seq
                    """,
                    (task_id,),
                )
                cur_epoch, new_dispatch_seq = cur.fetchone()
    with open_connection() as conn:
        rec = takeover_task(
            conn,
            DispatchMessage(
                f"msg_rec_{uuid.uuid4().hex[:8]}",
                task_id,
                "RECOVER",
                int(new_dispatch_seq),
                int(cur_epoch),
                {},
            ),
            consumer_name=env.group,
            worker_id=new_worker,
            lease_ttl_seconds=60.0,
        )
        assert rec.decision == "CLAIMED" and rec.claimed_epoch == int(cur_epoch) + 1
        return int(rec.claimed_epoch)


# --- 2. F02: End-to-End Purchase Workflow via Kafka & Worker ---


def test_f02_purchase_end_to_end_via_kafka_and_worker(test_env: Pr3TestEnv) -> None:
    svc = MockPurchaseService()

    # T1 accept
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}f02",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-01", "qty": 3},
                budget_limit=120000,
            ),
        )

    # Outbox -> Kafka -> Worker T2 takeover
    with KafkaProducerPublisher() as pub:
        delivered = relay_once(relay_id="relay-f02", publisher=pub, topic=test_env.topic)
        assert any(m.task_id == accepted.task_id for m in delivered)

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-f02",
        topic=test_env.topic,
        lease_ttl_seconds=60.0,
    ) as consumer:
        _poll_until(
            consumer,
            predicate=lambda items: any(
                i.task_id == accepted.task_id and i.decision == "CLAIMED" and i.claimed_epoch == 1
                for i in items
            ),
        )

    # T3-T6 purchase execution -> SUCCEEDED
    result = execute_purchase_task(
        task_id=accepted.task_id,
        owner="worker-f02",
        epoch=1,
        business_client=svc,
    )
    assert result.task_status == "SUCCEEDED"
    assert result.order_no is not None and result.order_no.startswith("PR-")
    assert result.checkpoint_ref is not None
    assert svc.create_call_count == 1

    # Cross-check runtime DB and isolated purchase_orders table
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, owner, epoch, final_result_ref, valid_snapshot_id FROM task WHERE task_id = %s",
                (accepted.task_id,),
            )
            assert cur.fetchone() == ("SUCCEEDED", "worker-f02", 1, result.order_no, result.checkpoint_ref)
            cur.execute(
                "SELECT order_no, status, payload FROM purchase_orders WHERE operation_id = %s",
                (result.operation_id,),
            )
            order_row = cur.fetchone()
            assert order_row[0] == result.order_no and order_row[1] == "SUBMITTED"
            assert order_row[2]["total_amount"] == 990


# --- 3. R05: T3 Action Intent Reuse & params_hash Conflict Guard ---


def test_r05_t3_intent_reuse_and_params_hash_guard(test_env: Pr3TestEnv) -> None:
    svc = MockPurchaseService()
    task_id = _accept_and_claim_directly(test_env, suffix="r05", worker_id="worker-a")
    expected_payload = {"sku": "DOCK-01", "qty": 3, "unit_price": 330, "total_amount": 990}

    # Worker A persists T3 PLANNED intent (with RUNNING task_stage) and crashes before calling purchase service
    with open_connection() as conn:
        op_t3 = record_operation_intent(
            conn,
            task_id=task_id,
            owner="worker-a",
            epoch=1,
            action_key=PURCHASE_ACTION_KEY,
            request_payload=expected_payload,
        )
        assert op_t3.existed is False and op_t3.status == "PLANNED"
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM task_stage WHERE task_id = %s AND node_execution_id = %s",
                (task_id, op_t3.node_execution_id),
            )
            assert cur.fetchone() == ("RUNNING",)

    # Reusing the same (task_id, action_key) with altered params must raise OperationParamsConflictError
    with open_connection() as conn:
        with pytest.raises(OperationParamsConflictError):
            record_operation_intent(
                conn,
                task_id=task_id,
                owner="worker-a",
                epoch=1,
                action_key=PURCHASE_ACTION_KEY,
                request_payload={"sku": "DOCK-01", "qty": 99, "unit_price": 330, "total_amount": 32670},
            )

    # Worker B takes over (epoch=2), reuses original operation_id, queries first (none), then creates 1 order
    new_epoch = _expire_and_handoff_directly(test_env, task_id=task_id, new_worker="worker-b")
    res_b = execute_purchase_task(
        task_id=task_id,
        owner="worker-b",
        epoch=new_epoch,
        business_client=svc,
    )
    assert res_b.task_status == "SUCCEEDED"
    assert res_b.operation_id == op_t3.operation_id
    assert svc.query_call_count == 1
    assert svc.create_call_count == 1
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM task_stage WHERE task_id = %s AND node_key = %s",
                (task_id, PURCHASE_STAGE_KEY),
            )
            assert cur.fetchone() == ("COMPLETED",)


# --- 4. R06: T4 Committed + T5 Missing & 202 RECONCILING ---


def test_r06_t4_committed_t5_missing_reconciles_original_order(test_env: Pr3TestEnv) -> None:
    svc = MockPurchaseService()

    # T1 -> Outbox -> Worker A claims START (dispatch_seq=1, epoch=1)
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}r06",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-01", "qty": 3},
                budget_limit=120000,
            ),
        )
    with KafkaProducerPublisher() as pub:
        relay_once(relay_id="relay-r06-1", publisher=pub, topic=test_env.topic)
    with WorkerConsumer(
        consumer_name=test_env.group, worker_id="worker-a", topic=test_env.topic, lease_ttl_seconds=60.0
    ) as consumer_a:
        _poll_until(
            consumer_a,
            predicate=lambda items: any(
                i.task_id == accepted.task_id and i.claimed_epoch == 1 for i in items
            ),
        )

    # Worker A runs purchase graph: T4 commits order in purchase_orders, then response is lost before T5
    with pytest.raises(PurchaseResponseLostError) as exc_info:
        execute_purchase_task(
            task_id=accepted.task_id,
            owner="worker-a",
            epoch=1,
            business_client=svc,
            drop_response_after_commit=True,
        )
    orig_order_no = exc_info.value.order_no
    orig_op_id = exc_info.value.operation_id
    assert svc.create_call_count == 1

    # Lease expires -> Recovery Controller schedules RECOVER (dispatch_seq: 1 -> 2, expected_epoch=1)
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE task
                    SET lease_expires_at = now() - interval '2 seconds',
                        next_check_at = now() - interval '2 seconds'
                    WHERE task_id = %s
                    """,
                    (accepted.task_id,),
                )
        scheduled = scan_and_schedule_recovery_once(conn, batch_size=20, retry_interval_seconds=15.0)
    rec = next(s for s in scheduled if s.task_id == accepted.task_id)
    assert rec.dispatch_seq == 2 and rec.expected_epoch == 1

    # Relay RECOVER -> Worker B takes over (epoch: 1 -> 2)
    with KafkaProducerPublisher() as pub:
        relay_once(relay_id="relay-r06-2", publisher=pub, topic=test_env.topic)
    with WorkerConsumer(
        consumer_name=test_env.group, worker_id="worker-b", topic=test_env.topic, lease_ttl_seconds=60.0
    ) as consumer_b:
        _poll_until(
            consumer_b,
            predicate=lambda items: any(
                i.task_id == accepted.task_id and i.claimed_epoch == 2 for i in items
            ),
        )

    # Stale Worker A attempting late T5 write must be rejected
    with open_connection() as conn:
        assert (
            confirm_operation_and_stage(
                conn,
                task_id=accepted.task_id,
                owner="worker-a",
                epoch=1,
                operation_id=orig_op_id,
                stage_key=PURCHASE_STAGE_KEY,
                external_ref=orig_order_no,
                result_payload={"order_no": orig_order_no},
            )
            is False
        )

    # Worker B reconciles by original operation_id, retrieves orig_order_no, finishes T5 & SUCCEEDED
    res_b = execute_purchase_task(
        task_id=accepted.task_id,
        owner="worker-b",
        epoch=2,
        business_client=svc,
    )
    assert res_b.task_status == "SUCCEEDED"
    assert res_b.operation_id == orig_op_id
    assert res_b.order_no == orig_order_no
    assert svc.create_call_count == 1
    assert svc.query_call_count == 1

    # Dual-DB audit across task_id, dispatch_seq, epoch, operation_id
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, owner, dispatch_seq, epoch, final_result_ref FROM task WHERE task_id = %s",
                (accepted.task_id,),
            )
            assert cur.fetchone() == ("SUCCEEDED", "worker-b", 2, 2, orig_order_no)
            cur.execute(
                "SELECT count(*) FROM purchase_orders WHERE operation_id = %s",
                (orig_op_id,),
            )
            assert cur.fetchone()[0] == 1


def test_r06_accepted_202_reconciling_then_succeeds(test_env: Pr3TestEnv) -> None:
    svc = MockPurchaseService()
    task_id = _accept_and_claim_directly(test_env, suffix="r06_202", worker_id="worker-a")

    res_a = execute_purchase_task(
        task_id=task_id,
        owner="worker-a",
        epoch=1,
        business_client=svc,
        initial_order_status="ACCEPTED",
    )
    assert res_a.task_status == "RECONCILING"
    assert res_a.order_no is not None
    assert svc.create_call_count == 1

    # Worker B takes over while task is in RECONCILING (preserves RECONCILING status)
    new_epoch = _expire_and_handoff_directly(test_env, task_id=task_id, new_worker="worker-b")
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, owner, epoch FROM task WHERE task_id = %s", (task_id,))
            assert cur.fetchone() == ("RECONCILING", "worker-b", new_epoch)

    # External purchase system finalizes order -> Worker B reconciles and converges to SUCCEEDED
    svc.finalize_order(res_a.operation_id, final_status="SUBMITTED")
    res_b = execute_purchase_task(
        task_id=task_id,
        owner="worker-b",
        epoch=new_epoch,
        business_client=svc,
    )
    assert res_b.task_status == "SUCCEEDED"
    assert res_b.order_no == res_a.order_no
    assert svc.create_call_count == 1
    assert svc.query_call_count == 1


# --- 5. R07 & R08: T5/T6 Ordering & Isolated Epoch Checkpoint Recovery ---


def test_r07_t5_t6_both_crash_orders_no_duplicate_order(test_env: Pr3TestEnv) -> None:
    svc = MockPurchaseService()

    # Order 1: T6 before T5 (stages not CONFIRMED) -> publish rejected, original checkpoint_ref kept
    t_t6_first = _accept_and_claim_directly(test_env, suffix="r07_t6", worker_id="worker-a")
    with open_checkpointer() as saver:
        g_pause = build_purchase_graph(
            checkpointer=saver,
            business_client=svc,
            interrupt_before=[PURCHASE_STAGE_KEY],
        )
        g_pause.invoke(
            {"task_id": t_t6_first, "owner": "worker-a", "epoch": 1, "sku": "DOCK-01", "qty": 3},
            config={"configurable": {"thread_id": epoch_thread_id(t_t6_first, 1)}},
        )
        premature = build_recovery_bundle(
            graph=g_pause,
            task_id=t_t6_first,
            epoch=1,
            required_confirmed_stages=[PURCHASE_STAGE_KEY],
        )
        with open_connection() as conn:
            assert publish_checkpoint_bundle(conn, bundle=premature, owner="worker-a", epoch=1) is False
        with open_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT valid_snapshot_id FROM task WHERE task_id = %s", (t_t6_first,))
                assert cur.fetchone()[0] is None

    # Order 2: T5 committed before T6 bundle published (skip_publish_bundle=True) -> Worker B reuses T5
    svc_t5 = MockPurchaseService()
    t_t5_first = _accept_and_claim_directly(test_env, suffix="r07_t5", worker_id="worker-a")
    res_a = execute_purchase_task(
        task_id=t_t5_first,
        owner="worker-a",
        epoch=1,
        business_client=svc_t5,
        skip_publish_bundle=True,
    )
    assert res_a.order_no is not None and res_a.checkpoint_ref is None
    assert svc_t5.create_call_count == 1

    # Simulate crash right before complete_task by resetting status to RUNNING with checkpoint_ref=NULL
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("UPDATE task SET status = 'RUNNING' WHERE task_id = %s", (t_t5_first,))

    new_epoch = _expire_and_handoff_directly(test_env, task_id=t_t5_first, new_worker="worker-b")
    res_b = execute_purchase_task(
        task_id=t_t5_first,
        owner="worker-b",
        epoch=new_epoch,
        business_client=svc_t5,
    )
    assert res_b.task_status == "SUCCEEDED"
    assert res_b.order_no == res_a.order_no
    assert res_b.checkpoint_ref is not None
    # No duplicate create or query needed because ledger already has SUCCEEDED operation
    assert svc_t5.create_call_count == 1
    assert svc_t5.query_call_count == 0


def test_r08_isolated_epoch_thread_ignores_stale_source_writes_and_detects_tamper(
    test_env: Pr3TestEnv,
) -> None:
    svc = MockPurchaseService()
    task_id = _accept_and_claim_directly(test_env, suffix="r08", worker_id="worker-a")

    # Worker A finishes parallel read-only branches (quote + compliance_check) and publishes bundle
    res_pause = execute_purchase_task(
        task_id=task_id,
        owner="worker-a",
        epoch=1,
        business_client=svc,
        interrupt_before=[PURCHASE_STAGE_KEY],
    )
    assert res_pause.task_status == "PAUSED"
    assert res_pause.checkpoint_ref is not None
    published_bundle_id = res_pause.checkpoint_ref

    # Worker B takes over (epoch=2)
    new_epoch = _expire_and_handoff_directly(test_env, task_id=task_id, new_worker="worker-b")

    # Stale Worker A writes polluted state into its old source thread (epoch-1) and tries to publish
    with open_checkpointer() as saver:
        g_stale = build_purchase_graph(
            checkpointer=saver,
            business_client=svc,
            interrupt_before=[PURCHASE_STAGE_KEY],
        )
        old_tid = epoch_thread_id(task_id, 1)
        g_stale.update_state(
            {"configurable": {"thread_id": old_tid}},
            {"total_amount": 999999},
            as_node="quote",
        )
        stale_bundle = build_recovery_bundle(graph=g_stale, task_id=task_id, epoch=1)
        assert stale_bundle.state_snapshot["values"]["total_amount"] == 999999
        with open_connection() as conn:
            assert publish_checkpoint_bundle(conn, bundle=stale_bundle, owner="worker-a", epoch=1) is False

    # Worker B imports the immutable published bundle into its own fresh thread (epoch-2) and finishes
    res_b = execute_purchase_task(
        task_id=task_id,
        owner="worker-b",
        epoch=new_epoch,
        business_client=svc,
    )
    assert res_b.resumed_from_bundle is True
    assert res_b.thread_id == epoch_thread_id(task_id, new_epoch)
    assert res_b.task_status == "SUCCEEDED"
    assert svc.create_call_count == 1

    # Purchase order must reflect clean published total_amount=990, NOT A's late 999999
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT payload FROM purchase_orders WHERE operation_id = %s",
                (res_b.operation_id,),
            )
            assert cur.fetchone()[0]["total_amount"] == 990

    # Tampering with stored bundle_hash must be caught by BundleIntegrityError
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE recovery_snapshot SET digest = 'tampered_digest' WHERE snapshot_id = %s",
                    (published_bundle_id,),
                )
    with open_connection() as conn:
        with pytest.raises(BundleIntegrityError, match="digest mismatch"):
            load_checkpoint_bundle(conn, bundle_id=published_bundle_id, expected_task_id=task_id)
