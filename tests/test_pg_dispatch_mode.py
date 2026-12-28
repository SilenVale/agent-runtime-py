"""无 Kafka 的单 PostgreSQL 直连调度模式真库集成测试（DISPATCH_MODE=pg）。

验证在不启动、不连接 Kafka 的前提下，整套 Runtime 核心链路完全可用：
1. 配置与工厂校验：默认 DISPATCH_MODE=pg、非法值报错、默认工厂返回 PgOutboxConsumer 且零 Kafka 依赖。
2. 端到端全链路（无 Kafka）：T1 受理 -> PgOutboxConsumer 跳锁抢单并 T2 接管 -> PR3 采购图 T3-T6 -> SSE 游标补读。
3. 崩溃重捞与去重（等价 R02/R03）：T2 提交后、mark_outbox_sent 前崩溃 -> 认领超时重捞 -> inbox 精准去重不重加 epoch。
4. 租约过期恢复与防脑裂（等价 R04）：Recovery 补发 RECOVER -> 新 Worker 无 Kafka 接管升 epoch -> 旧 Worker 续租/终态全被拦死。
"""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

from runtime.config import get_dispatch_mode
from runtime.core.accept import AcceptRequest, accept_task
from runtime.core.events import fetch_events_after, get_task_snapshot
from runtime.core.recovery import scan_and_schedule_recovery_once
from runtime.core.worker import (
    PgOutboxConsumer,
    complete_task,
    create_worker_consumer,
    execute_purchase_task,
    renew_lease,
)
from runtime.db import apply_migration, open_connection
from runtime.purchase.graph import open_checkpointer
from runtime.purchase.mock_service import MockPurchaseService

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


@pytest.fixture(scope="module", autouse=True)
def ensure_schema() -> None:
    """跑齐 001–004 迁移并初始化 LangGraph PostgresSaver 表。"""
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
def prefix() -> str:
    """用例级独占前缀，结束时按外键逆序清理本次全部数据。"""
    p = f"pgmode_{uuid.uuid4().hex[:10]}_"
    yield p
    _cleanup_by_prefix(p)


def _cleanup_by_prefix(prefix: str) -> None:
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT task_id FROM task WHERE idempotency_key LIKE %s",
                    (f"{prefix}%",),
                )
                task_ids = [row[0] for row in cur.fetchall()]
                if not task_ids:
                    return
                for tid in task_ids:
                    for tbl in ("checkpoint_writes", "checkpoint_blobs", "checkpoints"):
                        cur.execute(f"DELETE FROM {tbl} WHERE thread_id LIKE %s", (f"{tid}:%",))
                cur.execute(
                    "SELECT operation_id FROM operation WHERE task_id = ANY(%s)",
                    (task_ids,),
                )
                op_ids = [row[0] for row in cur.fetchall()]
                if op_ids:
                    cur.execute(
                        "DELETE FROM purchase_orders WHERE operation_id = ANY(%s)",
                        (op_ids,),
                    )
                cur.execute("DELETE FROM operation WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM task_stage WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM recovery_snapshot WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM inbox WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM event WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM outbox WHERE task_id = ANY(%s)", (task_ids,))
                cur.execute("DELETE FROM task WHERE task_id = ANY(%s)", (task_ids,))


def test_dispatch_mode_config_and_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 DISPATCH_MODE 默认值为 pg、非法值抛错，且工厂在 pg 模式下零 Kafka 依赖。"""
    monkeypatch.delenv("DISPATCH_MODE", raising=False)
    assert get_dispatch_mode() == "pg"

    consumer = create_worker_consumer(consumer_name="pg-group", worker_id="worker-pg-1")
    assert isinstance(consumer, PgOutboxConsumer)
    consumer.close()

    monkeypatch.setenv("DISPATCH_MODE", "KAFKA")
    assert get_dispatch_mode() == "kafka"

    monkeypatch.setenv("DISPATCH_MODE", "rabbitmq")
    with pytest.raises(ValueError, match="Invalid DISPATCH_MODE"):
        get_dispatch_mode()

    with pytest.raises(ValueError, match="Invalid dispatch_mode"):
        create_worker_consumer(
            consumer_name="pg-group",
            worker_id="worker-pg-1",
            dispatch_mode="invalid",
        )


def test_pg_mode_end_to_end_purchase_and_sse_replay(
    monkeypatch: pytest.MonkeyPatch,
    prefix: str,
) -> None:
    """全程无 Kafka：T1 受理 -> PgOutboxConsumer T2 接管 -> 采购图 T3-T6 -> SSE 游标补读。"""
    monkeypatch.setenv("DISPATCH_MODE", "pg")
    group = f"{prefix}group"

    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant-pg",
                actor_id="actor-pg",
                idempotency_key=f"{prefix}e2e",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-PG-01", "qty": 3},
                budget_limit=100,
            ),
        )
    task_id = accepted.task_id

    with create_worker_consumer(consumer_name=group, worker_id="worker-pg-1") as consumer:
        assert isinstance(consumer, PgOutboxConsumer)
        results = consumer.poll_once(max_records=10)

    matched = [r for r in results if r.task_id == task_id]
    assert len(matched) == 1
    assert matched[0].decision == "CLAIMED"
    assert matched[0].claimed_epoch == 1
    assert matched[0].deduplicated is False

    # 验证 outbox 已标为 SENT 且无 Kafka 分区/位移字段
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, broker_partition, broker_offset FROM outbox WHERE task_id = %s",
                (task_id,),
            )
            outbox_status, broker_part, broker_off = cur.fetchone()
    assert outbox_status == "SENT"
    assert broker_part is None
    assert broker_off is None

    # 跑完整 PR3 采购图（T3-T6 + complete_task）
    mock_service = MockPurchaseService()
    exec_res = execute_purchase_task(
        task_id=task_id,
        owner="worker-pg-1",
        epoch=1,
        business_client=mock_service,
    )
    assert exec_res.task_status == "SUCCEEDED"
    assert exec_res.order_no is not None
    assert exec_res.checkpoint_ref is not None
    assert mock_service.create_call_count == 1

    # 验证 SSE 游标按序号完整回放至终态
    with open_connection() as conn:
        events = fetch_events_after(conn, task_id=task_id, after_seq=0)
        snap = get_task_snapshot(conn, task_id=task_id)
    assert [e.event_seq for e in events] == [1, 2, 3, 4]
    assert [e.event_type for e in events] == [
        "TASK_ACCEPTED",
        "TASK_CLAIMED",
        "OPERATION_CONFIRMED",
        "TASK_SUCCEEDED",
    ]
    assert snap is not None
    assert snap.status == "SUCCEEDED"
    assert snap.is_terminal is True


def test_pg_mode_crash_before_ack_redelivers_and_inbox_dedups(prefix: str) -> None:
    """无 Kafka 崩溃容错：T2 已落盘但标 outbox SENT 前崩溃 -> 超时重捞 -> inbox 精准去重。"""
    group = f"{prefix}group"
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant-pg",
                actor_id="actor-pg",
                idempotency_key=f"{prefix}crash_ack",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-PG-02", "qty": 1},
                budget_limit=100,
            ),
        )
    task_id = accepted.task_id

    class _CrashAfterT2BeforeAck(RuntimeError):
        pass

    def _crash_hook(outbox_msg, res) -> None:
        if outbox_msg.task_id == task_id:
            raise _CrashAfterT2BeforeAck("simulated crash before mark_outbox_sent")

    consumer_a = PgOutboxConsumer(consumer_name=group, worker_id="worker-pg-a")
    with pytest.raises(_CrashAfterT2BeforeAck):
        consumer_a.poll_once(max_records=10, after_t2_before_ack_hook=_crash_hook)

    # T2 已提交（epoch=1），但 outbox 仍卡在 CLAIMED
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, epoch, owner FROM task WHERE task_id = %s", (task_id,))
            assert cur.fetchone() == ("RUNNING", 1, "worker-pg-a")
            cur.execute(
                "SELECT status, claim_generation FROM outbox WHERE task_id = %s",
                (task_id,),
            )
            assert cur.fetchone() == ("CLAIMED", 1)
            # 模拟 outbox 认领租约过期，触发另一 Worker 补捞
            cur.execute(
                "UPDATE outbox SET claim_expires_at = now() - interval '5 seconds' WHERE task_id = %s",
                (task_id,),
            )
        conn.commit()

    consumer_b = PgOutboxConsumer(consumer_name=group, worker_id="worker-pg-b")
    redelivered = consumer_b.poll_once(max_records=10)
    matched = [r for r in redelivered if r.task_id == task_id]
    assert len(matched) == 1
    assert matched[0].deduplicated is True
    assert matched[0].decision == "CLAIMED"
    assert matched[0].claimed_epoch == 1

    # 验证 epoch 未重复递增，且 outbox 最终安全收敛为 SENT
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, epoch, owner FROM task WHERE task_id = %s", (task_id,))
            assert cur.fetchone() == ("RUNNING", 1, "worker-pg-a")
            cur.execute(
                "SELECT status, claim_generation FROM outbox WHERE task_id = %s",
                (task_id,),
            )
            assert cur.fetchone() == ("SENT", 2)


def test_pg_mode_lease_expiry_recovery_and_stale_worker_fenced(prefix: str) -> None:
    """无 Kafka 租约过期恢复：Recovery 补发 RECOVER -> 新 Worker 升 epoch=2 -> 旧 Worker 被拦死。"""
    group = f"{prefix}group"
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant-pg",
                actor_id="actor-pg",
                idempotency_key=f"{prefix}recover",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-PG-03", "qty": 2},
                budget_limit=100,
            ),
        )
    task_id = accepted.task_id

    # Worker A 首轮接管（epoch=1）
    consumer_a = PgOutboxConsumer(consumer_name=group, worker_id="worker-pg-a")
    batch_a = [r for r in consumer_a.poll_once(max_records=10) if r.task_id == task_id]
    assert len(batch_a) == 1 and batch_a[0].claimed_epoch == 1

    # 模拟 Worker A 失联租约过期，并把巡检闹钟拨到过去
    with open_connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE task
                    SET lease_expires_at = now() - interval '10 seconds',
                        next_check_at = now() - interval '10 seconds'
                    WHERE task_id = %s
                    """,
                    (task_id,),
                )
        scheduled = scan_and_schedule_recovery_once(conn, batch_size=20)
    assert any(s.task_id == task_id and s.dispatch_seq == 2 for s in scheduled)

    # Worker B 无 Kafka 接管 RECOVER 消息（epoch=2）
    consumer_b = PgOutboxConsumer(consumer_name=group, worker_id="worker-pg-b")
    batch_b = [r for r in consumer_b.poll_once(max_records=10) if r.task_id == task_id]
    assert len(batch_b) == 1
    assert batch_b[0].decision == "CLAIMED"
    assert batch_b[0].claimed_epoch == 2

    # 假死醒来的旧 Worker A 续租与推终态全被拦死
    with open_connection() as conn:
        assert renew_lease(conn, task_id=task_id, owner="worker-pg-a", epoch=1) is False
        assert (
            complete_task(
                conn,
                task_id=task_id,
                owner="worker-pg-a",
                epoch=1,
                terminal_status="SUCCEEDED",
            )
            is False
        )
        # 新 Worker B 正常续租成功
        assert renew_lease(conn, task_id=task_id, owner="worker-pg-b", epoch=2) is True
