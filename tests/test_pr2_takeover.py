from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import pytest
from kafka import TopicPartition

from runtime.core.accept import AcceptRequest, accept_task
from runtime.core.outbox_relay import KafkaProducerPublisher, OutboxMessage, relay_once
from runtime.core.recovery import scan_and_schedule_recovery_once
from runtime.core.worker import (
    DispatchMessage,
    PartitionOffsetTracker,
    TakeoverResult,
    WorkerConsumer,
    complete_task,
    record_stage_progress,
    renew_lease,
    takeover_task,
)
from runtime.db import apply_migration, open_connection

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


# --- 1. Test Fixtures & Verification Helpers ---


@dataclass(frozen=True)
class Pr2TestEnv:
    prefix: str
    topic: str
    group: str


@pytest.fixture(scope="module", autouse=True)
def ensure_schema() -> None:
    with open_connection() as conn:
        apply_migration(conn, MIGRATIONS_DIR / "001_t1_accept.sql")
        apply_migration(conn, MIGRATIONS_DIR / "002_t2_takeover.sql")


@pytest.fixture()
def test_env() -> Pr2TestEnv:
    token = uuid.uuid4().hex[:10]
    env = Pr2TestEnv(
        prefix=f"pr2_test_{token}_",
        topic=f"pr2-dispatch-{token}",
        group=f"pr2-group-{token}",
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
                    cur.execute("DELETE FROM inbox WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM event WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM outbox WHERE task_id = ANY(%s)", (task_ids,))
                    cur.execute("DELETE FROM task WHERE task_id = ANY(%s)", (task_ids,))


def _poll_until(
    consumer: WorkerConsumer,
    *,
    predicate,
    timeout: float = 12.0,
) -> list[TakeoverResult]:
    collected: list[TakeoverResult] = []
    deadline = time.time() + timeout
    while time.time() < deadline:
        batch = consumer.poll_once(timeout_ms=500, max_records=10)
        if batch:
            collected.extend(batch)
            if predicate(collected):
                return collected
    raise AssertionError(f"Timed out waiting for expected Kafka records; got={collected}")


# --- 2. R02: Outbox Ack Loss -> Same message_id Redelivery + Inbox Dedup ---


def test_r02_outbox_ack_loss_redelivers_same_message_id_and_inbox_dedups(
    test_env: Pr2TestEnv,
) -> None:
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}r02",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-01", "qty": 3},
                budget_limit=120000,
            ),
        )

    sent_before_crash: list[OutboxMessage] = []

    def crash_before_mark_sent(msg: OutboxMessage) -> None:
        sent_before_crash.append(msg)
        raise RuntimeError("simulated relay crash after Kafka ack and before PG SENT update")

    with KafkaProducerPublisher() as publisher:
        with pytest.raises(RuntimeError, match="simulated relay crash"):
            relay_once(
                relay_id="relay-1",
                publisher=publisher,
                topic=test_env.topic,
                claim_ttl_seconds=1.0,
                after_kafka_send_hook=crash_before_mark_sent,
            )

        assert len(sent_before_crash) == 1
        orig_msg = sent_before_crash[0]
        assert orig_msg.task_id == accepted.task_id

        # Outbox must remain CLAIMED after the crash; expire its claim lease to trigger redelivery
        with open_connection() as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT status, claim_generation FROM outbox WHERE message_id = %s",
                        (orig_msg.message_id,),
                    )
                    assert cur.fetchone() == ("CLAIMED", 1)
                    cur.execute(
                        "UPDATE outbox SET claim_expires_at = now() - interval '2 seconds' WHERE message_id = %s",
                        (orig_msg.message_id,),
                    )

        redelivered = relay_once(
            relay_id="relay-2",
            publisher=publisher,
            topic=test_env.topic,
        )
        assert len(redelivered) == 1
        assert redelivered[0].message_id == orig_msg.message_id
        assert redelivered[0].claim_generation == 2

    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, claimed_by, claim_generation, sent_at, broker_partition, broker_offset
                FROM outbox
                WHERE message_id = %s
                """,
                (orig_msg.message_id,),
            )
            row = cur.fetchone()
            assert (
                row[0] == "SENT"
                and row[1] is None
                and row[2] == 2
                and row[3] is not None
                and row[4] is not None
                and row[5] is not None
            )

    # Worker consumes both copies with identical message_id: first claims, second deduplicates via Inbox
    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-r02",
        topic=test_env.topic,
    ) as consumer:
        results = _poll_until(
            consumer,
            predicate=lambda items: len([i for i in items if i.message_id == orig_msg.message_id]) >= 2,
        )

    matched = [r for r in results if r.message_id == orig_msg.message_id]
    assert len(matched) == 2
    assert matched[0].decision == "CLAIMED" and matched[0].deduplicated is False and matched[0].claimed_epoch == 1
    assert matched[1].decision == "CLAIMED" and matched[1].deduplicated is True and matched[1].claimed_epoch == 1

    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, owner, epoch, last_event_seq FROM task WHERE task_id = %s", (accepted.task_id,))
            assert cur.fetchone() == ("RUNNING", "worker-r02", 1, 2)
            cur.execute(
                "SELECT count(*) FROM event WHERE task_id = %s AND type = 'TASK_CLAIMED'",
                (accepted.task_id,),
            )
            assert cur.fetchone()[0] == 1


# --- 3. R03: T2 & Offset Crash Boundaries + Contiguous Partition Offset Commit ---


def test_r03_t2_and_offset_crash_boundaries(test_env: Pr2TestEnv) -> None:
    # Case A: crash before T2 COMMIT -> rollback & uncommitted offset -> next consumer claims cleanly
    with open_connection() as conn:
        t_before = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}r03_before",
                workflow_name="purchase_request",
                payload={"case": "before_t2_commit"},
                budget_limit=50000,
            ),
        )

    with KafkaProducerPublisher() as publisher:
        delivered = relay_once(relay_id="relay-r03-a", publisher=publisher, topic=test_env.topic)
        assert any(m.task_id == t_before.task_id for m in delivered)

    def crash_before_t2() -> None:
        raise RuntimeError("simulated worker crash before T2 COMMIT")

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-crash-before",
        topic=test_env.topic,
    ) as c_crash_before:
        crashed = False
        deadline = time.time() + 10.0
        while time.time() < deadline and not crashed:
            try:
                c_crash_before.poll_once(timeout_ms=500, before_t2_commit_hook=crash_before_t2)
            except RuntimeError:
                crashed = True
        assert crashed is True

    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, owner, epoch FROM task WHERE task_id = %s", (t_before.task_id,))
            assert cur.fetchone() == ("ACCEPTED", None, 0)
            cur.execute("SELECT count(*) FROM inbox WHERE task_id = %s", (t_before.task_id,))
            assert cur.fetchone()[0] == 0

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-recover-before",
        topic=test_env.topic,
    ) as c_recover_before:
        res_list = _poll_until(
            c_recover_before,
            predicate=lambda items: any(i.task_id == t_before.task_id for i in items),
        )
    res_a = next(i for i in res_list if i.task_id == t_before.task_id)
    assert res_a.decision == "CLAIMED" and res_a.deduplicated is False and res_a.claimed_epoch == 1

    # Case B: crash after T2 COMMIT and before Kafka offset commit -> next consumer reuses Inbox
    with open_connection() as conn:
        t_after = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}r03_after",
                workflow_name="purchase_request",
                payload={"case": "after_t2_before_offset"},
                budget_limit=50000,
            ),
        )

    with KafkaProducerPublisher() as publisher:
        delivered_b = relay_once(relay_id="relay-r03-b", publisher=publisher, topic=test_env.topic)
        assert any(m.task_id == t_after.task_id for m in delivered_b)

    def crash_after_t2(_result: TakeoverResult) -> None:
        raise RuntimeError("simulated worker crash after T2 COMMIT and before offset commit")

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-crash-after",
        topic=test_env.topic,
    ) as c_crash_after:
        crashed_b = False
        deadline = time.time() + 10.0
        while time.time() < deadline and not crashed_b:
            try:
                c_crash_after.poll_once(timeout_ms=500, after_t2_commit_hook=crash_after_t2)
            except RuntimeError:
                crashed_b = True
        assert crashed_b is True

    # T2 already committed in PG even though Kafka offset was not committed
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, owner, epoch FROM task WHERE task_id = %s", (t_after.task_id,))
            assert cur.fetchone() == ("RUNNING", "worker-crash-after", 1)

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-recover-after",
        topic=test_env.topic,
    ) as c_recover_after:
        res_list_b = _poll_until(
            c_recover_after,
            predicate=lambda items: any(i.task_id == t_after.task_id for i in items),
        )
    res_b = next(i for i in res_list_b if i.task_id == t_after.task_id)
    assert res_b.decision == "CLAIMED" and res_b.deduplicated is True and res_b.claimed_epoch == 1


def test_r03_contiguous_partition_offset_commit(test_env: Pr2TestEnv) -> None:
    tracker = PartitionOffsetTracker()
    tp0 = TopicPartition(test_env.topic, 0)
    tp1 = TopicPartition(test_env.topic, 1)

    tracker.register(tp0, 10)
    tracker.register(tp0, 11)
    tracker.register(tp0, 12)
    tracker.register(tp1, 5)

    # Completing offset 11 and 12 before 10 must NOT advance partition 0
    assert tracker.mark_done(tp0, 11) is None
    assert tracker.mark_done(tp0, 12) is None
    assert tracker.mark_done(tp1, 5) == 6

    first_commit = tracker.drain_committable()
    assert tp0 not in first_commit
    assert first_commit[tp1].offset == 6

    # Once offset 10 completes, partition 0 advances contiguously to 13
    assert tracker.mark_done(tp0, 10) == 13
    second_commit = tracker.drain_committable()
    assert second_commit[tp0].offset == 13


# --- 4. R04: Stale Worker A Return -> All Writes Rejected After Worker B Takeover ---


def test_r04_stale_worker_return_all_writes_rejected(test_env: Pr2TestEnv) -> None:
    # Step 1: T1 accept -> Outbox relay -> Worker A claims START (dispatch_seq=1, epoch: 0 -> 1)
    with open_connection() as conn:
        accepted = accept_task(
            conn,
            AcceptRequest(
                tenant_id="tenant_acme",
                actor_id="actor_buyer",
                idempotency_key=f"{test_env.prefix}r04",
                workflow_name="purchase_request",
                payload={"sku": "DOCK-09", "qty": 4},
                budget_limit=200000,
            ),
        )

    with KafkaProducerPublisher() as publisher:
        start_delivered = relay_once(relay_id="relay-r04-1", publisher=publisher, topic=test_env.topic)
        assert any(m.task_id == accepted.task_id and m.op_type == "START" for m in start_delivered)

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-a",
        topic=test_env.topic,
        lease_ttl_seconds=60.0,
    ) as consumer_a:
        claimed_a = _poll_until(
            consumer_a,
            predicate=lambda items: any(
                i.task_id == accepted.task_id and i.decision == "CLAIMED" and i.claimed_epoch == 1
                for i in items
            ),
        )
        assert any(i.task_id == accepted.task_id and i.claimed_epoch == 1 for i in claimed_a)

    # Step 2: Worker A pauses renewal -> lease expires -> Recovery Controller schedules RECOVER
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

    with open_connection() as conn:
        scheduled = scan_and_schedule_recovery_once(conn, batch_size=20, retry_interval_seconds=15.0)
    matched_rec = [s for s in scheduled if s.task_id == accepted.task_id]
    assert len(matched_rec) == 1
    rec = matched_rec[0]
    assert rec.dispatch_seq == 2 and rec.expected_epoch == 1

    # Recovery controller only advances dispatch_seq; epoch remains 1 until Worker B takes over
    with open_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, owner, epoch, dispatch_seq FROM task WHERE task_id = %s", (accepted.task_id,))
            assert cur.fetchone() == ("RUNNING", "worker-a", 1, 2)

    # Step 3: Relay RECOVER -> Worker B takes over (epoch: 1 -> 2, owner=worker-b)
    with KafkaProducerPublisher() as publisher:
        rec_delivered = relay_once(relay_id="relay-r04-2", publisher=publisher, topic=test_env.topic)
        assert any(m.message_id == rec.message_id and m.op_type == "RECOVER" for m in rec_delivered)

    with WorkerConsumer(
        consumer_name=test_env.group,
        worker_id="worker-b",
        topic=test_env.topic,
        lease_ttl_seconds=60.0,
    ) as consumer_b:
        _poll_until(
            consumer_b,
            predicate=lambda items: any(
                i.task_id == accepted.task_id and i.decision == "CLAIMED" and i.claimed_epoch == 2
                for i in items
            ),
        )

    # Step 4: Stale Worker A resumes -> renew / stage write / terminal write all rejected (0 rows updated)
    with open_connection() as conn:
        assert renew_lease(conn, task_id=accepted.task_id, owner="worker-a", epoch=1) is False
        assert (
            record_stage_progress(
                conn,
                task_id=accepted.task_id,
                owner="worker-a",
                epoch=1,
                stage_name="stale_step",
                payload={"from": "worker-a"},
            )
            is False
        )
        assert (
            complete_task(
                conn,
                task_id=accepted.task_id,
                owner="worker-a",
                epoch=1,
                terminal_status="SUCCEEDED",
            )
            is False
        )

        # Redelivered stale dispatch round (dispatch_seq=1) with a new message_id must be IGNORED
        stale_round_res = takeover_task(
            conn,
            DispatchMessage(
                message_id=f"msg_stale_round_{uuid.uuid4().hex[:8]}",
                task_id=accepted.task_id,
                op_type="RECOVER",
                dispatch_seq=1,
                expected_epoch=1,
                payload={},
            ),
            consumer_name=test_env.group,
            worker_id="worker-a",
        )
        assert stale_round_res.decision == "IGNORED"
        assert stale_round_res.decision_reason == "dispatch_seq_mismatch"

        # Step 5: Current owner Worker B (epoch=2) still holds valid ownership and finishes cleanly
        assert renew_lease(conn, task_id=accepted.task_id, owner="worker-b", epoch=2) is True
        assert (
            record_stage_progress(
                conn,
                task_id=accepted.task_id,
                owner="worker-b",
                epoch=2,
                stage_name="approved_step",
                payload={"from": "worker-b"},
            )
            is True
        )
        assert (
            complete_task(
                conn,
                task_id=accepted.task_id,
                owner="worker-b",
                epoch=2,
                terminal_status="SUCCEEDED",
                payload={"result": "ok"},
            )
            is True
        )

        # Final PG audit: owner=worker-b, epoch=2, dispatch_seq=2, SUCCEEDED, last_event_seq=5
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, owner, epoch, dispatch_seq, last_event_seq FROM task WHERE task_id = %s",
                (accepted.task_id,),
            )
            assert cur.fetchone() == ("SUCCEEDED", "worker-b", 2, 2, 5)
            cur.execute(
                """
                SELECT event_seq, type, payload
                FROM event
                WHERE task_id = %s
                ORDER BY event_seq
                """,
                (accepted.task_id,),
            )
            evts = cur.fetchall()
            assert [e[1] for e in evts] == [
                "TASK_ACCEPTED",
                "TASK_CLAIMED",
                "TASK_CLAIMED",
                "STAGE_PROGRESS",
                "TASK_SUCCEEDED",
            ]
            assert evts[3][2]["owner"] == "worker-b" and evts[3][2]["epoch"] == 2
            assert evts[4][2]["owner"] == "worker-b" and evts[4][2]["epoch"] == 2
