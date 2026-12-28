"""Worker 消费端与任务主权守护模块（PR2 核心；支持 PG 直连与 Kafka 双调度模式；第 5 段为 PR3 采购适配器）。

整体怎么干活（从拉调度消息到安全推进任务状态）：
1. 双模式消费调度（DispatchConsumer / PgOutboxConsumer / WorkerConsumer / create_worker_consumer）：
   - pg 模式（默认）：不依赖 Kafka，直接复用 outbox 的 FOR UPDATE SKIP LOCKED 抢单 -> 跑 T2 -> 标记 SENT；
   - kafka 模式（可选）：禁用 Kafka 自动提交，先记起跑位移 -> 跑 T2 -> 落盘后手动提交连续水位。
2. T2 原子接管（takeover_task）：锁住 task 行 -> 查 inbox 防重 -> 过 6 道检查 -> 抢下工牌并把 epoch + 1。
3. 落盘后手动提交位移（PartitionOffsetTracker）：Kafka 模式下只有前面连续做完才推水位，绝不跳号漏消息。
4. 执行期写库守卫（renew_lease / record_stage_progress / complete_task）：每次写库都核对工牌和 epoch，
   假死醒来的旧 Worker 一概被挡在门外。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

import psycopg
from psycopg.types.json import Jsonb

from runtime.config import (
    VALID_DISPATCH_MODES,
    get_dispatch_mode,
    get_dispatch_topic,
    get_kafka_bootstrap_servers,
)
from runtime.core.outbox_relay import (
    OutboxMessage,
    claim_pending_outbox,
    mark_outbox_sent,
)
from runtime.db import open_connection

if TYPE_CHECKING:
    from kafka import OffsetAndMetadata, TopicPartition

TERMINAL_STATUSES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED"})


# --- 1. 消息对象与拆包工具 ---


@dataclass(frozen=True)
class DispatchMessage:
    """装一条从 Kafka 拆出来的调度指令（只读对象）。"""
    message_id: str
    task_id: str
    op_type: str
    dispatch_seq: int
    expected_epoch: int
    payload: dict[str, Any]

    @property
    def kind(self) -> str:
        return self.op_type


@dataclass(frozen=True)
class TakeoverResult:
    """装一次 T2 接管的结果：有没有抢到（CLAIMED/IGNORED）、原因、新 epoch 以及是否命中去重。"""
    task_id: str
    message_id: str
    decision: str  # CLAIMED | IGNORED | DEFERRED
    decision_reason: str | None
    claimed_epoch: int | None
    deduplicated: bool

    @property
    def outcome(self) -> str:
        return self.decision

    @property
    def acquired_epoch(self) -> int | None:
        return self.claimed_epoch


def deserialize_dispatch_message(raw: bytes) -> DispatchMessage:
    """把 Kafka 送来的原始 JSON 字节拆成 DispatchMessage 对象。

    1. 按 UTF-8 解成字典。
    2. 把发件箱塞进来的 event_id 还原回 message_id，兼容读 kind/op_type，把序号转成整数。
    """
    data = json.loads(raw.decode("utf-8"))
    return DispatchMessage(
        message_id=data["event_id"],
        task_id=data["task_id"],
        op_type=data.get("kind") or data["op_type"],
        dispatch_seq=int(data["dispatch_seq"]),
        expected_epoch=int(data["expected_epoch"]),
        payload=data.get("payload", {}),
    )


def outbox_message_to_dispatch_message(msg: OutboxMessage) -> DispatchMessage:
    """将 PG outbox 抢出的 OutboxMessage 直接转为 DispatchMessage（供无 Kafka 的 PG 直连模式复用 T2）。"""
    return DispatchMessage(
        message_id=msg.message_id,
        task_id=msg.task_id,
        op_type=msg.kind,
        dispatch_seq=msg.dispatch_seq,
        expected_epoch=msg.expected_epoch,
        payload=msg.payload,
    )


def _new_event_id() -> str:
    """生成形如 `evt_<16位随机hex>` 的全局唯一事件 ID。"""
    return f"evt_{uuid.uuid4().hex[:16]}"


# --- 2. T2 原子接管短事务 ---


def takeover_task(
    conn: psycopg.Connection,
    msg: DispatchMessage,
    *,
    consumer_name: str,
    worker_id: str,
    lease_ttl_seconds: float = 30.0,
    before_t2_commit_hook: Callable[[], None] | None = None,
    after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
) -> TakeoverResult:
    """在一个 PG 短事务里完成 T2 去重和抢工牌接管，一共 6 步：

    1. 先锁 task 行排队：用 SELECT ... FOR UPDATE 锁住目标任务，把同任务的并发消息强行串行，
       顺手用 PG 服务端 now() 算好当前工牌有没有过期（lease_expired）。
    2. 锁内查 inbox 防重：查 (consumer_key, message_id) 有没有签收过；签收过就直接返回老结果
       并标 deduplicated=True，绝不重复把 epoch 加两次（靠 READ COMMITTED 看见刚提交的写入）。
    3. 过 6 道准入检查：依次看是否暂停恢复、是否已终态、dispatch_seq 对不对、epoch 对不对、
       START 是不是未启动无主状态、RECOVER 是不是在跑且工牌真的过期了。
    4. 抢占成功分支（CLAIMED）：同事务改 3 张表——更新 task（epoch+1、换 owner、发新租约和巡检时间、
       last_event_seq+1）、写 inbox 记签收、写 event 记 TASK_CLAIMED。
    5. 拒绝忽略分支（IGNORED）：不动 task 也不写 event，只在 inbox 记下 IGNORED 和具体拒绝原因。
    6. 提交前后测试钩子：COMMIT 前调 before_t2_commit_hook，真正落盘后调 after_t2_commit_hook（供 R03 测崩溃）。
    """
    with conn.transaction():
        with conn.cursor() as cur:
            # 1. 先锁目标 task 行，将同一任务的并发调度消息强制串行化
            cur.execute(
                """
                SELECT
                    tenant_id,
                    status,
                    epoch,
                    dispatch_seq,
                    owner,
                    recovery_paused,
                    execution_batch_id,
                    (lease_expires_at IS NULL OR lease_expires_at <= now()) AS lease_expired
                FROM task
                WHERE task_id = %s
                FOR UPDATE
                """,
                (msg.task_id,),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise LookupError(f"Task '{msg.task_id}' not found")

            (
                tenant_id,
                status,
                current_epoch,
                current_dispatch_seq,
                current_owner,
                recovery_paused,
                execution_batch_id,
                lease_expired,
            ) = task_row

            # 2. 在 task 行锁保护下查 inbox（READ COMMITTED 可见刚提交的并发写入）
            cur.execute(
                """
                SELECT outcome, outcome_reason, acquired_epoch
                FROM inbox
                WHERE consumer_key = %s AND message_id = %s
                """,
                (consumer_name, msg.message_id),
            )
            existing_inbox = cur.fetchone()
            if existing_inbox is not None:
                result = TakeoverResult(
                    task_id=msg.task_id,
                    message_id=msg.message_id,
                    decision=existing_inbox[0],
                    decision_reason=existing_inbox[1],
                    claimed_epoch=existing_inbox[2],
                    deduplicated=True,
                )
            else:
                # 3. 依次校验 START / RECOVER 的 6 道接管前置守卫
                ignore_reason: str | None = None
                if recovery_paused:
                    ignore_reason = "recovery_paused"
                elif status in TERMINAL_STATUSES:
                    ignore_reason = f"terminal_status:{status}"
                elif current_dispatch_seq != msg.dispatch_seq:
                    ignore_reason = "dispatch_seq_mismatch"
                elif current_epoch != msg.expected_epoch:
                    ignore_reason = "epoch_mismatch"
                elif msg.op_type == "START":
                    if status != "ACCEPTED" or current_owner is not None:
                        ignore_reason = "invalid_start_state"
                elif msg.op_type == "RECOVER":
                    if status not in {"RUNNING", "RECONCILING"} or not lease_expired:
                        ignore_reason = "lease_still_active_or_invalid_recover_state"
                else:
                    ignore_reason = f"unsupported_op_type:{msg.op_type}"

                if ignore_reason is None:
                    new_epoch = int(current_epoch) + 1
                    next_status = "RECONCILING" if status == "RECONCILING" else "RUNNING"
                    execution_entry = {
                        "type": msg.op_type,
                        "execution_batch_id": execution_batch_id,
                        "epoch": new_epoch,
                        "message_id": msg.message_id,
                        "dispatch_seq": msg.dispatch_seq,
                    }
                    cur.execute(
                        """
                        UPDATE task
                        SET status = %s,
                            owner = %s,
                            epoch = %s,
                            lease_expires_at = now() + (%s * interval '1 second'),
                            next_check_at = now() + (%s * interval '1 second'),
                            execution_entry = %s,
                            last_event_seq = last_event_seq + 1,
                            updated_at = now()
                        WHERE tenant_id = %s AND task_id = %s
                        RETURNING last_event_seq
                        """,
                        (
                            next_status,
                            worker_id,
                            new_epoch,
                            lease_ttl_seconds,
                            lease_ttl_seconds,
                            Jsonb(execution_entry),
                            tenant_id,
                            msg.task_id,
                        ),
                    )
                    next_seq = int(cur.fetchone()[0])

                    cur.execute(
                        """
                        INSERT INTO inbox (
                            consumer_key, message_id, tenant_id, task_id, dispatch_seq,
                            outcome, outcome_reason, acquired_epoch
                        )
                        VALUES (%s, %s, %s, %s, %s, 'CLAIMED', NULL, %s)
                        ON CONFLICT (consumer_key, message_id) DO NOTHING
                        """,
                        (
                            consumer_name,
                            msg.message_id,
                            tenant_id,
                            msg.task_id,
                            msg.dispatch_seq,
                            new_epoch,
                        ),
                    )
                    cur.execute(
                        """
                        INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                        VALUES (%s, %s, %s, %s, 'TASK_CLAIMED', %s)
                        """,
                        (
                            tenant_id,
                            msg.task_id,
                            next_seq,
                            _new_event_id(),
                            Jsonb(
                                {
                                    "owner": worker_id,
                                    "epoch": new_epoch,
                                    "op_type": msg.op_type,
                                    "message_id": msg.message_id,
                                }
                            ),
                        ),
                    )
                    result = TakeoverResult(
                        task_id=msg.task_id,
                        message_id=msg.message_id,
                        decision="CLAIMED",
                        decision_reason=None,
                        claimed_epoch=new_epoch,
                        deduplicated=False,
                    )
                else:
                    cur.execute(
                        """
                        INSERT INTO inbox (
                            consumer_key, message_id, tenant_id, task_id, dispatch_seq,
                            outcome, outcome_reason, acquired_epoch
                        )
                        VALUES (%s, %s, %s, %s, %s, 'IGNORED', %s, NULL)
                        ON CONFLICT (consumer_key, message_id) DO NOTHING
                        """,
                        (
                            consumer_name,
                            msg.message_id,
                            tenant_id,
                            msg.task_id,
                            msg.dispatch_seq,
                            ignore_reason,
                        ),
                    )
                    result = TakeoverResult(
                        task_id=msg.task_id,
                        message_id=msg.message_id,
                        decision="IGNORED",
                        decision_reason=ignore_reason,
                        claimed_epoch=None,
                        deduplicated=False,
                    )

            if before_t2_commit_hook is not None:
                before_t2_commit_hook()

    if after_t2_commit_hook is not None:
        after_t2_commit_hook(result)

    return result


# --- 3. 活着的 Worker 续命与带工牌核对的写库（防假死旧 Worker 乱写） ---


def renew_lease(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    lease_ttl_seconds: float = 30.0,
) -> bool:
    """给当前干活的 Worker 续工牌（过 6 道核对，假死醒来的旧 Worker 直接被拒）。

    1. 核对 task_id、RUNNING、未暂停、owner、epoch 且当前工牌未过期（lease_expires_at > now()）。
    2. 全对上就把 lease_expires_at 和 next_check_at 一起往后延并返回 True；已失权返回 False。
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET lease_expires_at = now() + (%s * interval '1 second'),
                    next_check_at = now() + (%s * interval '1 second'),
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING task_id
                """,
                (lease_ttl_seconds, lease_ttl_seconds, task_id, owner, epoch),
            )
            return cur.fetchone() is not None


def record_stage_progress(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    stage_name: str,
    payload: dict[str, Any] | None = None,
) -> bool:
    """记一条 STAGE_PROGRESS 阶段进度事件（同样核对工牌和 epoch，防旧 Worker 写脏流水）。

    1. 先在短事务里过 6 道核对把 task.last_event_seq + 1 并拿回新序号；没改中说明已失权，直接返回 False。
    2. 同事务用这个连续递增的序号往 event 表插一条进度记录，返回 True。
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING tenant_id, last_event_seq
                """,
                (task_id, owner, epoch),
            )
            row = cur.fetchone()
            if row is None:
                return False
            tenant_id, next_seq = str(row[0]), int(row[1])

            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                VALUES (%s, %s, %s, %s, 'STAGE_PROGRESS', %s)
                """,
                (
                    tenant_id,
                    task_id,
                    next_seq,
                    _new_event_id(),
                    Jsonb(
                        {
                            "owner": owner,
                            "epoch": epoch,
                            "stage": stage_name,
                            "data": payload or {},
                        }
                    ),
                ),
            )
            return True


def complete_task(
    conn: psycopg.Connection,
    *,
    task_id: str,
    owner: str,
    epoch: int,
    terminal_status: str = "SUCCEEDED",
    payload: dict[str, Any] | None = None,
    terminal_reason: str | None = None,
) -> bool:
    """把运行中的任务收尾改成终态并落终态事件（核对工牌和 epoch，防旧 Worker 乱改终态）。

    1. 进事务前先检查终态必须合法（SUCCEEDED/FAILED/CANCELLED），非法直接抛错。
    2. 短事务里过 6 道核对把 task 改成终态、按需写 terminal_reason 并把 last_event_seq + 1；已失权返回 False。
    3. 同事务往 event 表补一条 TASK_<终态> 记录，返回 True。
    """
    if terminal_status not in TERMINAL_STATUSES:
        raise ValueError(f"Unsupported terminal_status: {terminal_status}")

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE task
                SET status = %s,
                    terminal_reason = COALESCE(%s, terminal_reason),
                    last_event_seq = last_event_seq + 1,
                    updated_at = now()
                WHERE task_id = %s
                  AND status = 'RUNNING'
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                RETURNING tenant_id, last_event_seq
                """,
                (terminal_status, terminal_reason, task_id, owner, epoch),
            )
            row = cur.fetchone()
            if row is None:
                return False
            tenant_id, next_seq = str(row[0]), int(row[1])

            cur.execute(
                """
                INSERT INTO event (tenant_id, task_id, event_seq, event_id, type, payload)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    tenant_id,
                    task_id,
                    next_seq,
                    _new_event_id(),
                    f"TASK_{terminal_status}",
                    Jsonb({"owner": owner, "epoch": epoch, "data": payload or {}}),
                ),
            )
            return True


# --- 4. 防跳号的位移记账本与手动提交 Kafka 消费者 ---


class PartitionOffsetTracker:
    """按 Kafka 分区独立记账的位移本：前面有没做完的消息就扣住水位，绝不跳号提前提交。

    1. register          : 登记每个分区这批消息的最小起始位移（起跑线）。
    2. mark_done         : 某条做完就划掉；只有从起跑线开始连续都没缺口，才把可提交水位往后推。
    3. drain_committable : 取出本批能安全提交给 Kafka 的水位字典，并清空暂存区。
    """

    def __init__(self) -> None:
        self._next_expected: dict[TopicPartition, int] = {}
        self._completed: dict[TopicPartition, set[int]] = {}
        self._committable: dict[TopicPartition, int] = {}

    def register(self, tp: TopicPartition, offset: int) -> None:
        """给这个分区记下最小起跑位移，并准备好已完成集合。"""
        if tp not in self._next_expected or offset < self._next_expected[tp]:
            self._next_expected[tp] = offset
        self._completed.setdefault(tp, set())

    def mark_done(self, tp: TopicPartition, offset: int) -> int | None:
        """记一条消息完工；只要起跑线往后连成片了就顺推水位并返回新水位，前面有缺口就返回 None。"""
        if tp not in self._next_expected:
            self.register(tp, offset)
        completed = self._completed[tp]
        completed.add(offset)

        advanced = False
        nxt = self._next_expected[tp]
        while nxt in completed:
            completed.remove(nxt)
            nxt += 1
            advanced = True

        if advanced:
            self._next_expected[tp] = nxt
            self._committable[tp] = nxt
            return nxt
        return None

    def drain_committable(self) -> dict[TopicPartition, OffsetAndMetadata]:
        """打包拿出这次可以安全刷给 Kafka 的位移，同时清空缓存避免重复提交。"""
        from kafka import OffsetAndMetadata

        offsets = {
            tp: OffsetAndMetadata(offset, "")
            for tp, offset in self._committable.items()
        }
        self._committable.clear()
        return offsets


class DispatchConsumer(Protocol):
    """统一调度消费协议：上层 Worker 无需关心底层走单 PG 队列还是 Kafka。"""

    def poll_once(
        self,
        *,
        timeout_ms: int = 1000,
        max_records: int = 10,
        before_t2_commit_hook: Callable[[], None] | None = None,
        after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
    ) -> list[TakeoverResult]: ...

    def close(self) -> None: ...

    def __enter__(self) -> DispatchConsumer: ...

    def __exit__(self, *_: object) -> None: ...


class PgOutboxConsumer:
    """无 Kafka 的单 PG 直连消费器：直接从 outbox 跳锁抢单 -> 跑 T2 接管 -> 确认落盘后标 SENT。

    1. 零 Kafka 依赖：本地开发、轻量业务接入与中小规模部署只需一个 PostgreSQL 即可跑通完整 Runtime。
    2. 三段短事务闭环：
       - 短事务 1：复用 claim_pending_outbox（FOR UPDATE SKIP LOCKED + 认领租约）抢一批待发或超时消息；
       - 短事务 2：逐条转成 DispatchMessage 直接调 takeover_task（照样走 inbox 去重、6 道准入与 epoch 递增）；
       - 短事务 3：确认 T2 落盘后调 mark_outbox_sent 核对 claim_generation 标成 SENT（分区/位移留空）。
    3. 崩溃容错不变：若 T2 提交后崩在标 SENT 之前，等 claim_expires_at 过期会被其他 Worker 捞回并由 inbox 去重。
    """

    def __init__(
        self,
        *,
        consumer_name: str,
        worker_id: str,
        lease_ttl_seconds: float = 30.0,
        claim_ttl_seconds: float = 30.0,
        database_url: str | None = None,
    ) -> None:
        self.consumer_name = consumer_name
        self.worker_id = worker_id
        self.lease_ttl_seconds = lease_ttl_seconds
        self.claim_ttl_seconds = claim_ttl_seconds
        self.database_url = database_url

    def poll_once(
        self,
        *,
        timeout_ms: int = 1000,
        max_records: int = 10,
        before_t2_commit_hook: Callable[[], None] | None = None,
        after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
        after_t2_before_ack_hook: Callable[[OutboxMessage, TakeoverResult], None] | None = None,
    ) -> list[TakeoverResult]:
        """跑一轮单 PG 消费闭环：抢 outbox -> 跑 T2 接管 -> 回写 outbox 为 SENT。"""
        del timeout_ms  # 保持与 WorkerConsumer.poll_once 签名一致；PG 轮询由外层控制间隔
        with open_connection(self.database_url) as conn:
            claimed = claim_pending_outbox(
                conn,
                relay_id=self.worker_id,
                batch_size=max_records,
                claim_ttl_seconds=self.claim_ttl_seconds,
            )

        results: list[TakeoverResult] = []
        for outbox_msg in claimed:
            dispatch_msg = outbox_message_to_dispatch_message(outbox_msg)
            with open_connection(self.database_url) as conn:
                res = takeover_task(
                    conn,
                    dispatch_msg,
                    consumer_name=self.consumer_name,
                    worker_id=self.worker_id,
                    lease_ttl_seconds=self.lease_ttl_seconds,
                    before_t2_commit_hook=before_t2_commit_hook,
                    after_t2_commit_hook=after_t2_commit_hook,
                )
            results.append(res)
            if after_t2_before_ack_hook is not None:
                after_t2_before_ack_hook(outbox_msg, res)

            with open_connection(self.database_url) as conn:
                mark_outbox_sent(
                    conn,
                    message_id=outbox_msg.message_id,
                    relay_id=self.worker_id,
                    claim_generation=outbox_msg.claim_generation,
                    broker_partition=None,
                    broker_offset=None,
                )

        return results

    def close(self) -> None:
        return None

    def __enter__(self) -> PgOutboxConsumer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class WorkerConsumer:
    """关掉自动提交的 Kafka 消费者：把拉消息、T2 落盘、手动提交位移串成闭环。

    1. 开机装配：把 consumer_name 同时当作 Kafka 消费组名和 inbox.consumer_key，锁死 enable_auto_commit=False。
    2. poll_once：拉一批消息先记下全部起跑位移 -> 逐条开短连接跑 T2 -> 确认落盘才报完工 -> 最后统一手动 commit。
    3. 优雅退出：配合 with 使用，退出时自动关闭 Kafka 连接。
    """

    def __init__(
        self,
        *,
        consumer_name: str,
        worker_id: str,
        topic: str | None = None,
        bootstrap_servers: str | None = None,
        lease_ttl_seconds: float = 30.0,
        database_url: str | None = None,
    ) -> None:
        from kafka import KafkaConsumer

        self.consumer_name = consumer_name
        self.worker_id = worker_id
        self.lease_ttl_seconds = lease_ttl_seconds
        self.database_url = database_url
        self.tracker = PartitionOffsetTracker()
        self._consumer = KafkaConsumer(
            topic or get_dispatch_topic(),
            bootstrap_servers=bootstrap_servers or get_kafka_bootstrap_servers(),
            group_id=consumer_name,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

    def poll_once(
        self,
        *,
        timeout_ms: int = 1000,
        max_records: int = 10,
        before_t2_commit_hook: Callable[[], None] | None = None,
        after_t2_commit_hook: Callable[[TakeoverResult], None] | None = None,
    ) -> list[TakeoverResult]:
        """跑一轮消费闭环：拉消息 -> 记起跑位移 -> 逐条短连接跑 T2 -> 落盘后手动交位移。

        1. poll 拉回各分区消息，先把本批所有 offset 记进 tracker 锚定起跑线。
        2. 逐条拆包，每条单独开一次短连接跑 takeover_task，确认落盘后再调 mark_done（防没落库就交位移）。
        3. 从 tracker 拿出已连续推进的水位，调用 commit() 手动提交给 Kafka，返回本批接管结果。
        """
        polled = self._consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
        results: list[TakeoverResult] = []

        for tp, records in polled.items():
            for rec in records:
                self.tracker.register(tp, rec.offset)
            for rec in records:
                msg = deserialize_dispatch_message(rec.value)
                with open_connection(self.database_url) as conn:
                    res = takeover_task(
                        conn,
                        msg,
                        consumer_name=self.consumer_name,
                        worker_id=self.worker_id,
                        lease_ttl_seconds=self.lease_ttl_seconds,
                        before_t2_commit_hook=before_t2_commit_hook,
                        after_t2_commit_hook=after_t2_commit_hook,
                    )
                results.append(res)
                self.tracker.mark_done(tp, rec.offset)

        to_commit = self.tracker.drain_committable()
        if to_commit:
            self._consumer.commit(offsets=to_commit)

        return results

    def close(self) -> None:
        self._consumer.close()

    def __enter__(self) -> WorkerConsumer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def create_worker_consumer(
    *,
    consumer_name: str,
    worker_id: str,
    dispatch_mode: str | None = None,
    topic: str | None = None,
    bootstrap_servers: str | None = None,
    lease_ttl_seconds: float = 30.0,
    claim_ttl_seconds: float = 30.0,
    database_url: str | None = None,
) -> DispatchConsumer:
    """按 DISPATCH_MODE（默认 pg，可选 kafka）统一创建调度消费器。"""
    mode = (dispatch_mode if dispatch_mode is not None else get_dispatch_mode()).strip().lower()
    if mode not in VALID_DISPATCH_MODES:
        raise ValueError(
            f"Invalid dispatch_mode={mode!r}; expected one of {sorted(VALID_DISPATCH_MODES)}"
        )
    if mode == "pg":
        return PgOutboxConsumer(
            consumer_name=consumer_name,
            worker_id=worker_id,
            lease_ttl_seconds=lease_ttl_seconds,
            claim_ttl_seconds=claim_ttl_seconds,
            database_url=database_url,
        )
    return WorkerConsumer(
        consumer_name=consumer_name,
        worker_id=worker_id,
        topic=topic,
        bootstrap_servers=bootstrap_servers,
        lease_ttl_seconds=lease_ttl_seconds,
        database_url=database_url,
    )


# --- 5. PR3 采购工作流执行适配器（串起校验 -> 导入快照 -> 跑图 T3-T5 -> 发快照 T6 -> 推终态） ---


@dataclass(frozen=True)
class PurchaseExecutionResult:
    """采购任务单轮执行结束后的回执对象（任务终态/暂停态、单号、快照号、是否从快照续跑）。"""
    task_id: str
    owner: str
    epoch: int
    thread_id: str
    task_status: str  # SUCCEEDED | RECONCILING | PAUSED
    operation_id: str | None
    order_no: str | None
    checkpoint_ref: str | None
    resumed_from_bundle: bool


def execute_purchase_task(
    *,
    task_id: str,
    owner: str,
    epoch: int,
    business_client: Any,
    database_url: str | None = None,
    interrupt_before: list[str] | None = None,
    initial_order_status: str = "SUBMITTED",
    drop_response_after_commit: bool = False,
    skip_publish_bundle: bool = False,
) -> PurchaseExecutionResult:
    """在已抢到的 (owner, epoch) 有效工牌下驱动整条采购图执行，一共 5 步：

    1. 核对工牌拿配置：开短连接按 6 道条件核对有效执行权，取出 workflow_version、业务入参和已有 valid_snapshot_id（失权抛 OwnershipLostError）。
    2. 决定首跑还是从获准快照续跑：建新代际独立 thread_id（task_id:epoch-N）；若存在已发布且带未完节点的快照，验真后灌入新线程接着 invoke(None)，否则从初始入参首跑。
    3. 图内执行 T3-T5：并行跑 quote + compliance_check，再进 create_purchase_request 走 ledger 幂等下单或对账。
    4. T6 发布不可变恢复快照：从本代际线程导出新快照，开短连接调 publish_checkpoint_bundle 推进 task.valid_snapshot_id（失权抛错）。
    5. 收敛终态并返回回执：图已走完且外部操作 SUCCEEDED 时调 complete_task 推至 SUCCEEDED；若在对账中返 RECONCILING，否则返 PAUSED。
    """
    from runtime.core.ledger import ACTIVE_LEDGER_TASK_STATUSES, OwnershipLostError
    from runtime.purchase.graph import (
        build_purchase_graph,
        build_recovery_bundle,
        epoch_thread_id,
        import_bundle_to_epoch_thread,
        load_checkpoint_bundle,
        open_checkpointer,
        publish_checkpoint_bundle,
    )

    with open_connection(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, workflow_version, payload, valid_snapshot_id
                FROM task
                WHERE task_id = %s
                  AND status = ANY(%s)
                  AND recovery_paused = FALSE
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                """,
                (task_id, list(ACTIVE_LEDGER_TASK_STATUSES), owner, epoch),
            )
            task_row = cur.fetchone()
            if task_row is None:
                raise OwnershipLostError(
                    f"Cannot execute task={task_id}: ownership/lease invalid for owner={owner}, epoch={epoch}"
                )
            _, workflow_version, task_payload, existing_snapshot_id = task_row

    thread_id = epoch_thread_id(task_id, epoch)
    config = {"configurable": {"thread_id": thread_id}}
    resumed_from_bundle = False

    with open_checkpointer(database_url) as checkpointer:
        graph = build_purchase_graph(
            checkpointer=checkpointer,
            business_client=business_client,
            database_url=database_url,
            initial_order_status=initial_order_status,
            drop_response_after_commit=drop_response_after_commit,
            interrupt_before=interrupt_before,
        )

        initial_state = {
            "task_id": task_id,
            "owner": owner,
            "epoch": epoch,
            "sku": task_payload["sku"],
            "qty": int(task_payload["qty"]),
        }

        if existing_snapshot_id:
            with open_connection(database_url) as conn:
                bundle = load_checkpoint_bundle(
                    conn,
                    bundle_id=existing_snapshot_id,
                    expected_task_id=task_id,
                    expected_graph_version=workflow_version,
                )
            next_in_bundle = list(bundle.state_snapshot.get("next_nodes", []))
            if next_in_bundle:
                import_bundle_to_epoch_thread(
                    graph=graph,
                    bundle=bundle,
                    new_owner=owner,
                    new_epoch=epoch,
                )
                resumed_from_bundle = True
                graph.invoke(None, config=config)
            else:
                graph.invoke(initial_state, config=config)
        else:
            graph.invoke(initial_state, config=config)

        snapshot = graph.get_state(config)
        values = dict(snapshot.values or {})
        next_nodes = list(snapshot.next or [])

        published_ref = existing_snapshot_id
        if not skip_publish_bundle:
            new_bundle = build_recovery_bundle(graph=graph, task_id=task_id, epoch=epoch)
            with open_connection(database_url) as conn:
                ok_pub = publish_checkpoint_bundle(conn, bundle=new_bundle, owner=owner, epoch=epoch)
            if not ok_pub:
                raise OwnershipLostError(
                    f"Failed to publish recovery snapshot for task={task_id}, owner={owner}, epoch={epoch}"
                )
            published_ref = new_bundle.snapshot_id

    op_status = values.get("op_status")
    order_no = values.get("order_no")
    operation_id = values.get("operation_id")

    if not next_nodes and op_status == "SUCCEEDED":
        with open_connection(database_url) as conn:
            ok_done = complete_task(
                conn,
                task_id=task_id,
                owner=owner,
                epoch=epoch,
                terminal_status="SUCCEEDED",
                payload={"order_no": order_no, "operation_id": operation_id},
            )
        if not ok_done:
            raise OwnershipLostError(
                f"Failed to complete task={task_id} for owner={owner}, epoch={epoch}"
            )
        final_status = "SUCCEEDED"
    elif op_status == "RECONCILING":
        final_status = "RECONCILING"
    else:
        final_status = "PAUSED"

    return PurchaseExecutionResult(
        task_id=task_id,
        owner=owner,
        epoch=epoch,
        thread_id=thread_id,
        task_status=final_status,
        operation_id=operation_id,
        order_no=order_no,
        checkpoint_ref=published_ref,
        resumed_from_bundle=resumed_from_bundle,
    )
