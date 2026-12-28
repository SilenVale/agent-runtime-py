"""Outbox 发件箱搬运工（PR2：把 PG outbox 里的待发任务安全送到 Kafka）。

整体怎么干活（两阶段，不占着数据库连接发 Kafka）：
1. 短事务 1（claim_pending_outbox）：从 PG 抢一批待发消息改成 CLAIMED，立刻提交并关连接。
2. 事务外发 Kafka（KafkaProducerPublisher）：用 task_id 当分区键发给 Kafka，同步等全副本确认落盘。
3. 短事务 2（mark_outbox_sent）：重新连 PG，核对认领人和代际号没错后改成 SENT 并记下分区和位移。

文件里的主要角色：
- OutboxMessage / KafkaPublisher / KafkaProducerPublisher / serialize_outbox_message：
  装消息的对象、发送接口、同步发 Kafka 的实现、以及转成 JSON 字节的工具。
- claim_pending_outbox / mark_outbox_sent：抢消息和标已发送的 2 个短事务 SQL 函数。
- relay_once：把上面 3 步串起来跑一轮的主入口。
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg

from runtime.config import get_dispatch_topic, get_kafka_bootstrap_servers
from runtime.db import open_connection


# --- 1. 消息对象、Kafka 发送器与打包成 JSON ---


@dataclass(frozen=True)
class OutboxMessage:
    """装一条被 Relay 领出来的待发消息（只读对象）。"""
    message_id: str
    tenant_id: str
    task_id: str
    kind: str
    dispatch_seq: int
    expected_epoch: int
    execution_batch_id: str
    payload: dict[str, Any]
    claim_generation: int

    @property
    def op_type(self) -> str:
        return self.kind

    @property
    def claim_epoch(self) -> int:
        return self.claim_generation


class KafkaPublisher(Protocol):
    """发送接口约定：生产接真 Kafka，测试可换成假发送器方便模拟故障。"""
    def publish(self, topic: str, key: bytes, value: bytes) -> tuple[int, int] | None: ...


class KafkaProducerPublisher:
    """真 Kafka 发送器：发完必须同步等 Kafka 确认落盘（acks=all），绝不发完就不管。

    1. 开机装配：连上 Kafka（默认 9092），锁死 acks="all" 和 retries=3。
    2. 发消息：publish() 发出后立刻用 future.get() 等回执，拿到真实 (partition, offset) 再返回。
    3. 收尾关闭：配合 with 使用，退出时先把缓冲刷完（flush）再关闭连接。
    """

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        *,
        timeout_seconds: float = 10.0,
    ) -> None:
        from kafka import KafkaProducer

        self._timeout_seconds = timeout_seconds
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers or get_kafka_bootstrap_servers(),
            acks="all",
            retries=3,
        )

    def publish(self, topic: str, key: bytes, value: bytes) -> tuple[int, int]:
        future = self._producer.send(topic, key=key, value=value)
        metadata = future.get(timeout=self._timeout_seconds)
        return int(metadata.partition), int(metadata.offset)

    def close(self) -> None:
        self._producer.flush(timeout=self._timeout_seconds)
        self._producer.close(timeout=self._timeout_seconds)

    def __enter__(self) -> KafkaProducerPublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def serialize_outbox_message(msg: OutboxMessage) -> bytes:
    """把一条 OutboxMessage 打包成发往 Kafka 的 JSON 字节流。

    1. 把 msg.message_id 放进 event_id 字段（下游 Worker 会拿它写 inbox 去重）。
    2. 同时带上 kind 和旧别名 op_type，按键排序转成紧凑 UTF-8 字节返回。
    """
    return json.dumps(
        {
            "event_id": msg.message_id,
            "tenant_id": msg.tenant_id,
            "task_id": msg.task_id,
            "kind": msg.kind,
            "op_type": msg.kind,
            "dispatch_seq": msg.dispatch_seq,
            "expected_epoch": msg.expected_epoch,
            "execution_batch_id": msg.execution_batch_id,
            "payload": msg.payload,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


# --- 2. 抢待发消息与标已发送（两个短事务 SQL） ---


def claim_pending_outbox(
    conn: psycopg.Connection,
    *,
    relay_id: str,
    batch_size: int = 10,
    claim_ttl_seconds: float = 30.0,
) -> list[OutboxMessage]:
    """在一个短事务里抢一批待发消息：优先领 PENDING，数量不够再接管超时的 CLAIMED。

    1. 先领到期的 PENDING 行：用 FOR UPDATE SKIP LOCKED 跳过别的 Relay 正在锁的行，
       同一条 SQL 直接改成 CLAIMED、写上认领人、把代际号和尝试次数各 +1、发一张限时工牌（claim_expires_at）。
    2. 如果没凑满 batch_size，再补捞工牌已过期的 CLAIMED 僵尸行（说明上一个 Relay 领完崩了），
       同样换主并把代际号 +1 重新发。
    3. 为什么拆成两条 SQL 而不写成一个 OR：写成 OR 会让 PG 没法直接顺着排好序的索引拿前 N 条
       （退化成合并位图再额外排序）；拆开后分别精准命中 PENDING 和 CLAIMED 两个小索引，彻底绕开历史 SENT 行。
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH candidates AS (
                    SELECT message_id
                    FROM outbox
                    WHERE status = 'PENDING'
                      AND available_at <= now()
                    ORDER BY available_at, created_at
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox AS o
                SET status = 'CLAIMED',
                    claimed_by = %s,
                    claim_generation = o.claim_generation + 1,
                    claim_expires_at = now() + (%s * interval '1 second'),
                    attempts = o.attempts + 1
                FROM candidates AS c
                WHERE o.message_id = c.message_id
                RETURNING
                    o.message_id,
                    o.tenant_id,
                    o.task_id,
                    o.kind,
                    o.dispatch_seq,
                    o.expected_epoch,
                    o.execution_batch_id,
                    o.payload,
                    o.claim_generation
                """,
                (batch_size, relay_id, claim_ttl_seconds),
            )
            rows = list(cur.fetchall())

            remaining = batch_size - len(rows)
            if remaining > 0:
                cur.execute(
                    """
                    WITH expired AS (
                        SELECT message_id
                        FROM outbox
                        WHERE status = 'CLAIMED'
                          AND claim_expires_at <= now()
                        ORDER BY claim_expires_at
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE outbox AS o
                    SET status = 'CLAIMED',
                        claimed_by = %s,
                        claim_generation = o.claim_generation + 1,
                        claim_expires_at = now() + (%s * interval '1 second'),
                        attempts = o.attempts + 1
                    FROM expired AS e
                    WHERE o.message_id = e.message_id
                    RETURNING
                        o.message_id,
                        o.tenant_id,
                        o.task_id,
                        o.kind,
                        o.dispatch_seq,
                        o.expected_epoch,
                        o.execution_batch_id,
                        o.payload,
                        o.claim_generation
                    """,
                    (remaining, relay_id, claim_ttl_seconds),
                )
                rows.extend(cur.fetchall())

    return [
        OutboxMessage(
            message_id=row[0],
            tenant_id=row[1],
            task_id=row[2],
            kind=row[3],
            dispatch_seq=int(row[4]),
            expected_epoch=int(row[5]),
            execution_batch_id=row[6],
            payload=row[7],
            claim_generation=int(row[8]),
        )
        for row in rows
    ]


def mark_outbox_sent(
    conn: psycopg.Connection,
    *,
    message_id: str,
    relay_id: str,
    claim_generation: int,
    broker_partition: int | None = None,
    broker_offset: int | None = None,
) -> bool:
    """在短事务里把发完的消息改成 SENT，并写回 Kafka 给的分区和位移凭证。

    1. 更新条件死守 status='CLAIMED' + claimed_by + claim_generation 全部对得上，
       防止卡顿超时后醒来的老 Relay 把新 Relay 的状态覆盖掉。
    2. 对得上就改成 SENT、清空认领人和过期时间、记下 sent_at/分区/位移并返回 True；
       已经被别人接管时改不到任何行，直接返回 False。
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox
                SET status = 'SENT',
                    sent_at = now(),
                    claimed_by = NULL,
                    claim_expires_at = NULL,
                    broker_partition = %s,
                    broker_offset = %s
                WHERE message_id = %s
                  AND status = 'CLAIMED'
                  AND claimed_by = %s
                  AND claim_generation = %s
                RETURNING message_id
                """,
                (broker_partition, broker_offset, message_id, relay_id, claim_generation),
            )
            return cur.fetchone() is not None


# --- 3. 跑一轮完整搬运的主入口 ---


def relay_once(
    *,
    relay_id: str,
    publisher: KafkaPublisher,
    topic: str | None = None,
    batch_size: int = 10,
    claim_ttl_seconds: float = 30.0,
    database_url: str | None = None,
    after_kafka_send_hook: Callable[[OutboxMessage], None] | None = None,
) -> list[OutboxMessage]:
    """把“抢消息 -> 关连接发 Kafka -> 标已发送”串起来跑一轮。

    1. 短事务 1：借短连接调 claim_pending_outbox 抢一批消息改成 CLAIMED，提交后立刻关数据库连接。
    2. 事务外发 Kafka：手里不占数据库连接和锁，拿 task_id 当分区键同步发给 Kafka 并拿到 (分区, 位移)；
       紧接着触发可选的 after_kafka_send_hook（专供 R02 测试模拟“发完 Kafka 但标 SENT 前崩了”）。
    3. 短事务 2：重开短连接调 mark_outbox_sent 核对代际号回写 SENT，把真正确认落盘的消息返回。
    """
    target_topic = topic or get_dispatch_topic()

    with open_connection(database_url) as conn:
        claimed = claim_pending_outbox(
            conn,
            relay_id=relay_id,
            batch_size=batch_size,
            claim_ttl_seconds=claim_ttl_seconds,
        )

    delivered: list[OutboxMessage] = []
    for msg in claimed:
        pub_result = publisher.publish(
            target_topic,
            key=msg.task_id.encode("utf-8"),
            value=serialize_outbox_message(msg),
        )
        broker_partition, broker_offset = pub_result if pub_result is not None else (None, None)
        if after_kafka_send_hook is not None:
            after_kafka_send_hook(msg)

        with open_connection(database_url) as conn:
            if mark_outbox_sent(
                conn,
                message_id=msg.message_id,
                relay_id=relay_id,
                claim_generation=msg.claim_generation,
                broker_partition=broker_partition,
                broker_offset=broker_offset,
            ):
                delivered.append(msg)

    return delivered
