from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg
from kafka import KafkaProducer

from runtime.config import get_dispatch_topic, get_kafka_bootstrap_servers
from runtime.db import open_connection


# --- 1. Contracts & Kafka Publisher ---


@dataclass(frozen=True)
class OutboxMessage:
    message_id: str
    task_id: str
    op_type: str
    dispatch_seq: int
    expected_epoch: int
    payload: dict[str, Any]
    claim_epoch: int


class KafkaPublisher(Protocol):
    def publish(self, topic: str, key: bytes, value: bytes) -> None: ...


class KafkaProducerPublisher:
    """Synchronous Kafka publisher waiting for broker persistence confirmation (acks=all)."""

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        *,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._timeout_seconds = timeout_seconds
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers or get_kafka_bootstrap_servers(),
            acks="all",
            retries=3,
        )

    def publish(self, topic: str, key: bytes, value: bytes) -> None:
        future = self._producer.send(topic, key=key, value=value)
        future.get(timeout=self._timeout_seconds)

    def close(self) -> None:
        self._producer.flush(timeout=self._timeout_seconds)
        self._producer.close(timeout=self._timeout_seconds)

    def __enter__(self) -> KafkaProducerPublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def serialize_outbox_message(msg: OutboxMessage) -> bytes:
    """Serialize an outbox record to JSON bytes; Kafka event_id carries outbox.message_id."""
    return json.dumps(
        {
            "event_id": msg.message_id,
            "task_id": msg.task_id,
            "op_type": msg.op_type,
            "dispatch_seq": msg.dispatch_seq,
            "expected_epoch": msg.expected_epoch,
            "payload": msg.payload,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


# --- 2. Short-Transaction Claim & Mark-Sent SQL ---


def claim_pending_outbox(
    conn: psycopg.Connection,
    *,
    relay_id: str,
    batch_size: int = 10,
    claim_ttl_seconds: float = 30.0,
) -> list[OutboxMessage]:
    """Claim due PENDING outbox rows in a short transaction using FOR UPDATE SKIP LOCKED."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH candidates AS (
                    SELECT message_id
                    FROM outbox
                    WHERE status = 'PENDING'
                      AND available_at <= now()
                      AND (claim_expires_at IS NULL OR claim_expires_at <= now())
                    ORDER BY available_at, created_at
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox AS o
                SET claimed_by = %s,
                    claim_epoch = o.claim_epoch + 1,
                    claim_expires_at = now() + (%s * interval '1 second')
                FROM candidates AS c
                WHERE o.message_id = c.message_id
                RETURNING
                    o.message_id,
                    o.task_id,
                    o.op_type,
                    o.dispatch_seq,
                    o.expected_epoch,
                    o.payload,
                    o.claim_epoch
                """,
                (batch_size, relay_id, claim_ttl_seconds),
            )
            rows = cur.fetchall()

    return [
        OutboxMessage(
            message_id=row[0],
            task_id=row[1],
            op_type=row[2],
            dispatch_seq=row[3],
            expected_epoch=row[4],
            payload=row[5],
            claim_epoch=row[6],
        )
        for row in rows
    ]


def mark_outbox_sent(
    conn: psycopg.Connection,
    *,
    message_id: str,
    relay_id: str,
    claim_epoch: int,
) -> bool:
    """Mark an outbox row SENT only if the caller still owns the matching claim_epoch."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox
                SET status = 'SENT',
                    sent_at = now()
                WHERE message_id = %s
                  AND status = 'PENDING'
                  AND claimed_by = %s
                  AND claim_epoch = %s
                RETURNING message_id
                """,
                (message_id, relay_id, claim_epoch),
            )
            return cur.fetchone() is not None


# --- 3. Single-Pass Relay Loop ---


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
    """Run one relay pass: claim in short tx -> publish outside tx -> mark SENT in short tx."""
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
        publisher.publish(
            target_topic,
            key=msg.task_id.encode("utf-8"),
            value=serialize_outbox_message(msg),
        )
        if after_kafka_send_hook is not None:
            after_kafka_send_hook(msg)

        with open_connection(database_url) as conn:
            if mark_outbox_sent(
                conn,
                message_id=msg.message_id,
                relay_id=relay_id,
                claim_epoch=msg.claim_epoch,
            ):
                delivered.append(msg)

    return delivered
