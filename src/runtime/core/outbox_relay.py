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
    def publish(self, topic: str, key: bytes, value: bytes) -> tuple[int, int] | None: ...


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
    """Serialize an outbox record to JSON bytes; Kafka event_id carries outbox.message_id."""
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


# --- 2. Short-Transaction Claim & Mark-Sent SQL ---


def claim_pending_outbox(
    conn: psycopg.Connection,
    *,
    relay_id: str,
    batch_size: int = 10,
    claim_ttl_seconds: float = 30.0,
) -> list[OutboxMessage]:
    """Claim due PENDING rows first, then expired CLAIMED rows if batch_size is not filled.

    Splitting into two single-predicate queries guarantees PostgreSQL uses partial indexes
    idx_outbox_pending_due and idx_outbox_claimed_expired instead of BitmapOr + Sort.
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
    """Mark an outbox row SENT only if the caller still owns the matching CLAIMED generation."""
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
