from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from psycopg.types.json import Jsonb

from runtime.db import open_connection


# --- 1. Contracts & Exceptions ---


@dataclass(frozen=True)
class PurchaseOrderResult:
    order_no: str
    operation_id: str
    status: str  # ACCEPTED | SUBMITTED | FAILED
    payload: dict[str, Any]
    created: bool = False


class PurchaseParamsConflictError(Exception):
    """Raised when the same operation_id is submitted to the purchase system with different params."""


class PurchaseResponseLostError(Exception):
    """Raised in fault-injection mode after T4 commits to simulate a lost HTTP response."""

    def __init__(self, order_no: str, operation_id: str) -> None:
        self.order_no = order_no
        self.operation_id = operation_id
        super().__init__(
            f"Simulated response loss after T4 commit for order_no={order_no}, operation_id={operation_id}"
        )


def _compute_params_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# --- 2. Isolated T4 Idempotent Purchase Service ---


class MockPurchaseService:
    """Simulates an external purchase system with its own independent DB connections & T4 transactions."""

    def __init__(self, database_url: str | None = None) -> None:
        self.database_url = database_url
        self.create_call_count = 0
        self.query_call_count = 0

    def create_purchase_request(
        self,
        *,
        operation_id: str,
        payload: dict[str, Any],
        initial_status: str = "SUBMITTED",
        drop_response_after_commit: bool = False,
    ) -> PurchaseOrderResult:
        """Idempotently persist a purchase order in an isolated T4 transaction keyed by operation_id."""
        if initial_status not in {"ACCEPTED", "SUBMITTED"}:
            raise ValueError(f"Unsupported initial_status: {initial_status}")

        self.create_call_count += 1
        params_hash = _compute_params_hash(payload)
        candidate_order_no = f"PR-{uuid.uuid4().hex[:8].upper()}"

        with open_connection(self.database_url) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO purchase_orders (order_no, operation_id, params_hash, status, payload)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (operation_id) DO NOTHING
                        RETURNING order_no, status, payload
                        """,
                        (candidate_order_no, operation_id, params_hash, initial_status, Jsonb(payload)),
                    )
                    inserted = cur.fetchone()
                    if inserted is not None:
                        result = PurchaseOrderResult(
                            order_no=inserted[0],
                            operation_id=operation_id,
                            status=inserted[1],
                            payload=inserted[2],
                            created=True,
                        )
                    else:
                        cur.execute(
                            """
                            SELECT order_no, params_hash, status, payload
                            FROM purchase_orders
                            WHERE operation_id = %s
                            """,
                            (operation_id,),
                        )
                        existing = cur.fetchone()
                        if existing is None:
                            raise RuntimeError(f"Conflict occurred but purchase order missing for {operation_id}")
                        if existing[1] != params_hash:
                            raise PurchaseParamsConflictError(
                                f"operation_id '{operation_id}' already bound to order '{existing[0]}' with different params"
                            )
                        result = PurchaseOrderResult(
                            order_no=existing[0],
                            operation_id=operation_id,
                            status=existing[2],
                            payload=existing[3],
                            created=False,
                        )

        if drop_response_after_commit:
            raise PurchaseResponseLostError(result.order_no, operation_id)

        return result

    def query_by_operation_id(self, operation_id: str) -> PurchaseOrderResult | None:
        """Query authoritative business order state by operation_id."""
        self.query_call_count += 1
        with open_connection(self.database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT order_no, status, payload
                    FROM purchase_orders
                    WHERE operation_id = %s
                    """,
                    (operation_id,),
                )
                row = cur.fetchone()
                if row is None:
                    return None
                return PurchaseOrderResult(
                    order_no=row[0],
                    operation_id=operation_id,
                    status=row[1],
                    payload=row[2],
                    created=False,
                )

    def finalize_order(self, operation_id: str, *, final_status: str = "SUBMITTED") -> PurchaseOrderResult:
        """Transition an ACCEPTED (HTTP 202) purchase order to its authoritative final status."""
        if final_status not in {"SUBMITTED", "FAILED"}:
            raise ValueError(f"Unsupported final_status: {final_status}")

        with open_connection(self.database_url) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE purchase_orders
                        SET status = %s,
                            updated_at = now()
                        WHERE operation_id = %s
                        RETURNING order_no, status, payload
                        """,
                        (final_status, operation_id),
                    )
                    row = cur.fetchone()
                    if row is None:
                        raise LookupError(f"Purchase order not found for operation_id={operation_id}")
                    return PurchaseOrderResult(
                        order_no=row[0],
                        operation_id=operation_id,
                        status=row[1],
                        payload=row[2],
                        created=False,
                    )
