from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.graph import END, START, StateGraph
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from runtime.config import get_database_url
from runtime.core.ledger import (
    ACTIVE_LEDGER_TASK_STATUSES,
    ExternalBusinessClient,
    execute_idempotent_operation,
)

PURCHASE_GRAPH_VERSION = "v1"
PURCHASE_ACTION_KEY = "node:create_purchase_request:step-1"
PURCHASE_STAGE_KEY = "create_purchase_request"

UNIT_PRICE_CATALOG: dict[str, int] = {
    "DOCK-01": 330,
    "DOCK-02": 450,
    "DOCK-09": 500,
}


# --- 1. Contracts, Thread Naming & Bundle Digest Helpers ---


def _merge_unique_list(left: list[str] | None, right: list[str] | None) -> list[str]:
    merged: list[str] = []
    for item in (left or []) + (right or []):
        if item not in merged:
            merged.append(item)
    return merged


class PurchaseGraphState(TypedDict, total=False):
    task_id: str
    owner: str
    epoch: int
    sku: str
    qty: int
    unit_price: int
    total_amount: int
    quote_ready: bool
    compliance_ok: bool
    completed_branches: Annotated[list[str], _merge_unique_list]
    operation_id: str
    order_no: str | None
    op_status: str


@dataclass(frozen=True)
class CheckpointBundle:
    bundle_id: str
    task_id: str
    source_epoch: int
    source_thread_id: str
    graph_version: str
    state_snapshot: dict[str, Any]
    bundle_hash: str


class BundleIntegrityError(Exception):
    """Raised when a published checkpoint bundle fails task, version, or digest verification."""


def epoch_thread_id(task_id: str, epoch: int) -> str:
    """Each execution epoch runs on its own isolated LangGraph thread_id."""
    return f"{task_id}:epoch-{epoch}"


def compute_bundle_hash(
    *,
    task_id: str,
    source_epoch: int,
    graph_version: str,
    state_snapshot: dict[str, Any],
) -> str:
    canonical = json.dumps(
        {
            "task_id": task_id,
            "source_epoch": source_epoch,
            "graph_version": graph_version,
            "state_snapshot": state_snapshot,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@contextmanager
def open_checkpointer(dsn: str | None = None) -> Iterator[PostgresSaver]:
    """Open an isolated autocommit PG connection for LangGraph PostgresSaver (independent of T3/T5)."""
    conn = psycopg.connect(
        dsn or get_database_url(),
        autocommit=True,
        prepare_threshold=0,
        row_factory=dict_row,
    )
    try:
        saver = PostgresSaver(conn)
        saver.setup()
        yield saver
    finally:
        conn.close()


# --- 2. Fixed-Version Purchase Graph Builder ---


def build_purchase_graph(
    *,
    checkpointer: PostgresSaver,
    business_client: ExternalBusinessClient,
    database_url: str | None = None,
    initial_order_status: str = "SUBMITTED",
    drop_response_after_commit: bool = False,
    interrupt_before: list[str] | None = None,
):
    """Compile the fixed-version purchase_request graph with parallel read-only branches -> T3-T5 write node."""

    def quote_node(state: PurchaseGraphState) -> dict[str, Any]:
        sku = state["sku"]
        qty = int(state["qty"])
        unit_price = UNIT_PRICE_CATALOG.get(sku, 300)
        return {
            "unit_price": unit_price,
            "total_amount": unit_price * qty,
            "quote_ready": True,
            "completed_branches": ["quote"],
        }

    def compliance_check_node(state: PurchaseGraphState) -> dict[str, Any]:
        qty = int(state["qty"])
        if qty <= 0:
            raise ValueError(f"Invalid purchase qty: {qty}")
        return {
            "compliance_ok": True,
            "completed_branches": ["compliance_check"],
        }

    def create_purchase_request_node(state: PurchaseGraphState) -> dict[str, Any]:
        request_payload = {
            "sku": state["sku"],
            "qty": int(state["qty"]),
            "unit_price": int(state["unit_price"]),
            "total_amount": int(state["total_amount"]),
        }
        outcome = execute_idempotent_operation(
            task_id=state["task_id"],
            owner=state["owner"],
            epoch=int(state["epoch"]),
            action_key=PURCHASE_ACTION_KEY,
            stage_key=PURCHASE_STAGE_KEY,
            request_payload=request_payload,
            business_client=business_client,
            database_url=database_url,
            initial_status=initial_order_status,
            drop_response_after_commit=drop_response_after_commit,
        )
        return {
            "operation_id": outcome.operation_id,
            "order_no": outcome.external_ref,
            "op_status": outcome.status,
            "completed_branches": [PURCHASE_STAGE_KEY],
        }

    builder = StateGraph(PurchaseGraphState)
    builder.add_node("quote", quote_node)
    builder.add_node("compliance_check", compliance_check_node)
    builder.add_node("create_purchase_request", create_purchase_request_node)

    builder.add_edge(START, "quote")
    builder.add_edge(START, "compliance_check")
    builder.add_edge(["quote", "compliance_check"], "create_purchase_request")
    builder.add_edge("create_purchase_request", END)

    return builder.compile(
        checkpointer=checkpointer,
        interrupt_before=interrupt_before or [],
    )


# --- 3. Immutable Recovery Bundle Export & Ownership-Guarded Publish ---


def build_recovery_bundle(
    *,
    graph: Any,
    task_id: str,
    epoch: int,
    required_confirmed_stages: list[str] | None = None,
) -> CheckpointBundle:
    """Export an immutable, digest-protected recovery bundle from the current epoch's thread."""
    source_thread_id = epoch_thread_id(task_id, epoch)
    snapshot = graph.get_state({"configurable": {"thread_id": source_thread_id}})
    values = dict(snapshot.values or {})
    next_nodes = list(snapshot.next or [])
    completed_stages = list(required_confirmed_stages or [])

    # Automatically require stage confirmation if the state claims create_purchase_request succeeded
    if (
        values.get("op_status") == "SUCCEEDED"
        and PURCHASE_STAGE_KEY not in completed_stages
    ):
        completed_stages.append(PURCHASE_STAGE_KEY)

    state_snapshot = {
        "values": values,
        "next_nodes": next_nodes,
        "completed_stages": completed_stages,
    }
    bundle_hash = compute_bundle_hash(
        task_id=task_id,
        source_epoch=epoch,
        graph_version=PURCHASE_GRAPH_VERSION,
        state_snapshot=state_snapshot,
    )
    return CheckpointBundle(
        bundle_id=f"pg:checkpoint:{uuid.uuid4().hex[:16]}",
        task_id=task_id,
        source_epoch=epoch,
        source_thread_id=source_thread_id,
        graph_version=PURCHASE_GRAPH_VERSION,
        state_snapshot=state_snapshot,
        bundle_hash=bundle_hash,
    )


def publish_checkpoint_bundle(
    conn: psycopg.Connection,
    *,
    bundle: CheckpointBundle,
    owner: str,
    epoch: int,
) -> bool:
    """Publish an immutable bundle to tasks.checkpoint_ref only if ownership and required stages are valid."""
    if bundle.source_epoch != epoch:
        return False

    required_stages: list[str] = list(bundle.state_snapshot.get("completed_stages", []))

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id
                FROM tasks
                WHERE task_id = %s
                  AND status = ANY(%s)
                  AND owner = %s
                  AND epoch = %s
                  AND lease_expires_at > now()
                FOR UPDATE
                """,
                (bundle.task_id, list(ACTIVE_LEDGER_TASK_STATUSES), owner, epoch),
            )
            if cur.fetchone() is None:
                return False

            # R07 guard: every write stage claimed by the bundle must already be CONFIRMED in stages
            if required_stages:
                cur.execute(
                    """
                    SELECT stage_key
                    FROM stages
                    WHERE task_id = %s
                      AND status = 'CONFIRMED'
                      AND stage_key = ANY(%s)
                    """,
                    (bundle.task_id, required_stages),
                )
                confirmed = {row[0] for row in cur.fetchall()}
                if not set(required_stages).issubset(confirmed):
                    return False

            cur.execute(
                """
                INSERT INTO checkpoint_bundles (
                    bundle_id, task_id, source_epoch, source_thread_id,
                    graph_version, state_snapshot, bundle_hash
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    bundle.bundle_id,
                    bundle.task_id,
                    bundle.source_epoch,
                    bundle.source_thread_id,
                    bundle.graph_version,
                    Jsonb(bundle.state_snapshot),
                    bundle.bundle_hash,
                ),
            )
            cur.execute(
                """
                UPDATE tasks
                SET checkpoint_ref = %s,
                    updated_at = now()
                WHERE task_id = %s
                """,
                (bundle.bundle_id, bundle.task_id),
            )
            return True


# --- 4. Bundle Integrity Verification & New-Epoch Thread Import ---


def load_checkpoint_bundle(
    conn: psycopg.Connection,
    *,
    bundle_id: str,
    expected_task_id: str,
    expected_graph_version: str = PURCHASE_GRAPH_VERSION,
) -> CheckpointBundle:
    """Load a published bundle and strictly verify task ownership, graph version, and SHA-256 digest."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                bundle_id, task_id, source_epoch, source_thread_id,
                graph_version, state_snapshot, bundle_hash
            FROM checkpoint_bundles
            WHERE bundle_id = %s
            """,
            (bundle_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise BundleIntegrityError(f"Checkpoint bundle '{bundle_id}' not found")

    bundle = CheckpointBundle(
        bundle_id=row[0],
        task_id=row[1],
        source_epoch=int(row[2]),
        source_thread_id=row[3],
        graph_version=row[4],
        state_snapshot=row[5],
        bundle_hash=row[6],
    )
    if bundle.task_id != expected_task_id:
        raise BundleIntegrityError(
            f"Bundle '{bundle_id}' belongs to task '{bundle.task_id}', expected '{expected_task_id}'"
        )
    if bundle.graph_version != expected_graph_version:
        raise BundleIntegrityError(
            f"Bundle '{bundle_id}' version '{bundle.graph_version}' != expected '{expected_graph_version}'"
        )
    actual_hash = compute_bundle_hash(
        task_id=bundle.task_id,
        source_epoch=bundle.source_epoch,
        graph_version=bundle.graph_version,
        state_snapshot=bundle.state_snapshot,
    )
    if actual_hash != bundle.bundle_hash:
        raise BundleIntegrityError(f"Bundle '{bundle_id}' digest mismatch")

    return bundle


def import_bundle_to_epoch_thread(
    *,
    graph: Any,
    bundle: CheckpointBundle,
    new_owner: str,
    new_epoch: int,
) -> str:
    """Import a verified immutable bundle into a fresh per-epoch thread without reading the old thread."""
    target_thread_id = epoch_thread_id(bundle.task_id, new_epoch)
    imported_values = dict(bundle.state_snapshot["values"])
    imported_values["owner"] = new_owner
    imported_values["epoch"] = new_epoch

    next_nodes: list[str] = list(bundle.state_snapshot.get("next_nodes", []))
    # If the bundle stopped after read-only branches (before create_purchase_request),
    # seed state as if the read-only branches completed so execution resumes at create_purchase_request.
    if next_nodes == ["create_purchase_request"]:
        as_node = "quote"
        graph.update_state(
            {"configurable": {"thread_id": target_thread_id}},
            imported_values,
            as_node=as_node,
        )
        # Also mark compliance_check join edge satisfied by updating via compliance_check with empty delta
        graph.update_state(
            {"configurable": {"thread_id": target_thread_id}},
            {"compliance_ok": imported_values.get("compliance_ok", True)},
            as_node="compliance_check",
        )
    else:
        graph.update_state(
            {"configurable": {"thread_id": target_thread_id}},
            imported_values,
            as_node=PURCHASE_STAGE_KEY if not next_nodes else None,
        )

    return target_thread_id
