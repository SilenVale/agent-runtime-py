# agent-runtime-py

Python + PostgreSQL implementation of a general-purpose Agent Workflow Execution Runtime.

## Dispatch Modes (Kafka Optional)

The runtime decouples scheduling transport from core state transitions (`T1` accept, `T2` lease/epoch takeover, `T3–T6` operation ledger & snapshot recovery, and SSE cursor replay) via `DISPATCH_MODE`:

- **`DISPATCH_MODE=pg` (default, no Kafka required)**: `PgOutboxConsumer` claims pending/expired rows directly from PostgreSQL `outbox` with `FOR UPDATE SKIP LOCKED`, runs `T2` (`inbox` dedup + lease/epoch takeover), and marks `outbox` as `SENT`. Ideal for local development, lightweight Agent onboarding, and small-to-medium workloads.
  ```bash
  docker compose up -d
  .venv/bin/pytest tests/test_pr1_accept.py tests/test_pg_dispatch_mode.py tests/test_pr4_sse_plan.py
  ```
- **`DISPATCH_MODE=kafka` (optional high-throughput mode)**: `Outbox Relay` publishes to Kafka (`acks="all"`) and `WorkerConsumer` consumes with manual contiguous offset commit.
  ```bash
  docker compose --profile kafka up -d
  DISPATCH_MODE=kafka .venv/bin/pytest
  ```

## Scope

This repository builds the runtime incrementally across four vertical slices:

1. **PR1 — Idempotent Task Acceptance (T1)**: PostgreSQL schema for tasks/events/outbox, atomic acceptance transaction with `psycopg`, and FastAPI `POST /v1/tasks`.
2. **PR2 — Pluggable Dispatch (`pg` / `kafka`), Worker Takeover & Recovery**: Direct PostgreSQL `SKIP LOCKED` dispatch (`PgOutboxConsumer`) + optional Kafka Outbox Relay & manual-commit `WorkerConsumer`, consumer inbox deduplication, lease/epoch-based ownership takeover (T2), and recovery controller.
3. **PR3 — Operation Ledger & Checkpoint Recovery**: Durable business action ledger (T3–T5), mock purchase service, and isolated per-epoch checkpoint recovery.
4. **PR4 — SSE Event Replay & Query Plan Verification**: Monotonic `event_seq` allocation, cursor-based SSE replay, and `EXPLAIN (ANALYZE, BUFFERS)` verification scripts.
