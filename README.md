# agent-runtime-py

Python + PostgreSQL implementation of a general-purpose Agent Workflow Execution Runtime.

## Scope

This repository builds the runtime incrementally across four vertical slices:

1. **PR1 — Idempotent Task Acceptance (T1)**: PostgreSQL schema for tasks/events/outbox, atomic acceptance transaction with `psycopg`, and FastAPI `POST /v1/tasks`.
2. **PR2 — Outbox Relay, Worker Takeover & Recovery**: Kafka delivery, consumer inbox deduplication, lease/epoch-based ownership takeover (T2), and recovery controller.
3. **PR3 — Operation Ledger & Checkpoint Recovery**: Durable business action ledger (T3–T5), mock purchase service, and isolated per-epoch checkpoint recovery.
4. **PR4 — SSE Event Replay & Query Plan Verification**: Monotonic `event_seq` allocation, cursor-based SSE replay, and `EXPLAIN (ANALYZE, BUFFERS)` verification scripts.
