-- PR4: Performance indexes for Outbox claiming, expired-lease scanning, and SSE cursor replay

-- 1. Partial B-tree index for due PENDING Outbox claiming (skips historical SENT/DEAD rows)
CREATE INDEX IF NOT EXISTS idx_outbox_pending_due
    ON outbox (available_at, created_at)
    WHERE status = 'PENDING';

-- 2. Partial composite B-tree index for recovery controller expired-lease scanning
--    (excludes historical terminal tasks: SUCCEEDED / FAILED / CANCELLED)
CREATE INDEX IF NOT EXISTS idx_tasks_running_due
    ON tasks (status, next_check_at, task_id)
    WHERE status IN ('RUNNING', 'RECONCILING');

-- 3. SSE cursor replay index:
--    Reuses uq_events_task_seq UNIQUE (task_id, event_seq) created in 001_t1_accept.sql.
--    No duplicate B-tree index is added here to avoid redundant write amplification on INSERT.
