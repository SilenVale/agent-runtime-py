-- PR4: Performance indexes for Outbox claiming, expired-lease scanning, and SSE cursor replay

-- 1. Partial B-tree indexes for Outbox claiming (due PENDING + expired CLAIMED)
CREATE INDEX IF NOT EXISTS idx_outbox_pending_due
    ON outbox (available_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_claimed_expired
    ON outbox (claim_expires_at)
    WHERE status = 'CLAIMED';

-- 2. Partial composite B-tree index for recovery controller expired-lease scanning
--    (excludes historical terminal tasks and paused tasks)
CREATE INDEX IF NOT EXISTS idx_task_running_due
    ON task (status, next_check_at, task_id)
    WHERE status IN ('RUNNING', 'RECONCILING') AND recovery_paused = FALSE;

-- 3. SSE cursor replay index:
--    Reuses uq_event_task_seq UNIQUE (task_id, event_seq) and PK (tenant_id, task_id, event_seq)
--    created in 001_t1_accept.sql. No duplicate B-tree index is added here.
