-- PR2: Outbox claim columns, Task lease/check columns, and consumer Inbox deduplication

-- 1. Task lease, execution entry & recovery check columns
ALTER TABLE task
    ADD COLUMN IF NOT EXISTS owner            TEXT,
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS next_check_at    TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS execution_entry  JSONB;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_task_owner_lease'
    ) THEN
        ALTER TABLE task
            ADD CONSTRAINT chk_task_owner_lease
            CHECK ((owner IS NULL) = (lease_expires_at IS NULL));
    END IF;
END $$;

-- 2. Outbox claim & delivery columns
ALTER TABLE outbox
    ADD COLUMN IF NOT EXISTS available_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS claimed_by       TEXT,
    ADD COLUMN IF NOT EXISTS claim_generation BIGINT NOT NULL DEFAULT 0 CHECK (claim_generation >= 0),
    ADD COLUMN IF NOT EXISTS claim_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS sent_at          TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_error       TEXT,
    ADD COLUMN IF NOT EXISTS broker_partition BIGINT,
    ADD COLUMN IF NOT EXISTS broker_offset    BIGINT;

-- 3. Consumer Inbox deduplication table
CREATE TABLE IF NOT EXISTS inbox (
    consumer_key   TEXT NOT NULL,
    message_id     TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    task_id        TEXT NOT NULL,
    dispatch_seq   BIGINT NOT NULL DEFAULT 1 CHECK (dispatch_seq >= 1),
    outcome        TEXT NOT NULL
        CHECK (outcome IN ('CLAIMED', 'IGNORED', 'DEFERRED')),
    outcome_reason TEXT,
    acquired_epoch BIGINT CHECK (acquired_epoch IS NULL OR acquired_epoch >= 0),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_key, message_id),
    CONSTRAINT fk_inbox_task FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id)
);
