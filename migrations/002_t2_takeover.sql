-- PR2: Outbox claim columns, Task lease/check columns, and consumer Inbox deduplication

-- 1. Task lease & recovery check columns
ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS owner            TEXT,
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS next_check_at    TIMESTAMPTZ;

-- 2. Outbox claim & delivery columns
ALTER TABLE outbox
    ADD COLUMN IF NOT EXISTS available_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS claimed_by       TEXT,
    ADD COLUMN IF NOT EXISTS claim_epoch      INTEGER NOT NULL DEFAULT 0 CHECK (claim_epoch >= 0),
    ADD COLUMN IF NOT EXISTS claim_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS sent_at          TIMESTAMPTZ;

-- 3. Consumer Inbox deduplication table
CREATE TABLE IF NOT EXISTS inbox (
    inbox_id        BIGSERIAL PRIMARY KEY,
    consumer_name   TEXT NOT NULL,
    message_id      TEXT NOT NULL,
    task_id         TEXT NOT NULL REFERENCES tasks (task_id),
    decision        TEXT NOT NULL
        CHECK (decision IN ('CLAIMED', 'IGNORED', 'DEFERRED')),
    decision_reason TEXT,
    claimed_epoch   INTEGER CHECK (claimed_epoch IS NULL OR claimed_epoch >= 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_inbox_consumer_message UNIQUE (consumer_name, message_id)
);
