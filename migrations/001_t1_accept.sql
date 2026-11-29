-- PR1: T1 idempotent task acceptance schema (tasks, events, outbox)

CREATE TABLE IF NOT EXISTS tasks (
    task_id          TEXT PRIMARY KEY,
    tenant_id        TEXT NOT NULL,
    actor_id         TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    request_hash     TEXT NOT NULL,
    workflow_name    TEXT NOT NULL,
    workflow_version TEXT NOT NULL DEFAULT 'v1',
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'ACCEPTED'
        CHECK (status IN (
            'ACCEPTED',
            'RUNNING',
            'WAITING_USER',
            'WAITING_HUMAN',
            'RECONCILING',
            'CANCEL_REQUESTED',
            'SUCCEEDED',
            'FAILED',
            'CANCELLED'
        )),
    epoch            INTEGER NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    dispatch_seq     BIGINT NOT NULL DEFAULT 1 CHECK (dispatch_seq >= 1),
    budget_limit     BIGINT NOT NULL CHECK (budget_limit >= 0),
    budget_used      BIGINT NOT NULL DEFAULT 0 CHECK (budget_used >= 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_tasks_idempotency UNIQUE (tenant_id, actor_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS events (
    event_id         TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL REFERENCES tasks (task_id),
    event_seq        BIGINT NOT NULL CHECK (event_seq >= 1),
    event_type       TEXT NOT NULL,
    payload          JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_events_task_seq UNIQUE (task_id, event_seq)
);

CREATE TABLE IF NOT EXISTS outbox (
    message_id       TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL REFERENCES tasks (task_id),
    op_type          TEXT NOT NULL
        CHECK (op_type IN ('START', 'RECOVER', 'RESUME', 'CANCEL')),
    dispatch_seq     BIGINT NOT NULL CHECK (dispatch_seq >= 1),
    expected_epoch   INTEGER NOT NULL CHECK (expected_epoch >= 0),
    payload          JSONB NOT NULL DEFAULT '{}'::jsonb,
    status           TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SENT', 'DEAD')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
