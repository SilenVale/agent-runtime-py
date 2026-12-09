-- PR1: T1 idempotent task acceptance schema (task, event, outbox)

CREATE TABLE IF NOT EXISTS task (
    tenant_id          TEXT NOT NULL,
    task_id            TEXT NOT NULL,
    actor_id           TEXT NOT NULL,
    idempotency_key    TEXT NOT NULL,
    request_digest     TEXT NOT NULL,
    request_ref        TEXT,
    request_expires_at TIMESTAMPTZ,
    workflow_name      TEXT NOT NULL,
    workflow_version   TEXT NOT NULL DEFAULT 'v1',
    run_versions       JSONB NOT NULL DEFAULT '{}'::jsonb,
    payload            JSONB NOT NULL,
    status             TEXT NOT NULL DEFAULT 'ACCEPTED'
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
    epoch              BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    execution_batch_id TEXT NOT NULL DEFAULT 'batch-default',
    recovery_paused    BOOLEAN NOT NULL DEFAULT FALSE,
    dispatch_seq       BIGINT NOT NULL DEFAULT 1 CHECK (dispatch_seq >= 1),
    last_event_seq     BIGINT NOT NULL DEFAULT 1 CHECK (last_event_seq >= 1),
    budget_limit       BIGINT NOT NULL CHECK (budget_limit >= 0),
    budget_used        BIGINT NOT NULL DEFAULT 0 CHECK (budget_used >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, task_id),
    CONSTRAINT uq_task_id UNIQUE (task_id),
    CONSTRAINT uq_task_idempotency UNIQUE (tenant_id, actor_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS event (
    tenant_id         TEXT NOT NULL,
    task_id           TEXT NOT NULL,
    event_seq         BIGINT NOT NULL CHECK (event_seq >= 1),
    event_id          TEXT NOT NULL UNIQUE,
    type              TEXT NOT NULL,
    payload           JSONB NOT NULL DEFAULT '{}'::jsonb,
    node_execution_id TEXT,
    operation_id      TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, task_id, event_seq),
    CONSTRAINT uq_event_task_seq UNIQUE (task_id, event_seq),
    CONSTRAINT fk_event_task FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id)
);

CREATE TABLE IF NOT EXISTS outbox (
    message_id         TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL,
    task_id            TEXT NOT NULL,
    kind               TEXT NOT NULL
        CHECK (kind IN ('START', 'RECOVER', 'RESUME', 'CANCEL')),
    topic              TEXT NOT NULL DEFAULT 'task-dispatch',
    partition_key      TEXT NOT NULL,
    dispatch_seq       BIGINT NOT NULL CHECK (dispatch_seq >= 1),
    expected_epoch     BIGINT NOT NULL CHECK (expected_epoch >= 0),
    execution_batch_id TEXT NOT NULL DEFAULT 'batch-default',
    payload            JSONB NOT NULL DEFAULT '{}'::jsonb,
    status             TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'CLAIMED', 'SENT', 'ABANDONED')),
    attempts           BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_outbox_task_dispatch UNIQUE (tenant_id, task_id, dispatch_seq),
    CONSTRAINT fk_outbox_task FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id)
);
