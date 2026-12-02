-- PR3: Operation ledger, confirmed stages, immutable checkpoint bundles,
--      task checkpoint/result refs, and isolated mock purchase business table

-- 1. Task checkpoint & final result reference columns
ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS checkpoint_ref TEXT,
    ADD COLUMN IF NOT EXISTS result_ref     TEXT;

-- 2. Operation ledger (T3 intent + T5 confirmed outcome)
CREATE TABLE IF NOT EXISTS operations (
    operation_id    TEXT PRIMARY KEY,
    task_id         TEXT NOT NULL REFERENCES tasks (task_id),
    action_key      TEXT NOT NULL,
    params_hash     TEXT NOT NULL,
    request_payload JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SUBMITTED', 'RECONCILING', 'SUCCEEDED', 'FAILED')),
    external_ref    TEXT,
    result_payload  JSONB,
    last_epoch      INTEGER NOT NULL CHECK (last_epoch >= 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_operations_task_action UNIQUE (task_id, action_key)
);

-- 3. Confirmed stages & immutable checkpoint recovery bundles
CREATE TABLE IF NOT EXISTS stages (
    stage_id        BIGSERIAL PRIMARY KEY,
    task_id         TEXT NOT NULL REFERENCES tasks (task_id),
    stage_key       TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'CONFIRMED'
        CHECK (status IN ('CONFIRMED', 'FAILED')),
    operation_id    TEXT REFERENCES operations (operation_id),
    output_payload  JSONB NOT NULL DEFAULT '{}'::jsonb,
    confirmed_epoch INTEGER NOT NULL CHECK (confirmed_epoch >= 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_stages_task_key UNIQUE (task_id, stage_key)
);

CREATE TABLE IF NOT EXISTS checkpoint_bundles (
    bundle_id        TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL REFERENCES tasks (task_id),
    source_epoch     INTEGER NOT NULL CHECK (source_epoch >= 0),
    source_thread_id TEXT NOT NULL,
    graph_version    TEXT NOT NULL,
    state_snapshot   JSONB NOT NULL,
    bundle_hash      TEXT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 4. Isolated mock purchase business table (T4 external side-effect store, no FK to tasks)
CREATE TABLE IF NOT EXISTS purchase_orders (
    order_no     TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL,
    params_hash  TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'SUBMITTED'
        CHECK (status IN ('ACCEPTED', 'SUBMITTED', 'FAILED')),
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_purchase_orders_operation_id UNIQUE (operation_id)
);
