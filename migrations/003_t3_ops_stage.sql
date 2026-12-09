-- PR3: Task stage, operation ledger, immutable recovery snapshots,
--      task snapshot/result refs, and isolated mock purchase business table

-- 1. Task valid snapshot & final result columns
ALTER TABLE task
    ADD COLUMN IF NOT EXISTS valid_snapshot_id TEXT,
    ADD COLUMN IF NOT EXISTS final_result_ref  TEXT,
    ADD COLUMN IF NOT EXISTS terminal_reason   TEXT;

-- 2. Node execution stages (must precede operation due to FK)
CREATE TABLE IF NOT EXISTS task_stage (
    tenant_id            TEXT NOT NULL,
    task_id              TEXT NOT NULL,
    node_execution_id    TEXT NOT NULL,
    plan_version         BIGINT NOT NULL DEFAULT 1 CHECK (plan_version >= 1),
    node_key             TEXT NOT NULL,
    branch_key           TEXT NOT NULL DEFAULT 'main',
    iteration_no         BIGINT NOT NULL DEFAULT 0 CHECK (iteration_no >= 0),
    status               TEXT NOT NULL DEFAULT 'PLANNED'
        CHECK (status IN ('PLANNED', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'SKIPPED')),
    stage_revision       BIGINT NOT NULL DEFAULT 1 CHECK (stage_revision >= 1),
    plan_ref             TEXT,
    input_ref            TEXT,
    output_ref           TEXT,
    output_payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_committed_epoch BIGINT NOT NULL DEFAULT 0 CHECK (last_committed_epoch >= 0),
    completed_at         TIMESTAMPTZ,
    reason_code          TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, task_id, node_execution_id),
    CONSTRAINT uq_task_stage_location
        UNIQUE (tenant_id, task_id, plan_version, node_key, branch_key, iteration_no),
    CONSTRAINT fk_task_stage_task
        FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id)
);

-- 3. Operation ledger (T3 intent + T5 confirmed outcome)
CREATE TABLE IF NOT EXISTS operation (
    tenant_id            TEXT NOT NULL,
    task_id              TEXT NOT NULL,
    operation_id         TEXT NOT NULL,
    node_execution_id    TEXT NOT NULL,
    action_slot          TEXT NOT NULL,
    server_id            TEXT NOT NULL DEFAULT 'purchase-mock',
    tool_name            TEXT NOT NULL DEFAULT 'create_purchase_request',
    contract_version     TEXT NOT NULL DEFAULT 'v1',
    side_effect_category TEXT NOT NULL DEFAULT 'WRITE',
    params_ref           TEXT,
    params_digest        TEXT NOT NULL,
    request_payload      JSONB NOT NULL,
    status               TEXT NOT NULL DEFAULT 'PLANNED'
        CHECK (status IN ('PLANNED', 'DISPATCHING', 'ACCEPTED', 'SUCCEEDED', 'FAILED', 'UNKNOWN')),
    receipt_ref          TEXT,
    result_ref           TEXT,
    result_payload       JSONB,
    reconcile_attempts   BIGINT NOT NULL DEFAULT 0 CHECK (reconcile_attempts >= 0),
    next_reconcile_at    TIMESTAMPTZ,
    last_epoch           BIGINT NOT NULL DEFAULT 0 CHECK (last_epoch >= 0),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, task_id, operation_id),
    CONSTRAINT uq_operation_action_slot
        UNIQUE (tenant_id, task_id, node_execution_id, action_slot),
    CONSTRAINT fk_operation_task
        FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id),
    CONSTRAINT fk_operation_stage
        FOREIGN KEY (tenant_id, task_id, node_execution_id)
        REFERENCES task_stage (tenant_id, task_id, node_execution_id)
);

-- 4. Immutable approved recovery snapshots (T6)
CREATE TABLE IF NOT EXISTS recovery_snapshot (
    tenant_id                 TEXT NOT NULL,
    task_id                   TEXT NOT NULL,
    snapshot_id               TEXT NOT NULL,
    parent_snapshot_id        TEXT,
    source_epoch              BIGINT NOT NULL CHECK (source_epoch >= 0),
    source_execution_batch_id TEXT NOT NULL DEFAULT 'batch-default',
    source_thread_id          TEXT NOT NULL,
    source_checkpoint_ns      TEXT NOT NULL DEFAULT '',
    source_checkpoint_id      TEXT NOT NULL DEFAULT '',
    manifest_ref              TEXT NOT NULL DEFAULT '',
    digest                    TEXT NOT NULL,
    graph_version             TEXT NOT NULL,
    snapshot_format_version   TEXT NOT NULL DEFAULT 'v1',
    state_snapshot            JSONB NOT NULL,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, task_id, snapshot_id),
    CONSTRAINT fk_recovery_snapshot_task
        FOREIGN KEY (tenant_id, task_id) REFERENCES task (tenant_id, task_id),
    CONSTRAINT fk_recovery_snapshot_parent
        FOREIGN KEY (tenant_id, task_id, parent_snapshot_id)
        REFERENCES recovery_snapshot (tenant_id, task_id, snapshot_id)
);

-- 5. Isolated mock purchase business table (T4 external side-effect store, no FK to task)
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
