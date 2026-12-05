-- 001_init.sql: Personal Assistant Core operational & memory schema (PostgreSQL 17+)

CREATE TABLE IF NOT EXISTS signals (
    id               BIGSERIAL PRIMARY KEY,
    schema_version   TEXT NOT NULL DEFAULT '1',
    source           TEXT NOT NULL,
    event_id         TEXT NOT NULL,
    emitted_at       TIMESTAMPTZ NOT NULL,
    actor            TEXT NOT NULL DEFAULT '',
    reply_target     JSONB,
    kind             TEXT NOT NULL,
    payload          JSONB NOT NULL DEFAULT '{}'::jsonb,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at     TIMESTAMPTZ,
    decision_task_id TEXT NOT NULL DEFAULT '',
    CONSTRAINT uq_signals_source_event UNIQUE (source, event_id)
);

CREATE INDEX IF NOT EXISTS idx_signals_unprocessed
    ON signals (id ASC)
    WHERE processed_at IS NULL;

CREATE TABLE IF NOT EXISTS tasks (
    id             TEXT PRIMARY KEY,
    title          TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN (
                       'new',
                       'active',
                       'waiting_user',
                       'waiting_consumer',
                       'waiting_worker',
                       'waiting_approval',
                       'completed',
                       'failed',
                       'cancelled'
                   )),
    origin_channel JSONB,
    summary        TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tasks_status_updated
    ON tasks (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS task_events (
    id              TEXT PRIMARY KEY,
    task_id         TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    signal_source   TEXT NOT NULL,
    signal_event_id TEXT NOT NULL,
    from_status     TEXT NOT NULL DEFAULT '',
    to_status       TEXT NOT NULL,
    rationale       TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_task_events_task_created
    ON task_events (task_id, created_at ASC);

CREATE TABLE IF NOT EXISTS outbox_actions (
    action_id    TEXT PRIMARY KEY,
    task_id      TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    consumer     TEXT NOT NULL,
    operation    TEXT NOT NULL,
    payload      JSONB NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'uncertain', 'delivered', 'failed')),
    attempts     INT NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_actions_pending
    ON outbox_actions (status, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_outbox_actions_task
    ON outbox_actions (task_id, created_at ASC);

CREATE TABLE IF NOT EXISTS memories (
    id            TEXT PRIMARY KEY,
    kind          TEXT NOT NULL CHECK (kind IN ('preference', 'fact', 'project', 'lesson')),
    scope         TEXT NOT NULL,
    statement     TEXT NOT NULL,
    evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    source        TEXT NOT NULL CHECK (source IN ('assistant_inferred', 'dream_consolidated', 'human_edit')),
    status        TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'superseded', 'retracted')),
    superseded_by TEXT NOT NULL DEFAULT '',
    dream_run_id  TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_until   TIMESTAMPTZ,
    revision      INT NOT NULL DEFAULT 1,
    fts           TSVECTOR GENERATED ALWAYS AS (
                      to_tsvector('english', coalesce(scope, '') || ' ' || coalesce(statement, ''))
                  ) STORED
);

CREATE INDEX IF NOT EXISTS idx_memories_fts
    ON memories USING GIN (fts);

CREATE INDEX IF NOT EXISTS idx_memories_scope_status
    ON memories (scope, status);

CREATE TABLE IF NOT EXISTS dream_runs (
    id              TEXT PRIMARY KEY,
    started_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ,
    watermark_from  TIMESTAMPTZ NOT NULL,
    watermark_to    TIMESTAMPTZ NOT NULL,
    signals_scanned INT NOT NULL DEFAULT 0,
    entries_updated INT NOT NULL DEFAULT 0,
    entries_pruned  INT NOT NULL DEFAULT 0,
    proposals_count INT NOT NULL DEFAULT 0,
    status          TEXT NOT NULL CHECK (status IN ('completed', 'skipped', 'failed', 'rolled_back')),
    error           TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS improvement_proposals (
    id            TEXT PRIMARY KEY,
    dream_run_id  TEXT NOT NULL REFERENCES dream_runs(id) ON DELETE CASCADE,
    tier          TEXT NOT NULL CHECK (tier IN ('tier_a', 'tier_b', 'tier_c')),
    target        TEXT NOT NULL,
    description   TEXT NOT NULL,
    diff          TEXT NOT NULL,
    evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    applied       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_improvement_proposals_tier_applied
    ON improvement_proposals (tier, applied);
