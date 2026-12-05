-- 005_priority_queue_and_aggregator.sql: Priority durable queue, lease/DLQ recovery,
-- channel-agnostic aggregator envelope fields, and conversation turn/approval metadata.

BEGIN;

ALTER TABLE signals
    ADD COLUMN IF NOT EXISTS priority         SMALLINT NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 3),
    ADD COLUMN IF NOT EXISTS lane             TEXT NOT NULL DEFAULT 'interactive' CHECK (lane IN ('interactive', 'backend')),
    ADD COLUMN IF NOT EXISTS provider         TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS account_id       TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS conversation_id  TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS thread_id        TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reply_to_id      TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS event_kind       TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS available_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS lease_owner      TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS attempts         INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN IF NOT EXISTS max_attempts     INT NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    ADD COLUMN IF NOT EXISTS last_error       TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS dead_lettered_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_signals_priority_ready
    ON signals (lane, priority ASC, id ASC)
    WHERE processed_at IS NULL AND dead_lettered_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_signals_dead_letter
    ON signals (dead_lettered_at DESC)
    WHERE dead_lettered_at IS NOT NULL;

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS conversation_id     TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS turn_id             BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS revision            INT NOT NULL DEFAULT 1 CHECK (revision > 0),
    ADD COLUMN IF NOT EXISTS superseded_by       TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS cancel_requested_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS pool                TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS approval_binding    JSONB;

CREATE INDEX IF NOT EXISTS idx_tasks_conversation
    ON tasks (conversation_id, updated_at DESC)
    WHERE conversation_id <> '';

COMMIT;
