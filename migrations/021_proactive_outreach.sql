-- 021_proactive_outreach.sql: Proactive outreach turns, Telegram message correlation refs,
-- atomic outbox dropped status, and self_evolve_proposals digest & boot-fenced approval columns.

CREATE TABLE IF NOT EXISTS proactive_turns (
    id               TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    outbox_action_id TEXT NOT NULL DEFAULT '',
    owner_id         TEXT NOT NULL,
    conversation_id  TEXT NOT NULL,
    channel          TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('proactive_chat', 'approval_alert', 'approval_reminder', 'self_evolve_digest')),
    ref_id           TEXT NOT NULL DEFAULT '',
    trigger_source   TEXT NOT NULL DEFAULT '',
    local_only       BOOLEAN NOT NULL DEFAULT FALSE,
    untrusted_source BOOLEAN NOT NULL DEFAULT FALSE,
    source_refs      TEXT NOT NULL DEFAULT '[]',
    text             TEXT NOT NULL,
    sticker_id       TEXT NOT NULL DEFAULT '',
    rationale        TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'uncertain', 'dropped_quiet', 'failed')),
    acknowledged_at  TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_conv
    ON proactive_turns (owner_id, conversation_id, status, delivered_at DESC);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_owner_kind
    ON proactive_turns (owner_id, kind, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_ref
    ON proactive_turns (kind, ref_id);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_outbox
    ON proactive_turns (outbox_action_id) WHERE outbox_action_id <> '';

CREATE TABLE IF NOT EXISTS telegram_message_refs (
    chat_id    BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    owner_id   TEXT NOT NULL DEFAULT '',
    direction  TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
    kind       TEXT NOT NULL CHECK (kind IN ('chat', 'proactive_chat', 'approval', 'self_evolve_digest')),
    ref_id     TEXT NOT NULL DEFAULT '',
    local_only BOOLEAN NOT NULL DEFAULT FALSE,
    snippet    TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chat_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_tg_msg_refs_ref
    ON telegram_message_refs (ref_id) WHERE ref_id <> '';

CREATE INDEX IF NOT EXISTS idx_tg_msg_refs_created
    ON telegram_message_refs (created_at);

ALTER TABLE self_evolve_proposals
    ADD COLUMN IF NOT EXISTS notified_at TIMESTAMPTZ;

ALTER TABLE self_evolve_proposals
    ADD COLUMN IF NOT EXISTS claim_instance_id TEXT NOT NULL DEFAULT '';

ALTER TABLE self_evolve_proposals
    DROP CONSTRAINT IF EXISTS self_evolve_proposals_status_check;

ALTER TABLE self_evolve_proposals
    ADD CONSTRAINT self_evolve_proposals_status_check
    CHECK (status IN ('pending', 'approving', 'approved', 'rejected'));

ALTER TABLE outbox_actions
    DROP CONSTRAINT IF EXISTS outbox_actions_status_check;

ALTER TABLE outbox_actions
    ADD CONSTRAINT outbox_actions_status_check
    CHECK (status IN ('pending', 'uncertain', 'delivered', 'dropped', 'failed'));
