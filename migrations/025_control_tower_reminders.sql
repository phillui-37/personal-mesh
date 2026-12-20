CREATE TABLE IF NOT EXISTS reminder_proposals (
    id                    TEXT PRIMARY KEY NOT NULL,
    owner_id              TEXT NOT NULL,
    account               TEXT NOT NULL,
    action                TEXT NOT NULL,
    title                 TEXT NOT NULL,
    notes                 TEXT NOT NULL DEFAULT '',
    due_at                TIMESTAMPTZ,
    preview_text          TEXT NOT NULL,
    canonical_args_sha256 TEXT NOT NULL,
    policy_revision       TEXT NOT NULL,
    expires_at            TIMESTAMPTZ NOT NULL,
    status                TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'expired')),
    receipt_id            TEXT UNIQUE,
    decided_at            TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL,
    CHECK ((status = 'approved') = (receipt_id IS NOT NULL)),
    CHECK ((status = 'pending') = (decided_at IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_reminder_proposals_owner_status
    ON reminder_proposals (owner_id, status, created_at DESC, id);

CREATE TABLE IF NOT EXISTS reminders (
    id          TEXT PRIMARY KEY NOT NULL,
    owner_id    TEXT NOT NULL,
    title       TEXT NOT NULL,
    notes       TEXT NOT NULL DEFAULT '',
    due_at      TIMESTAMPTZ,
    status      TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'done', 'cancelled')),
    approval_id TEXT NOT NULL UNIQUE REFERENCES reminder_proposals (id),
    receipt_id  TEXT NOT NULL UNIQUE REFERENCES reminder_proposals (receipt_id),
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reminders_owner_status
    ON reminders (owner_id, status, updated_at DESC, id);
