-- 009_self_evolve.sql
-- Self-evolving daily diary, compact persona observations with version history,
-- and diffable sleep consolidation proposals (PostgreSQL parity with sqlite_schema.go).

CREATE TABLE IF NOT EXISTS self_evolve_settings (
    owner_id                 TEXT PRIMARY KEY,
    diary_enabled            BOOLEAN NOT NULL DEFAULT FALSE,
    sleep_enabled            BOOLEAN NOT NULL DEFAULT FALSE,
    auto_apply_persona_notes BOOLEAN NOT NULL DEFAULT FALSE,
    timezone                 TEXT NOT NULL DEFAULT 'UTC',
    idle_cooldown_seconds    INTEGER NOT NULL DEFAULT 60 CHECK (idle_cooldown_seconds BETWEEN 0 AND 3600),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS self_evolve_persona_state (
    owner_id         TEXT NOT NULL,
    persona_id       TEXT NOT NULL DEFAULT 'default',
    version          INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    diary_summary    TEXT NOT NULL DEFAULT '',
    observations     TEXT NOT NULL DEFAULT '',
    last_sleep_at    TIMESTAMPTZ,
    last_sleep_note  TEXT NOT NULL DEFAULT '',
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (owner_id, persona_id)
);

CREATE TABLE IF NOT EXISTS self_evolve_persona_versions (
    owner_id      TEXT NOT NULL,
    persona_id    TEXT NOT NULL DEFAULT 'default',
    version       INTEGER NOT NULL CHECK (version > 0),
    diary_summary TEXT NOT NULL DEFAULT '',
    observations  TEXT NOT NULL DEFAULT '',
    reason        TEXT NOT NULL DEFAULT '',
    proposal_id   TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (owner_id, persona_id, version)
);

CREATE TABLE IF NOT EXISTS self_evolve_diary_entries (
    id                 TEXT PRIMARY KEY,
    owner_id           TEXT NOT NULL,
    persona_id         TEXT NOT NULL DEFAULT 'default',
    diary_date         TEXT NOT NULL,
    content            TEXT NOT NULL,
    source_signal_id   TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sleep_processed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_self_evolve_diary_lookup
    ON self_evolve_diary_entries (owner_id, persona_id, diary_date DESC, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_self_evolve_diary_unprocessed
    ON self_evolve_diary_entries (owner_id, persona_id, diary_date ASC)
    WHERE sleep_processed_at IS NULL;

CREATE TABLE IF NOT EXISTS self_evolve_proposals (
    id                     TEXT PRIMARY KEY,
    owner_id               TEXT NOT NULL,
    persona_id             TEXT NOT NULL DEFAULT 'default',
    target_layer           TEXT NOT NULL CHECK (target_layer IN ('persona_notes', 'world_memory')),
    status                 TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected')),
    base_version           INTEGER NOT NULL DEFAULT 0,
    proposed_diary_summary TEXT NOT NULL DEFAULT '',
    proposed_observations  TEXT NOT NULL DEFAULT '',
    world_scope            TEXT NOT NULL DEFAULT '',
    world_subject          TEXT NOT NULL DEFAULT '',
    world_statement        TEXT NOT NULL DEFAULT '',
    rationale              TEXT NOT NULL DEFAULT '',
    source_diary_ids       TEXT NOT NULL DEFAULT '[]',
    applied_version        INTEGER NOT NULL DEFAULT 0,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decided_at             TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_self_evolve_proposals_owner
    ON self_evolve_proposals (owner_id, persona_id, created_at DESC);
