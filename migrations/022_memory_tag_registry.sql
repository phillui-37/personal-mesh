-- 022_memory_tag_registry.sql: Normalized reusable memory tag registry, M-M claim-tag join table,
-- candidate/proposal tag persistence, and atomic candidate approval claiming.

CREATE TABLE IF NOT EXISTS memory_tags (
    tag_id       TEXT PRIMARY KEY,
    owner_id     TEXT NOT NULL,
    slug         TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    description  TEXT NOT NULL DEFAULT '',
    visibility   TEXT NOT NULL DEFAULT 'shared' CHECK (visibility IN ('shared', 'local_only')),
    source       TEXT NOT NULL DEFAULT 'owner' CHECK (source IN ('owner', 'assistant', 'dreaming', 'backfill')),
    archived_at  TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (owner_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_memory_tags_owner_active
    ON memory_tags (owner_id, slug) WHERE archived_at IS NULL;

CREATE TABLE IF NOT EXISTS memory_claim_tags (
    memory_id   TEXT NOT NULL REFERENCES memory_claims(memory_id) ON DELETE CASCADE,
    tag_id      TEXT NOT NULL REFERENCES memory_tags(tag_id) ON DELETE CASCADE,
    assigned_by TEXT NOT NULL DEFAULT 'owner' CHECK (assigned_by IN ('owner', 'assistant', 'dreaming', 'backfill')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (memory_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_claim_tags_tag
    ON memory_claim_tags (tag_id, memory_id);

ALTER TABLE memory_candidates
    ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '[]'::jsonb;

ALTER TABLE memory_candidates
    ADD COLUMN IF NOT EXISTS claim_instance_id TEXT NOT NULL DEFAULT '';

ALTER TABLE memory_candidates
    DROP CONSTRAINT IF EXISTS memory_candidates_status_check;

ALTER TABLE memory_candidates
    ADD CONSTRAINT memory_candidates_status_check
    CHECK (status IN ('pending', 'approving', 'approved', 'dismissed'));

ALTER TABLE self_evolve_proposals
    ADD COLUMN IF NOT EXISTS world_tags JSONB NOT NULL DEFAULT '[]'::jsonb;
