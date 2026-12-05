-- 006_memory_tags.sql: Add optional normalized tags/labels to shared memory claims and revisions.

ALTER TABLE memory_claims
    ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '[]'::jsonb;

ALTER TABLE memory_revisions
    ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE INDEX IF NOT EXISTS idx_memory_claims_tags
    ON memory_claims USING GIN (tags);
