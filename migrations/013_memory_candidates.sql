ALTER TABLE signals ADD COLUMN is_direct BOOLEAN;

CREATE TABLE IF NOT EXISTS memory_candidates (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    scope TEXT NOT NULL DEFAULT 'core',
    record_type TEXT NOT NULL DEFAULT 'preference',
    subject TEXT NOT NULL,
    statement TEXT NOT NULL,
    rationale TEXT NOT NULL DEFAULT '',
    durability TEXT NOT NULL DEFAULT 'permanent' CHECK (durability IN ('permanent', 'temporary')),
    valid_to TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'dismissed')),
    evidence_count INTEGER NOT NULL DEFAULT 1,
    normalized_key TEXT NOT NULL,
    source_signal_id TEXT NOT NULL DEFAULT '',
    approved_memory_id TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decided_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_memory_candidates_owner_status_updated
    ON memory_candidates (owner_id, status, updated_at DESC);
