CREATE TABLE IF NOT EXISTS memory_embedding_settings (
    owner_id TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    model TEXT NOT NULL DEFAULT '',
    min_similarity DOUBLE PRECISION NOT NULL DEFAULT 0.35,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS memory_claim_embeddings (
    memory_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    model TEXT NOT NULL,
    dims INTEGER NOT NULL,
    vector BYTEA NOT NULL,
    content_sha256 TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_memory_claim_embeddings_owner_model ON memory_claim_embeddings (owner_id, model);
