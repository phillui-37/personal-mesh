ALTER TABLE memory_claims
    ADD COLUMN IF NOT EXISTS search_tokens TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_memory_claims_search_tokens
    ON memory_claims USING GIN (to_tsvector('simple', search_tokens));
