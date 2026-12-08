CREATE TABLE IF NOT EXISTS owner_profiles (
    owner_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL DEFAULT '',
    profile_markdown TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
