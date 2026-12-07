-- Personal sticker library metadata, runtime settings, and self-generation rate-limit ledger.
-- Normalized PNG files are stored outside the database under <state_dir>/stickers/.

CREATE TABLE IF NOT EXISTS sticker_settings (
    owner_id                  TEXT PRIMARY KEY,
    enabled                   BOOLEAN NOT NULL DEFAULT FALSE,
    self_gen_enabled          BOOLEAN NOT NULL DEFAULT FALSE,
    auto_tag_vision           BOOLEAN NOT NULL DEFAULT TRUE,
    target_size               INTEGER NOT NULL DEFAULT 512 CHECK (target_size IN (256, 384, 512)),
    self_gen_daily_limit      INTEGER NOT NULL DEFAULT 5 CHECK (self_gen_daily_limit BETWEEN 0 AND 50),
    self_gen_cooldown_minutes INTEGER NOT NULL DEFAULT 15 CHECK (self_gen_cooldown_minutes BETWEEN 0 AND 1440),
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stickers (
    id           TEXT PRIMARY KEY,
    owner_id     TEXT NOT NULL,
    pack         TEXT NOT NULL DEFAULT 'default',
    source       TEXT NOT NULL CHECK (source IN ('imported', 'generated', 'telegram')),
    tags         TEXT NOT NULL DEFAULT '[]',
    short_desc   TEXT NOT NULL DEFAULT '',
    sha256       TEXT NOT NULL,
    filename     TEXT NOT NULL,
    width        INTEGER NOT NULL CHECK (width > 0),
    height       INTEGER NOT NULL CHECK (height > 0),
    size_bytes   INTEGER NOT NULL CHECK (size_bytes > 0),
    enabled      BOOLEAN NOT NULL DEFAULT TRUE,
    use_count    INTEGER NOT NULL DEFAULT 0 CHECK (use_count >= 0),
    last_used_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (owner_id, sha256)
);

CREATE INDEX IF NOT EXISTS idx_stickers_owner_enabled_pack
    ON stickers (owner_id, enabled, pack);

CREATE INDEX IF NOT EXISTS idx_stickers_owner_created
    ON stickers (owner_id, created_at DESC);

CREATE TABLE IF NOT EXISTS sticker_gen_events (
    id         TEXT PRIMARY KEY,
    owner_id   TEXT NOT NULL,
    task_id    TEXT NOT NULL DEFAULT '',
    sticker_id TEXT NOT NULL DEFAULT '',
    prompt     TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('queued', 'succeeded', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sticker_gen_events_owner_created
    ON sticker_gen_events (owner_id, created_at DESC);
