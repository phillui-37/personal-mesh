-- Opt-in persona affect & desire state engine (Lane 1 interactive voice modulation only).
-- Server-side deterministic settlement with time decay and per-turn rollback.

CREATE TABLE IF NOT EXISTS persona_affect_settings (
    owner_id   TEXT PRIMARY KEY,
    enabled    BOOLEAN NOT NULL DEFAULT FALSE,
    mode       TEXT NOT NULL DEFAULT 'companion' CHECK (mode IN ('companion', 'full')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS persona_affect_state (
    owner_id          TEXT NOT NULL,
    persona_id        TEXT NOT NULL DEFAULT 'default',
    mood              TEXT NOT NULL DEFAULT 'calm',
    mood_intensity    INTEGER NOT NULL DEFAULT 40 CHECK (mood_intensity BETWEEN 0 AND 100),
    desire            INTEGER NOT NULL DEFAULT 35 CHECK (desire BETWEEN 0 AND 100),
    restraint         INTEGER NOT NULL DEFAULT 55 CHECK (restraint BETWEEN 0 AND 100),
    desire_focus      TEXT NOT NULL DEFAULT 'none',
    want              TEXT NOT NULL DEFAULT '',
    open_thread       TEXT NOT NULL DEFAULT '',
    afterglow_until   TIMESTAMPTZ,
    turns_since_event INTEGER NOT NULL DEFAULT 0 CHECK (turns_since_event >= 0),
    want_updated_at   TIMESTAMPTZ,
    last_event_at     TIMESTAMPTZ,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (owner_id, persona_id)
);
