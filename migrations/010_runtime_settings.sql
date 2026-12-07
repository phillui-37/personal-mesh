-- Versioned runtime settings control plane and atomic audit trail (Cockpit-first configuration).
-- Stores non-secret runtime overrides layered over static config.json defaults.
-- Write-only secrets are stored exclusively in owner-only server-side files, never in this table.

CREATE TABLE IF NOT EXISTS runtime_settings (
    scope          TEXT PRIMARY KEY,
    version        INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    overrides_json TEXT NOT NULL DEFAULT '{}',
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS runtime_settings_audit (
    id                TEXT PRIMARY KEY,
    scope             TEXT NOT NULL,
    version           INTEGER NOT NULL CHECK (version >= 0),
    actor             TEXT NOT NULL DEFAULT '',
    action            TEXT NOT NULL CHECK (action IN ('update', 'reset', 'secret_set', 'secret_delete', 'cron_run')),
    changed_keys_json TEXT NOT NULL DEFAULT '[]',
    summary           TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_runtime_settings_audit_scope_created
    ON runtime_settings_audit (scope, created_at DESC, id DESC);
