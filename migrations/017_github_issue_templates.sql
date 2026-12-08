-- Cockpit-editable GitHub issue templates and per-owner one-time default seeding state.

CREATE TABLE IF NOT EXISTS github_issue_template_meta (
    owner_id        TEXT PRIMARY KEY,
    defaults_seeded BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS github_issue_templates (
    id             TEXT PRIMARY KEY,
    owner_id       TEXT NOT NULL,
    slug           TEXT NOT NULL,
    name           TEXT NOT NULL,
    description    TEXT NOT NULL DEFAULT '',
    repo_scope     TEXT NOT NULL DEFAULT '',
    title_prefix   TEXT NOT NULL DEFAULT '',
    default_labels TEXT NOT NULL DEFAULT '[]',
    body_template  TEXT NOT NULL DEFAULT '',
    enabled        BOOLEAN NOT NULL DEFAULT TRUE,
    sort_order     INTEGER NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (owner_id, repo_scope, slug)
);

CREATE INDEX IF NOT EXISTS idx_github_issue_templates_owner_scope
    ON github_issue_templates (owner_id, enabled, repo_scope, sort_order, slug);
