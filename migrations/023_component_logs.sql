-- 023_component_logs.sql
-- Opt-in centralized component log storage & per-(device, component) source metadata
-- with bounded retention and indexed server-side filtering for Cockpit.

CREATE TABLE IF NOT EXISTS component_logs (
    id          BIGSERIAL PRIMARY KEY,
    device_id   TEXT NOT NULL,
    component   TEXT NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    level       TEXT NOT NULL,
    message     TEXT NOT NULL,
    attrs_json  TEXT NOT NULL DEFAULT '{}',
    source_file TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_component_logs_ts
    ON component_logs (ts DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_component_logs_dev_comp_ts
    ON component_logs (device_id, component, ts DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_component_logs_level_ts
    ON component_logs (level, ts DESC, id DESC);

CREATE TABLE IF NOT EXISTS component_log_sources (
    device_id        TEXT NOT NULL,
    component        TEXT NOT NULL,
    last_log_at      TIMESTAMPTZ NOT NULL,
    last_ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_level       TEXT NOT NULL DEFAULT 'INFO',
    entry_count      BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (device_id, component)
);

CREATE INDEX IF NOT EXISTS idx_component_log_sources_last
    ON component_log_sources (last_log_at DESC);
