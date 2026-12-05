-- 002_shared_memory_ledger.sql: Cross-device shared long-term memory ledger, conflict tracking,
-- retrieval audit, and per-device outbox events (PostgreSQL 17+).

CREATE TABLE IF NOT EXISTS memory_claims (
    memory_id          TEXT PRIMARY KEY,
    owner_id           TEXT NOT NULL,
    schema_version     TEXT NOT NULL DEFAULT '1',
    record_type        TEXT NOT NULL CHECK (record_type IN (
                           'preference',
                           'fact',
                           'project',
                           'lesson',
                           'promise',
                           'event',
                           'import'
                       )),
    scope              TEXT NOT NULL,
    subject            TEXT NOT NULL DEFAULT '',
    current_revision   BIGINT NOT NULL,
    claim_status       TEXT NOT NULL CHECK (claim_status IN (
                           'supported',
                           'contradicted',
                           'superseded',
                           'inferred',
                           'insufficient_evidence',
                           'forgotten'
                       )),
    verification_state TEXT NOT NULL CHECK (verification_state IN (
                           'user_verified',
                           'observed',
                           'inferred',
                           'imported',
                           'unverified'
                       )),
    data_class         TEXT NOT NULL CHECK (data_class IN (
                           'public',
                           'personal',
                           'sensitive',
                           'restricted'
                       )),
    allowed_purposes   JSONB NOT NULL DEFAULT '[]'::jsonb,
    permitted_routes   JSONB NOT NULL DEFAULT '[]'::jsonb,
    pinned             BOOLEAN NOT NULL DEFAULT FALSE,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    content_body       TEXT,
    content_json       JSONB,
    artifact_refs      JSONB NOT NULL DEFAULT '[]'::jsonb,
    actor              TEXT NOT NULL,
    source_device_id   TEXT NOT NULL,
    source_type        TEXT NOT NULL,
    source_id          TEXT NOT NULL DEFAULT '',
    imported           BOOLEAN NOT NULL DEFAULT FALSE,
    source_sent_at     TIMESTAMPTZ,
    source_timezone    TEXT NOT NULL DEFAULT '',
    event_at           TIMESTAMPTZ,
    valid_from         TIMESTAMPTZ,
    valid_to           TIMESTAMPTZ,
    due_at             TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    supersedes_id      TEXT NOT NULL DEFAULT '',
    correction_reason  TEXT NOT NULL DEFAULT '',
    forgotten_at       TIMESTAMPTZ,
    fts                TSVECTOR GENERATED ALWAYS AS (
                           CASE
                               WHEN forgotten_at IS NOT NULL THEN ''::tsvector
                               ELSE to_tsvector('english', coalesce(scope, '') || ' ' || coalesce(subject, '') || ' ' || coalesce(content_body, ''))
                           END
                       ) STORED
);

CREATE INDEX IF NOT EXISTS idx_memory_claims_fts
    ON memory_claims USING GIN (fts);

CREATE INDEX IF NOT EXISTS idx_memory_claims_owner_scope_status
    ON memory_claims (owner_id, scope, claim_status);

CREATE INDEX IF NOT EXISTS idx_memory_claims_current_revision
    ON memory_claims (current_revision ASC);

CREATE INDEX IF NOT EXISTS idx_memory_claims_pinned
    ON memory_claims (owner_id, pinned)
    WHERE pinned = TRUE AND forgotten_at IS NULL;

CREATE TABLE IF NOT EXISTS memory_revisions (
    server_revision    BIGSERIAL PRIMARY KEY,
    memory_id          TEXT NOT NULL REFERENCES memory_claims(memory_id) ON DELETE CASCADE,
    owner_id           TEXT NOT NULL,
    schema_version     TEXT NOT NULL DEFAULT '1',
    operation          TEXT NOT NULL CHECK (operation IN (
                           'create',
                           'supersede',
                           'correct',
                           'conflict_resolve',
                           'forget'
                       )),
    base_revision      BIGINT NOT NULL DEFAULT 0,
    prior_revision     BIGINT,
    device_id          TEXT NOT NULL,
    client_mutation_id TEXT NOT NULL,
    payload_sha256     TEXT NOT NULL,
    record_type        TEXT NOT NULL CHECK (record_type IN (
                           'preference',
                           'fact',
                           'project',
                           'lesson',
                           'promise',
                           'event',
                           'import'
                       )),
    scope              TEXT NOT NULL,
    subject            TEXT NOT NULL DEFAULT '',
    claim_status       TEXT NOT NULL CHECK (claim_status IN (
                           'supported',
                           'contradicted',
                           'superseded',
                           'inferred',
                           'insufficient_evidence',
                           'forgotten'
                       )),
    verification_state TEXT NOT NULL CHECK (verification_state IN (
                           'user_verified',
                           'observed',
                           'inferred',
                           'imported',
                           'unverified'
                       )),
    data_class         TEXT NOT NULL CHECK (data_class IN (
                           'public',
                           'personal',
                           'sensitive',
                           'restricted'
                       )),
    allowed_purposes   JSONB NOT NULL DEFAULT '[]'::jsonb,
    permitted_routes   JSONB NOT NULL DEFAULT '[]'::jsonb,
    pinned             BOOLEAN NOT NULL DEFAULT FALSE,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    content_body       TEXT,
    content_json       JSONB,
    artifact_refs      JSONB NOT NULL DEFAULT '[]'::jsonb,
    actor              TEXT NOT NULL,
    source_device_id   TEXT NOT NULL,
    source_type        TEXT NOT NULL,
    source_id          TEXT NOT NULL DEFAULT '',
    imported           BOOLEAN NOT NULL DEFAULT FALSE,
    source_sent_at     TIMESTAMPTZ,
    source_timezone    TEXT NOT NULL DEFAULT '',
    event_at           TIMESTAMPTZ,
    valid_from         TIMESTAMPTZ,
    valid_to           TIMESTAMPTZ,
    due_at             TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    supersedes_id      TEXT NOT NULL DEFAULT '',
    correction_reason  TEXT NOT NULL DEFAULT '',
    CONSTRAINT uq_memory_revisions_device_mutation UNIQUE (device_id, client_mutation_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_revisions_memory_rev
    ON memory_revisions (memory_id, server_revision ASC);

CREATE INDEX IF NOT EXISTS idx_memory_revisions_owner_rev
    ON memory_revisions (owner_id, server_revision ASC);

CREATE TABLE IF NOT EXISTS memory_tombstones (
    memory_id          TEXT PRIMARY KEY,
    owner_id           TEXT NOT NULL,
    forget_revision    BIGINT NOT NULL,
    device_id          TEXT NOT NULL,
    client_mutation_id TEXT NOT NULL,
    deleted_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_memory_tombstones_owner_rev
    ON memory_tombstones (owner_id, forget_revision ASC);

CREATE TABLE IF NOT EXISTS memory_conflicts (
    conflict_id        TEXT PRIMARY KEY,
    memory_id          TEXT NOT NULL REFERENCES memory_claims(memory_id) ON DELETE CASCADE,
    owner_id           TEXT NOT NULL,
    base_revision      BIGINT NOT NULL,
    current_revision   BIGINT NOT NULL,
    device_id          TEXT NOT NULL,
    client_mutation_id TEXT NOT NULL,
    payload_sha256     TEXT NOT NULL,
    proposed_payload   JSONB NOT NULL,
    status             TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'dismissed')),
    resolved_revision  BIGINT,
    resolution_note    TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at        TIMESTAMPTZ,
    CONSTRAINT uq_memory_conflicts_device_mutation UNIQUE (device_id, client_mutation_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_conflicts_owner_status
    ON memory_conflicts (owner_id, status, created_at ASC);

CREATE TABLE IF NOT EXISTS memory_mutation_receipts (
    device_id          TEXT NOT NULL,
    client_mutation_id TEXT NOT NULL,
    payload_sha256     TEXT NOT NULL,
    outcome            TEXT NOT NULL CHECK (outcome IN ('committed', 'conflict', 'forgotten')),
    memory_id          TEXT NOT NULL,
    server_revision    BIGINT NOT NULL DEFAULT 0,
    conflict_id        TEXT NOT NULL DEFAULT '',
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, client_mutation_id)
);

CREATE TABLE IF NOT EXISTS device_sync_cursors (
    device_id     TEXT NOT NULL,
    owner_id      TEXT NOT NULL,
    last_revision BIGINT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, owner_id)
);

CREATE TABLE IF NOT EXISTS memory_retrieval_audit (
    audit_id           TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL,
    owner_id           TEXT NOT NULL,
    actor              TEXT NOT NULL DEFAULT '',
    device_id          TEXT NOT NULL DEFAULT '',
    purpose            TEXT NOT NULL,
    model_route        TEXT NOT NULL,
    query_params       JSONB NOT NULL DEFAULT '{}'::jsonb,
    supplied_revisions JSONB NOT NULL DEFAULT '[]'::jsonb,
    excluded_count     INT NOT NULL DEFAULT 0,
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_memory_retrieval_audit_owner_time
    ON memory_retrieval_audit (owner_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_memory_retrieval_audit_request
    ON memory_retrieval_audit (request_id);

CREATE TABLE IF NOT EXISTS device_outbox_events (
    event_seq        BIGSERIAL PRIMARY KEY,
    event_id         TEXT NOT NULL UNIQUE,
    owner_id         TEXT NOT NULL,
    target_device_id TEXT NOT NULL DEFAULT '',
    origin_kind      TEXT NOT NULL CHECK (origin_kind IN (
                         'memory_sync',
                         'handoff_result',
                         'routine_result',
                         'conflict_alert'
                     )),
    source_label     TEXT NOT NULL,
    related_memory_id TEXT NOT NULL DEFAULT '',
    related_revision BIGINT NOT NULL DEFAULT 0,
    related_task_id  TEXT NOT NULL DEFAULT '',
    payload          JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_device_outbox_events_owner_seq
    ON device_outbox_events (owner_id, event_seq ASC);

CREATE TABLE IF NOT EXISTS device_outbox_acks (
    device_id TEXT NOT NULL,
    event_seq BIGINT NOT NULL REFERENCES device_outbox_events(event_seq) ON DELETE CASCADE,
    acked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, event_seq)
);
CREATE TABLE IF NOT EXISTS memory_ledger_meta (
    singleton_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    ledger_epoch TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO memory_ledger_meta (singleton_id, ledger_epoch)
VALUES (1, 'epoch-' || md5(random()::text || clock_timestamp()::text))
ON CONFLICT (singleton_id) DO NOTHING;

