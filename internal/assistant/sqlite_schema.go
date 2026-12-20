package assistant

import (
	"context"
	"database/sql"
)

func EnsureSQLiteSchema(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, sqliteSchema); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, sqliteComponentLogsSchema); err != nil {
		return err
	}
	// Older databases retain their original CHECK constraint after CREATE IF NOT EXISTS.
	var legacy bool
	if err := tx.QueryRowContext(ctx, `SELECT instr(sql, '''uncertain''') = 0 OR instr(sql, '''dropped''') = 0 FROM sqlite_schema WHERE type='table' AND name='outbox_actions'`).Scan(&legacy); err != nil {
		return err
	}
	if legacy {
		const columns = "action_id,task_id,consumer,operation,payload,status,attempts,last_error,created_at,delivered_at"
		if _, err := tx.ExecContext(ctx, `ALTER TABLE outbox_actions RENAME TO outbox_actions_legacy;
 DROP INDEX IF EXISTS idx_outbox_actions_pending;
 DROP INDEX IF EXISTS idx_outbox_actions_task;`+sqliteOutboxSchema+
			"INSERT INTO outbox_actions ("+columns+") SELECT "+columns+" FROM outbox_actions_legacy; DROP TABLE outbox_actions_legacy;"); err != nil {
			return err
		}
	}
	var legacyProposals bool
	if err := tx.QueryRowContext(ctx, `SELECT instr(sql, '''approving''') = 0 FROM sqlite_schema WHERE type='table' AND name='self_evolve_proposals'`).Scan(&legacyProposals); err != nil {
		return err
	}
	if legacyProposals {
		var hasNotified, hasClaimInst, hasWorldTags bool
		_ = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('self_evolve_proposals') WHERE name = 'notified_at')`).Scan(&hasNotified)
		_ = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('self_evolve_proposals') WHERE name = 'claim_instance_id')`).Scan(&hasClaimInst)
		_ = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('self_evolve_proposals') WHERE name = 'world_tags')`).Scan(&hasWorldTags)
		notifiedExpr := "NULL"
		if hasNotified {
			notifiedExpr = "notified_at"
		}
		claimInstExpr := "''"
		if hasClaimInst {
			claimInstExpr = "claim_instance_id"
		}
		worldTagsExpr := "'[]'"
		if hasWorldTags {
			worldTagsExpr = "world_tags"
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE self_evolve_proposals RENAME TO self_evolve_proposals_legacy;
 DROP INDEX IF EXISTS idx_self_evolve_proposals_owner;`+sqliteSelfEvolveProposalsSchema+
			`INSERT INTO self_evolve_proposals (id,owner_id,persona_id,target_layer,status,base_version,proposed_diary_summary,proposed_observations,world_scope,world_subject,world_statement,rationale,source_diary_ids,applied_version,created_at,decided_at,notified_at,claim_instance_id,world_tags)
			 SELECT id,owner_id,persona_id,target_layer,status,base_version,proposed_diary_summary,proposed_observations,world_scope,world_subject,world_statement,rationale,source_diary_ids,applied_version,created_at,decided_at,`+notifiedExpr+`,`+claimInstExpr+`,`+worldTagsExpr+` FROM self_evolve_proposals_legacy;
 DROP TABLE self_evolve_proposals_legacy;`); err != nil {
			return err
		}
	}
	for _, col := range []struct {
		table string
		name  string
		ddl   string
	}{
		{"self_evolve_proposals", "world_tags", `ALTER TABLE self_evolve_proposals ADD COLUMN world_tags TEXT NOT NULL DEFAULT '[]'`},
		{"memory_candidates", "tags", `ALTER TABLE memory_candidates ADD COLUMN tags TEXT NOT NULL DEFAULT '[]'`},
		{"memory_candidates", "claim_instance_id", `ALTER TABLE memory_candidates ADD COLUMN claim_instance_id TEXT NOT NULL DEFAULT ''`},
		{"tasks", "domain", `ALTER TABLE tasks ADD COLUMN domain TEXT NOT NULL DEFAULT ''`},
	} {
		var present bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('`+col.table+`') WHERE name = ?)`, col.name).Scan(&present); err != nil {
			return err
		}
		if !present {
			if _, err := tx.ExecContext(ctx, col.ddl); err != nil {
				return err
			}
		}
	}
	// Backfill 005 priority queue and aggregator columns for existing SQLite databases.
	var hasPriority bool
	if err := tx.QueryRowContext(ctx, `SELECT instr(sql, 'dead_lettered_at') > 0 FROM sqlite_schema WHERE type='table' AND name='signals'`).Scan(&hasPriority); err != nil {
		return err
	}
	if !hasPriority {
		for _, stmt := range sqliteMigration005AlterStatements {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	// Backfill 006 memory tags columns for existing SQLite databases.
	var hasTags bool
	if err := tx.QueryRowContext(ctx, `SELECT instr(sql, 'tags') > 0 FROM sqlite_schema WHERE type='table' AND name='memory_claims'`).Scan(&hasTags); err != nil {
		return err
	}
	if !hasTags {
		for _, stmt := range []string{
			`ALTER TABLE memory_claims ADD COLUMN tags TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE memory_revisions ADD COLUMN tags TEXT NOT NULL DEFAULT '[]'`,
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	var hasDreamObservation bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('signals') WHERE name = 'dream_observed_ns')`).Scan(&hasDreamObservation); err != nil {
		return err
	}
	if !hasDreamObservation {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE signals ADD COLUMN dream_observed_ns INTEGER;
			UPDATE signals SET dream_observed_ns = 0 WHERE processed_at IS NOT NULL;
			CREATE INDEX idx_signals_dream_observed ON signals (dream_observed_ns) WHERE processed_at IS NOT NULL;`); err != nil {
			return err
		}
	}
	var hasDirectAudience bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('signals') WHERE name = 'is_direct')`).Scan(&hasDirectAudience); err != nil {
		return err
	}
	if !hasDirectAudience {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE signals ADD COLUMN is_direct BOOLEAN`); err != nil {
			return err
		}
	}
	var hasIssueDraft bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('tasks') WHERE name = 'issue_draft')`).Scan(&hasIssueDraft); err != nil {
		return err
	}
	if !hasIssueDraft {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE tasks ADD COLUMN issue_draft TEXT;
UPDATE tasks SET issue_draft = (
    SELECT json_object(
        'text', COALESCE(s.payload->>'text', ''),
        'repo', COALESCE(s.payload->>'repo', ''),
        'template', COALESCE(s.payload->>'template', ''),
        'question', COALESCE((
            SELECT oa.payload->'input'->>'text'
            FROM outbox_actions oa
            WHERE oa.task_id = tasks.id
              AND oa.action_id LIKE 'act-issue-draft-reply-%'
              AND oa.consumer LIKE 'reply.%'
              AND oa.operation = 'send'
            ORDER BY oa.created_at DESC, oa.action_id DESC LIMIT 1
        ), '')
    )
    FROM signals s
    WHERE s.source = 'assistant:offload' AND s.decision_task_id = tasks.id
      AND s.conversation_id = tasks.conversation_id AND s.payload->>'task_id' = tasks.id
      AND s.payload->>'action' = 'draft_github_issue'
    ORDER BY s.id DESC LIMIT 1
) WHERE status = 'waiting_user' AND issue_draft IS NULL;`); err != nil {
			return err
		}
	}
	var hasSearchTokens bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('memory_claims') WHERE name = 'search_tokens')`).Scan(&hasSearchTokens); err != nil {
		return err
	}
	if !hasSearchTokens {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE memory_claims ADD COLUMN search_tokens TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"diary_review_enabled", `ALTER TABLE self_evolve_settings ADD COLUMN diary_review_enabled BOOLEAN NOT NULL DEFAULT FALSE`},
		{"diary_review_time", `ALTER TABLE self_evolve_settings ADD COLUMN diary_review_time TEXT NOT NULL DEFAULT '04:00'`},
		{"last_diary_review_date", `ALTER TABLE self_evolve_settings ADD COLUMN last_diary_review_date TEXT NOT NULL DEFAULT ''`},
		{"last_diary_review_status", `ALTER TABLE self_evolve_settings ADD COLUMN last_diary_review_status TEXT NOT NULL DEFAULT ''`},
		{"last_diary_review_note", `ALTER TABLE self_evolve_settings ADD COLUMN last_diary_review_note TEXT NOT NULL DEFAULT ''`},
	} {
		var present bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('self_evolve_settings') WHERE name = ?)`, col.name).Scan(&present); err != nil {
			return err
		}
		if !present {
			if _, err := tx.ExecContext(ctx, col.ddl); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

var sqliteMigration005AlterStatements = []string{
	`ALTER TABLE signals ADD COLUMN priority INT NOT NULL DEFAULT 1`,
	`ALTER TABLE signals ADD COLUMN lane TEXT NOT NULL DEFAULT 'interactive'`,
	`ALTER TABLE signals ADD COLUMN provider TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN account_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN conversation_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN thread_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN reply_to_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN event_kind TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP`,
	`ALTER TABLE signals ADD COLUMN lease_owner TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN lease_expires_at TIMESTAMP`,
	`ALTER TABLE signals ADD COLUMN attempts INT NOT NULL DEFAULT 0`,
	`ALTER TABLE signals ADD COLUMN max_attempts INT NOT NULL DEFAULT 5`,
	`ALTER TABLE signals ADD COLUMN last_error TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE signals ADD COLUMN dead_lettered_at TIMESTAMP`,
	`CREATE INDEX IF NOT EXISTS idx_signals_priority_ready ON signals (lane, priority ASC, id ASC) WHERE processed_at IS NULL AND dead_lettered_at IS NULL`,
	`CREATE INDEX IF NOT EXISTS idx_signals_dead_letter ON signals (dead_lettered_at DESC) WHERE dead_lettered_at IS NOT NULL`,
	`ALTER TABLE tasks ADD COLUMN conversation_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN turn_id INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE tasks ADD COLUMN revision INT NOT NULL DEFAULT 1`,
	`ALTER TABLE tasks ADD COLUMN superseded_by TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN cancel_requested_at TIMESTAMP`,
	`ALTER TABLE tasks ADD COLUMN pool TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN approval_binding TEXT`,
	`CREATE INDEX IF NOT EXISTS idx_tasks_conversation ON tasks (conversation_id, updated_at DESC) WHERE conversation_id <> ''`,
}

const sqliteOutboxSchema = `CREATE TABLE IF NOT EXISTS outbox_actions (
    action_id    TEXT PRIMARY KEY,
    task_id      TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    consumer     TEXT NOT NULL,
    operation    TEXT NOT NULL,
    payload      TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'uncertain', 'delivered', 'dropped', 'failed')),
    attempts     INT NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    delivered_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_outbox_actions_pending
    ON outbox_actions (status, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_outbox_actions_task
    ON outbox_actions (task_id, created_at ASC);

`

const sqliteSelfEvolveProposalsSchema = `CREATE TABLE IF NOT EXISTS self_evolve_proposals (
    id                     TEXT PRIMARY KEY,
    owner_id               TEXT NOT NULL,
    persona_id             TEXT NOT NULL DEFAULT 'default',
    target_layer           TEXT NOT NULL CHECK (target_layer IN ('persona_notes', 'world_memory')),
    status                 TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approving', 'approved', 'rejected')),
    base_version           INTEGER NOT NULL DEFAULT 0,
    proposed_diary_summary TEXT NOT NULL DEFAULT '',
    proposed_observations  TEXT NOT NULL DEFAULT '',
    world_scope            TEXT NOT NULL DEFAULT '',
    world_subject          TEXT NOT NULL DEFAULT '',
    world_statement        TEXT NOT NULL DEFAULT '',
    rationale              TEXT NOT NULL DEFAULT '',
    source_diary_ids       TEXT NOT NULL DEFAULT '[]',
    applied_version        INTEGER NOT NULL DEFAULT 0,
    created_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    decided_at             TIMESTAMP,
    notified_at            TIMESTAMP,
    claim_instance_id      TEXT NOT NULL DEFAULT '',
    world_tags             TEXT NOT NULL DEFAULT '[]'
);

CREATE INDEX IF NOT EXISTS idx_self_evolve_proposals_owner
    ON self_evolve_proposals (owner_id, persona_id, created_at DESC);

`

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS memory_embedding_settings (
    owner_id TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    model TEXT NOT NULL DEFAULT '',
    min_similarity REAL NOT NULL DEFAULT 0.35,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS memory_claim_embeddings (
    memory_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    model TEXT NOT NULL,
    dims INTEGER NOT NULL,
    vector BLOB NOT NULL,
    content_sha256 TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_memory_claim_embeddings_owner_model ON memory_claim_embeddings (owner_id, model);

CREATE TABLE IF NOT EXISTS owner_profiles (
    owner_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL DEFAULT '',
    profile_markdown TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS github_watches (
    repo TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL,
    events TEXT NOT NULL,
    mode TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS signals (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    schema_version   TEXT NOT NULL DEFAULT '1',
    source           TEXT NOT NULL,
    event_id         TEXT NOT NULL,
    emitted_at       TIMESTAMP NOT NULL,
    actor            TEXT NOT NULL DEFAULT '',
    reply_target     TEXT,
    kind             TEXT NOT NULL,
    payload          TEXT NOT NULL DEFAULT '{}',
    received_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at     TIMESTAMP,
    decision_task_id TEXT NOT NULL DEFAULT '',
    priority         INT NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 3),
    lane             TEXT NOT NULL DEFAULT 'interactive' CHECK (lane IN ('interactive', 'backend')),
    provider         TEXT NOT NULL DEFAULT '',
    account_id       TEXT NOT NULL DEFAULT '',
    conversation_id  TEXT NOT NULL DEFAULT '',
    thread_id        TEXT NOT NULL DEFAULT '',
    reply_to_id      TEXT NOT NULL DEFAULT '',
    event_kind       TEXT NOT NULL DEFAULT '',
    is_direct        BOOLEAN,
    available_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    lease_owner      TEXT NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMP,
    attempts         INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts     INT NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    last_error       TEXT NOT NULL DEFAULT '',
    dead_lettered_at TIMESTAMP,
    CONSTRAINT uq_signals_source_event UNIQUE (source, event_id)
);

CREATE INDEX IF NOT EXISTS idx_signals_unprocessed
    ON signals (id ASC)
    WHERE processed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_signals_priority_ready
    ON signals (lane, priority ASC, id ASC)
    WHERE processed_at IS NULL AND dead_lettered_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_signals_dead_letter
    ON signals (dead_lettered_at DESC)
    WHERE dead_lettered_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS tasks (
    id                  TEXT PRIMARY KEY,
    title               TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN (
                            'new',
                            'active',
                            'waiting_user',
                            'waiting_consumer',
                            'waiting_worker',
                            'waiting_approval',
                            'completed',
                            'failed',
                            'cancelled'
                        )),
    origin_channel      TEXT,
    summary             TEXT NOT NULL DEFAULT '',
    conversation_id     TEXT NOT NULL DEFAULT '',
    turn_id             INTEGER NOT NULL DEFAULT 0,
    revision            INT NOT NULL DEFAULT 1 CHECK (revision > 0),
    superseded_by       TEXT NOT NULL DEFAULT '',
    cancel_requested_at TIMESTAMP,
    pool                TEXT NOT NULL DEFAULT '',
    domain              TEXT NOT NULL DEFAULT '',
    approval_binding    TEXT,
    issue_draft TEXT,
    created_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tasks_conversation
    ON tasks (conversation_id, updated_at DESC)
    WHERE conversation_id <> '';

CREATE INDEX IF NOT EXISTS idx_tasks_status_updated
    ON tasks (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS task_events (
    id              TEXT PRIMARY KEY,
    task_id         TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    signal_source   TEXT NOT NULL,
    signal_event_id TEXT NOT NULL,
    from_status     TEXT NOT NULL DEFAULT '',
    to_status       TEXT NOT NULL,
    rationale       TEXT NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_task_events_task_created
    ON task_events (task_id, created_at ASC);

` + sqliteOutboxSchema + `
CREATE TABLE IF NOT EXISTS memories (
    id            TEXT PRIMARY KEY,
    kind          TEXT NOT NULL CHECK (kind IN ('preference', 'fact', 'project', 'lesson')),
    scope         TEXT NOT NULL,
    statement     TEXT NOT NULL,
    evidence_refs TEXT NOT NULL DEFAULT '[]',
    source        TEXT NOT NULL CHECK (source IN ('assistant_inferred', 'dream_consolidated', 'human_edit')),
    status        TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'superseded', 'retracted')),
    superseded_by TEXT NOT NULL DEFAULT '',
    dream_run_id  TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    valid_until   TIMESTAMP,
    revision      INT NOT NULL DEFAULT 1,
    fts           TEXT GENERATED ALWAYS AS (
                      (coalesce(scope, '') || ' ' || coalesce(statement, ''))
                  ) STORED
);

CREATE INDEX IF NOT EXISTS idx_memories_fts
    ON memories (fts);

CREATE INDEX IF NOT EXISTS idx_memories_scope_status
    ON memories (scope, status);

CREATE TABLE IF NOT EXISTS memory_candidates (
    id TEXT PRIMARY KEY, owner_id TEXT NOT NULL, scope TEXT NOT NULL DEFAULT 'core',
    record_type TEXT NOT NULL DEFAULT 'preference', subject TEXT NOT NULL, statement TEXT NOT NULL,
    rationale TEXT NOT NULL DEFAULT '', durability TEXT NOT NULL DEFAULT 'permanent',
    valid_to TIMESTAMP, status TEXT NOT NULL DEFAULT 'pending', evidence_count INTEGER NOT NULL DEFAULT 1,
    normalized_key TEXT NOT NULL, source_signal_id TEXT NOT NULL DEFAULT '',
    approved_memory_id TEXT NOT NULL DEFAULT '', created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, decided_at TIMESTAMP,
    tags TEXT NOT NULL DEFAULT '[]', claim_instance_id TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_memory_candidates_owner_status_updated
    ON memory_candidates (owner_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS dream_runs (
    id              TEXT PRIMARY KEY,
    started_at      TIMESTAMP NOT NULL,
    finished_at     TIMESTAMP,
    watermark_from  TIMESTAMP NOT NULL,
    watermark_to    TIMESTAMP NOT NULL,
    signals_scanned INT NOT NULL DEFAULT 0,
    entries_updated INT NOT NULL DEFAULT 0,
    entries_pruned  INT NOT NULL DEFAULT 0,
    proposals_count INT NOT NULL DEFAULT 0,
    status          TEXT NOT NULL CHECK (status IN ('completed', 'skipped', 'failed', 'rolled_back')),
    error           TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS improvement_proposals (
    id            TEXT PRIMARY KEY,
    dream_run_id  TEXT NOT NULL REFERENCES dream_runs(id) ON DELETE CASCADE,
    tier          TEXT NOT NULL CHECK (tier IN ('tier_a', 'tier_b', 'tier_c')),
    target        TEXT NOT NULL,
    description   TEXT NOT NULL,
    diff          TEXT NOT NULL,
    evidence_refs TEXT NOT NULL DEFAULT '[]',
    applied       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_improvement_proposals_tier_applied
    ON improvement_proposals (tier, applied);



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
    allowed_purposes   TEXT NOT NULL DEFAULT '[]',
    permitted_routes   TEXT NOT NULL DEFAULT '[]',
    tags               TEXT NOT NULL DEFAULT '[]',
    search_tokens      TEXT NOT NULL DEFAULT '',
    pinned             BOOLEAN NOT NULL DEFAULT FALSE,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    content_body       TEXT,
    content_json       TEXT,
    artifact_refs      TEXT NOT NULL DEFAULT '[]',
    actor              TEXT NOT NULL,
    source_device_id   TEXT NOT NULL,
    source_type        TEXT NOT NULL,
    source_id          TEXT NOT NULL DEFAULT '',
    imported           BOOLEAN NOT NULL DEFAULT FALSE,
    source_sent_at     TIMESTAMP,
    source_timezone    TEXT NOT NULL DEFAULT '',
    event_at           TIMESTAMP,
    valid_from         TIMESTAMP,
    valid_to           TIMESTAMP,
    due_at             TIMESTAMP,
    completed_at       TIMESTAMP,
    recorded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    supersedes_id      TEXT NOT NULL DEFAULT '',
    correction_reason  TEXT NOT NULL DEFAULT '',
    forgotten_at       TIMESTAMP,
    fts                TEXT GENERATED ALWAYS AS (
                           CASE
                               WHEN forgotten_at IS NOT NULL THEN ''
                               ELSE (coalesce(scope, '') || ' ' || coalesce(subject, '') || ' ' || coalesce(content_body, ''))
                           END
                       ) STORED
);

CREATE INDEX IF NOT EXISTS idx_memory_claims_fts
    ON memory_claims (fts);

CREATE INDEX IF NOT EXISTS idx_memory_claims_owner_scope_status
    ON memory_claims (owner_id, scope, claim_status);

CREATE INDEX IF NOT EXISTS idx_memory_claims_current_revision
    ON memory_claims (current_revision ASC);

CREATE INDEX IF NOT EXISTS idx_memory_claims_pinned
    ON memory_claims (owner_id, pinned)
    WHERE pinned = TRUE AND forgotten_at IS NULL;

CREATE TABLE IF NOT EXISTS memory_revisions (
    server_revision    INTEGER PRIMARY KEY AUTOINCREMENT,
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
    allowed_purposes   TEXT NOT NULL DEFAULT '[]',
    permitted_routes   TEXT NOT NULL DEFAULT '[]',
    tags               TEXT NOT NULL DEFAULT '[]',
    pinned             BOOLEAN NOT NULL DEFAULT FALSE,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    content_body       TEXT,
    content_json       TEXT,
    artifact_refs      TEXT NOT NULL DEFAULT '[]',
    actor              TEXT NOT NULL,
    source_device_id   TEXT NOT NULL,
    source_type        TEXT NOT NULL,
    source_id          TEXT NOT NULL DEFAULT '',
    imported           BOOLEAN NOT NULL DEFAULT FALSE,
    source_sent_at     TIMESTAMP,
    source_timezone    TEXT NOT NULL DEFAULT '',
    event_at           TIMESTAMP,
    valid_from         TIMESTAMP,
    valid_to           TIMESTAMP,
    due_at             TIMESTAMP,
    completed_at       TIMESTAMP,
    recorded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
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
    deleted_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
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
    proposed_payload   TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'dismissed')),
    resolved_revision  BIGINT,
    resolution_note    TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at        TIMESTAMP,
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
    recorded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, client_mutation_id)
);

CREATE TABLE IF NOT EXISTS device_sync_cursors (
    device_id     TEXT NOT NULL,
    owner_id      TEXT NOT NULL,
    last_revision BIGINT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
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
    query_params       TEXT NOT NULL DEFAULT '{}',
    supplied_revisions TEXT NOT NULL DEFAULT '[]',
    excluded_count     INT NOT NULL DEFAULT 0,
    recorded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_memory_retrieval_audit_owner_time
    ON memory_retrieval_audit (owner_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_memory_retrieval_audit_request
    ON memory_retrieval_audit (request_id);

CREATE TABLE IF NOT EXISTS device_outbox_events (
    event_seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id         TEXT NOT NULL UNIQUE,
    owner_id         TEXT NOT NULL,
    target_device_id TEXT NOT NULL DEFAULT '',
    origin_kind      TEXT NOT NULL CHECK (origin_kind IN (
                         'memory_sync',
                         'handoff_result',
                         'routine_result',
                         'conflict_alert','snapshot_diff'
                     )),
    source_label     TEXT NOT NULL,
    related_memory_id TEXT NOT NULL DEFAULT '',
    related_revision BIGINT NOT NULL DEFAULT 0,
    related_task_id  TEXT NOT NULL DEFAULT '',
    payload          TEXT NOT NULL DEFAULT '{}',
    created_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_device_outbox_events_owner_seq
    ON device_outbox_events (owner_id, event_seq ASC);

CREATE TABLE IF NOT EXISTS device_outbox_acks (
    device_id TEXT NOT NULL,
    event_seq BIGINT NOT NULL REFERENCES device_outbox_events(event_seq) ON DELETE CASCADE,
    acked_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, event_seq)
);
CREATE TABLE IF NOT EXISTS memory_ledger_meta (
    singleton_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    ledger_epoch TEXT NOT NULL,
    next_revision INTEGER NOT NULL DEFAULT 0,
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO memory_ledger_meta (singleton_id, ledger_epoch)
VALUES (1, 'epoch-' || lower(hex(randomblob(16))))
ON CONFLICT (singleton_id) DO NOTHING;




CREATE VIEW IF NOT EXISTS memory_revisions_server_revision_seq AS
SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='memory_revisions'),0) AS last_value, 1 AS is_called;

CREATE TRIGGER IF NOT EXISTS track_memory_revision AFTER INSERT ON memory_revisions
BEGIN
 UPDATE memory_ledger_meta SET next_revision=max(next_revision, NEW.server_revision) WHERE singleton_id=1;
END;

CREATE TABLE IF NOT EXISTS user_snapshots (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL CHECK(snapshot_version>=0),
 parent_version BIGINT NOT NULL CHECK(parent_version>=0), base_revision BIGINT NOT NULL CHECK(base_revision>=0),
 compiled_by_model TEXT NOT NULL, created_at TIMESTAMP NOT NULL, command_id TEXT NOT NULL, command_sha256 TEXT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version), UNIQUE(owner_id,ledger_epoch,command_id),
 CHECK(snapshot_version=0 OR snapshot_version=parent_version+1)
);
CREATE TABLE IF NOT EXISTS user_snapshot_aspects (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, aspect TEXT NOT NULL CHECK (length(aspect) BETWEEN 1 AND 32 AND aspect GLOB '[a-z]*' AND aspect NOT GLOB '*[^a-z0-9_]*'),
 introduced_version BIGINT NOT NULL, PRIMARY KEY(owner_id,ledger_epoch,aspect),
 FOREIGN KEY(owner_id,ledger_epoch,introduced_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version)
);
CREATE TABLE IF NOT EXISTS user_snapshot_slots (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 key TEXT NOT NULL, value_code TEXT NOT NULL, scope TEXT NOT NULL, aspect TEXT NOT NULL CHECK (length(aspect) BETWEEN 1 AND 32 AND aspect GLOB '[a-z]*' AND aspect NOT GLOB '*[^a-z0-9_]*'), kind TEXT NOT NULL,
 tag TEXT NOT NULL, tier TEXT NOT NULL, state TEXT NOT NULL, sensitivity_class TEXT NOT NULL,
 evidence_count INTEGER NOT NULL CHECK(evidence_count>=0), last_reinforced_at TIMESTAMP NOT NULL, expires_at TIMESTAMP,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version),
 FOREIGN KEY(owner_id,ledger_epoch,aspect) REFERENCES user_snapshot_aspects(owner_id,ledger_epoch,aspect)
);
CREATE TABLE IF NOT EXISTS user_snapshot_slot_sources (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 memory_id TEXT NOT NULL, server_revision BIGINT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id,memory_id,server_revision),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version,slot_id) REFERENCES user_snapshot_slots(owner_id,ledger_epoch,snapshot_version,slot_id)
);
CREATE INDEX IF NOT EXISTS user_snapshot_slot_sources_reverse ON user_snapshot_slot_sources(owner_id,ledger_epoch,memory_id,server_revision);
CREATE TABLE IF NOT EXISTS user_snapshot_aspect_proposals (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, proposal_id TEXT NOT NULL, aspect TEXT NOT NULL CHECK (length(aspect) BETWEEN 1 AND 32 AND aspect GLOB '[a-z]*' AND aspect NOT GLOB '*[^a-z0-9_]*' AND aspect <> 'core'),
 sources TEXT NOT NULL CHECK(json_type(sources)='array'), status TEXT NOT NULL CHECK(status IN ('pending','confirmed','rejected')),
 proposed_version BIGINT NOT NULL, PRIMARY KEY(owner_id,ledger_epoch,proposal_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS user_snapshot_pending_aspect ON user_snapshot_aspect_proposals(owner_id,ledger_epoch,aspect) WHERE status='pending';
CREATE TABLE IF NOT EXISTS user_snapshot_observations (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 session_id TEXT NOT NULL, memory_id TEXT NOT NULL, server_revision BIGINT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id,session_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version,slot_id) REFERENCES user_snapshot_slots(owner_id,ledger_epoch,snapshot_version,slot_id)
);
CREATE TABLE IF NOT EXISTS user_snapshot_digests (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, digest_id TEXT NOT NULL, from_version BIGINT NOT NULL,
 to_version BIGINT NOT NULL, changes TEXT NOT NULL CHECK(json_type(changes)='array'), created_at TIMESTAMP NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,digest_id), UNIQUE(owner_id,ledger_epoch,from_version,to_version)
);
CREATE TABLE IF NOT EXISTS turn_context_manifests (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, turn_id TEXT NOT NULL, request_id TEXT NOT NULL,
 device_id TEXT NOT NULL, model_route TEXT NOT NULL, purpose TEXT NOT NULL, snapshot_version BIGINT NOT NULL,
 loaded_aspects TEXT NOT NULL CHECK(json_type(loaded_aspects)='array'), recorded_at TIMESTAMP NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,turn_id), UNIQUE(owner_id,ledger_epoch,request_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version)
);
CREATE TABLE IF NOT EXISTS turn_manifest_materials (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, turn_id TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal>=0),
 material_id TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('slot','revision','attachment','external','tool')),
 ref_id TEXT NOT NULL, sha256 TEXT NOT NULL CHECK(length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-f]*'), scope TEXT NOT NULL, aspect TEXT NOT NULL CHECK (length(aspect) BETWEEN 1 AND 32 AND aspect GLOB '[a-z]*' AND aspect NOT GLOB '*[^a-z0-9_]*'),
 sources TEXT NOT NULL CHECK(json_type(sources)='array'),
 PRIMARY KEY(owner_id,ledger_epoch,turn_id,ordinal), UNIQUE(owner_id,ledger_epoch,turn_id,material_id),
 FOREIGN KEY(owner_id,ledger_epoch,turn_id) REFERENCES turn_context_manifests(owner_id,ledger_epoch,turn_id)
);

CREATE TABLE IF NOT EXISTS handoffs (
  handoff_id text PRIMARY KEY CHECK (length(handoff_id)=34 AND substr(handoff_id,1,2)='h_' AND substr(handoff_id,3) NOT GLOB '*[^0-9a-f]*'),
  owner_id text NOT NULL, device_id text NOT NULL, client_request_id text NOT NULL,
  request_hash text NOT NULL CHECK (length(request_hash)=64 AND request_hash NOT GLOB '*[^0-9a-f]*'),
  offer TEXT NOT NULL CHECK (json_type(offer)='object'),
  deadline TIMESTAMP NOT NULL, dagu_dag text NOT NULL, dagu_run_id text NOT NULL,
  worker_route text NOT NULL, selected_worker_id text NOT NULL DEFAULT '', state text NOT NULL CHECK (state IN
    ('accepted','dispatched','uncertain','worker_claimed','verified','verification_failed','expired','cancelled')),
  generation bigint NOT NULL DEFAULT 0 CHECK (generation>=0),
  claim TEXT, claim_device_id text, verification TEXT, verifier_device_id text,
  UNIQUE(owner_id,device_id,client_request_id), UNIQUE(owner_id,handoff_id), UNIQUE(dagu_dag,dagu_run_id),
  CHECK (dagu_run_id=handoff_id),
  CHECK ((claim IS NULL)=(claim_device_id IS NULL)),
  CHECK ((verification IS NULL)=(verifier_device_id IS NULL)),
  CHECK ((state IN ('verified','verification_failed'))=(verification IS NOT NULL)),
  CHECK (state NOT IN ('worker_claimed','verified','verification_failed') OR claim IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS routine_versions (
  owner_id text NOT NULL, routine_id text NOT NULL, version bigint NOT NULL CHECK(version>0),
  effective_at TIMESTAMP NOT NULL, definition TEXT NOT NULL CHECK(json_type(definition)='object'),
  PRIMARY KEY(owner_id,routine_id,version),
  FOREIGN KEY(owner_id,routine_id) REFERENCES routine_heads(owner_id,routine_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE IF NOT EXISTS routine_heads (
  routine_id text PRIMARY KEY CHECK(length(routine_id)=34 AND substr(routine_id,1,2)='r_' AND substr(routine_id,3) NOT GLOB '*[^0-9a-f]*'),
  owner_id text NOT NULL, active_version bigint NOT NULL, cursor_at TIMESTAMP NOT NULL,
  UNIQUE(owner_id,routine_id),
  FOREIGN KEY(owner_id,routine_id,active_version) REFERENCES routine_versions(owner_id,routine_id,version)
    DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE IF NOT EXISTS routine_occurrences (
  owner_id text NOT NULL, routine_id text NOT NULL, scheduled_for TIMESTAMP NOT NULL,
  version bigint NOT NULL, deadline TIMESTAMP NOT NULL CHECK(deadline>scheduled_for),
  state text NOT NULL CHECK(state IN ('scheduled','dispatched','deferred','uncertain','succeeded','failed','skipped','expired')),
  reason text NOT NULL DEFAULT '', handoff_id text UNIQUE,
  PRIMARY KEY(owner_id,routine_id,scheduled_for),
  FOREIGN KEY(owner_id,routine_id,version) REFERENCES routine_versions(owner_id,routine_id,version),
  FOREIGN KEY(owner_id,handoff_id) REFERENCES handoffs(owner_id,handoff_id),
  CHECK(strftime('%f',scheduled_for) LIKE '%.000'),
  CHECK(state NOT IN ('dispatched','uncertain','succeeded') OR handoff_id IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS self_evolve_settings (
    owner_id                 TEXT PRIMARY KEY,
    diary_enabled            BOOLEAN NOT NULL DEFAULT FALSE,
    sleep_enabled            BOOLEAN NOT NULL DEFAULT FALSE,
    auto_apply_persona_notes BOOLEAN NOT NULL DEFAULT FALSE,
    timezone                 TEXT NOT NULL DEFAULT 'UTC',
    idle_cooldown_seconds    INTEGER NOT NULL DEFAULT 60 CHECK (idle_cooldown_seconds BETWEEN 0 AND 3600),
    diary_review_enabled     BOOLEAN NOT NULL DEFAULT FALSE,
    diary_review_time        TEXT NOT NULL DEFAULT '04:00',
    last_diary_review_date   TEXT NOT NULL DEFAULT '',
    last_diary_review_status TEXT NOT NULL DEFAULT '',
    last_diary_review_note   TEXT NOT NULL DEFAULT '',
    updated_at               TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS self_evolve_persona_state (
    owner_id         TEXT NOT NULL,
    persona_id       TEXT NOT NULL DEFAULT 'default',
    version          INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    diary_summary    TEXT NOT NULL DEFAULT '',
    observations     TEXT NOT NULL DEFAULT '',
    last_sleep_at    TIMESTAMP,
    last_sleep_note  TEXT NOT NULL DEFAULT '',
    updated_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (owner_id, persona_id)
);

CREATE TABLE IF NOT EXISTS self_evolve_persona_versions (
    owner_id      TEXT NOT NULL,
    persona_id    TEXT NOT NULL DEFAULT 'default',
    version       INTEGER NOT NULL CHECK (version > 0),
    diary_summary TEXT NOT NULL DEFAULT '',
    observations  TEXT NOT NULL DEFAULT '',
    reason        TEXT NOT NULL DEFAULT '',
    proposal_id   TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (owner_id, persona_id, version)
);

CREATE TABLE IF NOT EXISTS self_evolve_diary_entries (
    id                 TEXT PRIMARY KEY,
    owner_id           TEXT NOT NULL,
    persona_id         TEXT NOT NULL DEFAULT 'default',
    diary_date         TEXT NOT NULL,
    content            TEXT NOT NULL,
    source_signal_id   TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sleep_processed_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_self_evolve_diary_lookup
    ON self_evolve_diary_entries (owner_id, persona_id, diary_date DESC, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_self_evolve_diary_unprocessed
    ON self_evolve_diary_entries (owner_id, persona_id, diary_date ASC)
    WHERE sleep_processed_at IS NULL;

CREATE TABLE IF NOT EXISTS self_evolve_proposals (
    id                     TEXT PRIMARY KEY,
    owner_id               TEXT NOT NULL,
    persona_id             TEXT NOT NULL DEFAULT 'default',
    target_layer           TEXT NOT NULL CHECK (target_layer IN ('persona_notes', 'world_memory')),
    status                 TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approving', 'approved', 'rejected')),
    base_version           INTEGER NOT NULL DEFAULT 0,
    proposed_diary_summary TEXT NOT NULL DEFAULT '',
    proposed_observations  TEXT NOT NULL DEFAULT '',
    world_scope            TEXT NOT NULL DEFAULT '',
    world_subject          TEXT NOT NULL DEFAULT '',
    world_statement        TEXT NOT NULL DEFAULT '',
    rationale              TEXT NOT NULL DEFAULT '',
    source_diary_ids       TEXT NOT NULL DEFAULT '[]',
    applied_version        INTEGER NOT NULL DEFAULT 0,
    created_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    decided_at             TIMESTAMP,
    notified_at            TIMESTAMP,
    claim_instance_id      TEXT NOT NULL DEFAULT '',
    world_tags             TEXT NOT NULL DEFAULT '[]'
);

CREATE INDEX IF NOT EXISTS idx_self_evolve_proposals_owner
    ON self_evolve_proposals (owner_id, persona_id, created_at DESC);

CREATE TABLE IF NOT EXISTS runtime_settings (
    scope          TEXT PRIMARY KEY,
    version        INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    overrides_json TEXT NOT NULL DEFAULT '{}',
    updated_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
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
    created_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_runtime_settings_audit_scope_created
    ON runtime_settings_audit (scope, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS persona_affect_settings (
    owner_id   TEXT PRIMARY KEY,
    enabled    BOOLEAN NOT NULL DEFAULT FALSE,
    mode       TEXT NOT NULL DEFAULT 'companion' CHECK (mode IN ('companion', 'full')),
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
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
    afterglow_until   TIMESTAMP,
    turns_since_event INTEGER NOT NULL DEFAULT 0 CHECK (turns_since_event >= 0),
    want_updated_at   TIMESTAMP,
    last_event_at     TIMESTAMP,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (owner_id, persona_id)
);

CREATE TABLE IF NOT EXISTS sticker_settings (
    owner_id                  TEXT PRIMARY KEY,
    enabled                   BOOLEAN NOT NULL DEFAULT FALSE,
    self_gen_enabled          BOOLEAN NOT NULL DEFAULT FALSE,
    auto_tag_vision           BOOLEAN NOT NULL DEFAULT TRUE,
    target_size               INTEGER NOT NULL DEFAULT 512 CHECK (target_size IN (256, 384, 512)),
    self_gen_daily_limit      INTEGER NOT NULL DEFAULT 5 CHECK (self_gen_daily_limit BETWEEN 0 AND 50),
    self_gen_cooldown_minutes INTEGER NOT NULL DEFAULT 15 CHECK (self_gen_cooldown_minutes BETWEEN 0 AND 1440),
    updated_at                TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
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
    last_used_at TIMESTAMP,
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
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
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_sticker_gen_events_owner_created
    ON sticker_gen_events (owner_id, created_at DESC);

CREATE TABLE IF NOT EXISTS github_issue_template_meta (
    owner_id        TEXT PRIMARY KEY,
    defaults_seeded BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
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
    created_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (owner_id, repo_scope, slug)
);

CREATE INDEX IF NOT EXISTS idx_github_issue_templates_owner_scope
    ON github_issue_templates (owner_id, enabled, repo_scope, sort_order, slug);

CREATE TABLE IF NOT EXISTS a2a_rooms (
    room_id               TEXT PRIMARY KEY,
    owner_id              TEXT NOT NULL,
    title                 TEXT NOT NULL,
    topic                 TEXT NOT NULL DEFAULT '',
    task_context          TEXT NOT NULL DEFAULT '',
    allowed_memory_scopes TEXT NOT NULL DEFAULT '[]',
    status                TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    default_ask_budget    INTEGER NOT NULL DEFAULT 4 CHECK (default_ask_budget BETWEEN 1 AND 16),
    stale_timeout_seconds INTEGER NOT NULL DEFAULT 300 CHECK (stale_timeout_seconds BETWEEN 30 AND 86400),
    created_by            TEXT NOT NULL DEFAULT '',
    created_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    closed_at             TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_a2a_rooms_owner_status
    ON a2a_rooms (owner_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS a2a_room_members (
    room_id       TEXT NOT NULL REFERENCES a2a_rooms(room_id) ON DELETE CASCADE,
    agent_id      TEXT NOT NULL,
    device_id     TEXT NOT NULL DEFAULT '',
    role          TEXT NOT NULL DEFAULT 'worker' CHECK (role IN ('super', 'worker', 'reviewer', 'observer')),
    capabilities  TEXT NOT NULL DEFAULT '[]',
    last_read_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_read_seq >= 0),
    last_seen_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    joined_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (room_id, agent_id)
);

CREATE INDEX IF NOT EXISTS idx_a2a_room_members_device
    ON a2a_room_members (device_id, room_id);

CREATE TABLE IF NOT EXISTS a2a_room_messages (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id    TEXT NOT NULL UNIQUE,
    room_id       TEXT NOT NULL REFERENCES a2a_rooms(room_id) ON DELETE CASCADE,
    sender_agent  TEXT NOT NULL,
    sender_node   TEXT NOT NULL,
    sender_seq    INTEGER NOT NULL CHECK (sender_seq > 0),
    lamport_clock INTEGER NOT NULL CHECK (lamport_clock > 0),
    kind          TEXT NOT NULL CHECK (kind IN ('post', 'ask', 'answer', 'status', 'watchdog')),
    body          TEXT NOT NULL,
    mentions      TEXT NOT NULL DEFAULT '[]',
    reply_to      TEXT NOT NULL DEFAULT '',
    ask_id        TEXT NOT NULL DEFAULT '',
    parent_ask_id TEXT NOT NULL DEFAULT '',
    ask_target    TEXT NOT NULL DEFAULT '',
    ask_chain     TEXT NOT NULL DEFAULT '[]',
    ask_budget    INTEGER NOT NULL DEFAULT 0 CHECK (ask_budget >= 0),
    ask_status    TEXT NOT NULL DEFAULT '' CHECK (ask_status IN ('', 'open', 'answered', 'timed_out', 'cancelled')),
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (room_id, sender_agent, sender_seq)
);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_room_seq
    ON a2a_room_messages (room_id, seq ASC);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_room_clock
    ON a2a_room_messages (room_id, lamport_clock ASC, sender_node ASC, seq ASC);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_open_asks
    ON a2a_room_messages (room_id, ask_status, created_at ASC)
    WHERE ask_status = 'open';

CREATE TABLE IF NOT EXISTS proactive_turns (
    id               TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    outbox_action_id TEXT NOT NULL DEFAULT '',
    owner_id         TEXT NOT NULL,
    conversation_id  TEXT NOT NULL,
    channel          TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('proactive_chat', 'approval_alert', 'approval_reminder', 'self_evolve_digest')),
    ref_id           TEXT NOT NULL DEFAULT '',
    trigger_source   TEXT NOT NULL DEFAULT '',
    local_only       BOOLEAN NOT NULL DEFAULT FALSE,
    untrusted_source BOOLEAN NOT NULL DEFAULT FALSE,
    source_refs      TEXT NOT NULL DEFAULT '[]',
    text             TEXT NOT NULL,
    sticker_id       TEXT NOT NULL DEFAULT '',
    rationale        TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'uncertain', 'dropped_quiet', 'failed')),
    acknowledged_at  TIMESTAMP,
    created_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    delivered_at     TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_conv
    ON proactive_turns (owner_id, conversation_id, status, delivered_at DESC);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_owner_kind
    ON proactive_turns (owner_id, kind, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_ref
    ON proactive_turns (kind, ref_id);

CREATE INDEX IF NOT EXISTS idx_proactive_turns_outbox
    ON proactive_turns (outbox_action_id) WHERE outbox_action_id <> '';

CREATE TABLE IF NOT EXISTS telegram_message_refs (
    chat_id    INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    owner_id   TEXT NOT NULL DEFAULT '',
    direction  TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
    kind       TEXT NOT NULL CHECK (kind IN ('chat', 'proactive_chat', 'approval', 'self_evolve_digest')),
    ref_id     TEXT NOT NULL DEFAULT '',
    local_only BOOLEAN NOT NULL DEFAULT FALSE,
    snippet    TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (chat_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_tg_msg_refs_ref
    ON telegram_message_refs (ref_id) WHERE ref_id <> '';

CREATE INDEX IF NOT EXISTS idx_tg_msg_refs_created
    ON telegram_message_refs (created_at);

CREATE TABLE IF NOT EXISTS memory_tags (
    tag_id       TEXT PRIMARY KEY,
    owner_id     TEXT NOT NULL,
    slug         TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    description  TEXT NOT NULL DEFAULT '',
    visibility   TEXT NOT NULL DEFAULT 'shared' CHECK (visibility IN ('shared', 'local_only')),
    source       TEXT NOT NULL DEFAULT 'owner' CHECK (source IN ('owner', 'assistant', 'dreaming', 'backfill')),
    archived_at  TIMESTAMP,
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (owner_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_memory_tags_owner_active
    ON memory_tags (owner_id, slug) WHERE archived_at IS NULL;

CREATE TABLE IF NOT EXISTS memory_claim_tags (
    memory_id   TEXT NOT NULL REFERENCES memory_claims(memory_id) ON DELETE CASCADE,
    tag_id      TEXT NOT NULL REFERENCES memory_tags(tag_id) ON DELETE CASCADE,
    assigned_by TEXT NOT NULL DEFAULT 'owner' CHECK (assigned_by IN ('owner', 'assistant', 'dreaming', 'backfill')),
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (memory_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_memory_claim_tags_tag
    ON memory_claim_tags (tag_id, memory_id);

CREATE TABLE IF NOT EXISTS capability_privileges (
    account              TEXT NOT NULL,
    action               TEXT NOT NULL,
    domain               TEXT NOT NULL DEFAULT 'ops' CHECK (domain IN ('ops', 'personal')),
    level                TEXT NOT NULL DEFAULT 'L0' CHECK (level IN ('L0', 'L1', 'L2', 'L3')),
    policy_revision      INTEGER NOT NULL DEFAULT 0 CHECK (policy_revision >= 0),
    breaker_tripped      BOOLEAN NOT NULL DEFAULT FALSE,
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_error           TEXT NOT NULL DEFAULT '' CHECK (last_error IN ('', 'failure', 'unknown', 'owner_undo')),
    updated_at           TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by           TEXT NOT NULL DEFAULT 'system' CHECK (updated_by IN ('system', 'owner', 'breaker')),
    PRIMARY KEY (account, action),
    CHECK (NOT breaker_tripped OR level = 'L2'),
    CHECK (policy_revision > 0 OR level = 'L0')
);

CREATE TABLE IF NOT EXISTS capability_telemetry (
    account          TEXT NOT NULL,
    action           TEXT NOT NULL,
    poll_count       INTEGER NOT NULL DEFAULT 0 CHECK (poll_count >= 0),
    owner_actions    INTEGER NOT NULL DEFAULT 0 CHECK (owner_actions >= 0),
    approvals        INTEGER NOT NULL DEFAULT 0 CHECK (approvals >= 0),
    rejections       INTEGER NOT NULL DEFAULT 0 CHECK (rejections >= 0),
    failures         INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
    unknown_outcomes INTEGER NOT NULL DEFAULT 0 CHECK (unknown_outcomes >= 0),
    updated_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (account, action),
    FOREIGN KEY (account, action) REFERENCES capability_privileges (account, action) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS reminder_proposals (
    id                    TEXT PRIMARY KEY NOT NULL,
    owner_id              TEXT NOT NULL,
    account               TEXT NOT NULL,
    action                TEXT NOT NULL,
    title                 TEXT NOT NULL,
    notes                 TEXT NOT NULL DEFAULT '',
    due_at                TEXT,
    preview_text          TEXT NOT NULL,
    canonical_args_sha256 TEXT NOT NULL,
    policy_revision       TEXT NOT NULL,
    expires_at            TIMESTAMP NOT NULL,
    status                TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'expired')),
    receipt_id            TEXT UNIQUE,
    decided_at            TIMESTAMP,
    created_at            TIMESTAMP NOT NULL,
    CHECK ((status = 'approved') = (receipt_id IS NOT NULL)),
    CHECK ((status = 'pending') = (decided_at IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_reminder_proposals_owner_status
    ON reminder_proposals (owner_id, status, created_at DESC, id);

CREATE TABLE IF NOT EXISTS reminders (
    id          TEXT PRIMARY KEY NOT NULL,
    owner_id    TEXT NOT NULL,
    title       TEXT NOT NULL,
    notes       TEXT NOT NULL DEFAULT '',
    due_at      TEXT,
    status      TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'done', 'cancelled')),
    approval_id TEXT NOT NULL UNIQUE REFERENCES reminder_proposals (id),
    receipt_id  TEXT NOT NULL UNIQUE REFERENCES reminder_proposals (receipt_id),
    created_at  TIMESTAMP NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reminders_owner_status
    ON reminders (owner_id, status, updated_at DESC, id);
`

// EnsureSQLiteComponentLogSchema initializes the opt-in component log tables and indexes
// on a dedicated SQLite database (e.g. logs.db) or a shared SQLite database.
func EnsureSQLiteComponentLogSchema(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, sqliteComponentLogsSchema)
	return err
}

const sqliteComponentLogsSchema = `
CREATE TABLE IF NOT EXISTS component_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id   TEXT NOT NULL,
    component   TEXT NOT NULL,
    ts          TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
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
    last_log_at      TEXT NOT NULL,
    last_ingested_at TEXT NOT NULL,
    last_level       TEXT NOT NULL DEFAULT 'INFO',
    entry_count      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (device_id, component)
);

CREATE INDEX IF NOT EXISTS idx_component_log_sources_last
    ON component_log_sources (last_log_at DESC);
`
