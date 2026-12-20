package assistant

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"modernc.org/sqlite"
)

type DBDialect string

const (
	DialectPostgres DBDialect = "postgres"
	DialectSQLite   DBDialect = "sqlite"
)

func isPostgresDSN(dsn string) bool {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		return true
	}
	return strings.Contains(dsn, "host=") && (strings.Contains(dsn, "dbname=") || strings.Contains(dsn, "user="))
}

func OpenDatabase(ctx context.Context, dsn string) (*sql.DB, DBDialect, error) {
	name, dialect := "pgx", DialectPostgres
	if !isPostgresDSN(dsn) {
		if dsn == "" || strings.HasPrefix(dsn, "postgres") {
			return nil, "", errors.New("invalid database DSN")
		}
		name, dialect = "assistant_sqlite", DialectSQLite
		path, query := dsn, ""
		if strings.HasPrefix(dsn, "sqlite://") || strings.HasPrefix(dsn, "file:") {
			path, query, _ = strings.Cut(strings.TrimPrefix(strings.TrimPrefix(dsn, "sqlite://"), "file:"), "?")
			decoded, err := url.PathUnescape(path)
			if err != nil {
				return nil, "", err
			}
			path = decoded
			if len(path) > 3 && path[0] == '/' && filepath.VolumeName(path[1:]) != "" {
				path = path[1:]
			}
		}
		if path == "" {
			return nil, "", errors.New("empty SQLite database path")
		}
		params, err := url.ParseQuery(query)
		if err != nil {
			return nil, "", err
		}
		if path != ":memory:" && params.Get("mode") != "memory" {
			if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				return nil, "", err
			}
		}
		for _, pragma := range []string{"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(NORMAL)", "foreign_keys(ON)"} {
			params.Add("_pragma", pragma)
		}
		dsn = "file:" + (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath() + "?" + params.Encode()
	}
	db, err := sql.Open(name, dsn)
	if err != nil {
		return nil, "", err
	}
	if dialect == DialectSQLite {
		db.SetMaxOpenConns(1)
	} else {
		db.SetMaxOpenConns(10)
		db.SetMaxIdleConns(2)
	}
	if err = db.PingContext(ctx); err == nil {
		if dialect == DialectSQLite {
			err = EnsureSQLiteSchema(ctx, db)
		} else {
			err = verifyPostgresSchema(ctx, db)
		}
	}
	if err != nil {
		db.Close()
		return nil, "", err
	}
	return db, dialect, nil
}

// OpenSQLiteComponentLogDB opens a dedicated SQLite WAL database for opt-in component logs
// (e.g. <state_dir>/logs.db) so heavy log ingestion or retention vacuum never contends with
// primary assistant.db transactions.
func OpenSQLiteComponentLogDB(ctx context.Context, path string) (*sql.DB, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return nil, errors.New("empty SQLite component log database path")
	}
	if p != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			return nil, err
		}
	}
	params := url.Values{}
	for _, pragma := range []string{"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(NORMAL)"} {
		params.Add("_pragma", pragma)
	}
	dsn := "file:" + (&url.URL{Path: filepath.ToSlash(p)}).EscapedPath() + "?" + params.Encode()
	db, err := sql.Open("assistant_sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err = db.PingContext(ctx); err == nil {
		err = EnsureSQLiteComponentLogSchema(ctx, db)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

type postgresSchemaRequirement struct {
	Table     string
	Column    string // empty means the table itself must exist
	Migration string
}

// requiredPostgresSchema enumerates every table and added column expected by
// assistant-core. Kept in lockstep with migrations/*.sql
// by TestPostgresSchemaRequirementsCoverAllMigrations so deploying a binary ahead
// of a PostgreSQL migration fails closed at startup instead of failing live queries.
var requiredPostgresSchema = []postgresSchemaRequirement{
	// 001_init.sql
	{Table: "signals", Migration: "001_init.sql"},
	{Table: "tasks", Migration: "001_init.sql"},
	{Table: "task_events", Migration: "001_init.sql"},
	{Table: "outbox_actions", Migration: "001_init.sql"},
	{Table: "memories", Migration: "001_init.sql"},
	{Table: "dream_runs", Migration: "001_init.sql"},
	{Table: "improvement_proposals", Migration: "001_init.sql"},
	// 002_shared_memory_ledger.sql
	{Table: "memory_claims", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_revisions", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_tombstones", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_conflicts", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_mutation_receipts", Migration: "002_shared_memory_ledger.sql"},
	{Table: "device_sync_cursors", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_retrieval_audit", Migration: "002_shared_memory_ledger.sql"},
	{Table: "device_outbox_events", Migration: "002_shared_memory_ledger.sql"},
	{Table: "device_outbox_acks", Migration: "002_shared_memory_ledger.sql"},
	{Table: "memory_ledger_meta", Migration: "002_shared_memory_ledger.sql"},
	// 003_snapshot_and_provenance.sql
	{Table: "user_snapshots", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_aspects", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_slots", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_slot_sources", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_aspect_proposals", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_observations", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "user_snapshot_digests", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "turn_context_manifests", Migration: "003_snapshot_and_provenance.sql"},
	{Table: "turn_manifest_materials", Migration: "003_snapshot_and_provenance.sql"},
	// 004_handoff_and_routines.sql
	{Table: "handoffs", Migration: "004_handoff_and_routines.sql"},
	{Table: "routine_versions", Migration: "004_handoff_and_routines.sql"},
	{Table: "routine_heads", Migration: "004_handoff_and_routines.sql"},
	{Table: "routine_occurrences", Migration: "004_handoff_and_routines.sql"},
	// 005_priority_queue_and_aggregator.sql
	{Table: "signals", Column: "priority", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "lane", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "provider", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "account_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "conversation_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "thread_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "reply_to_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "event_kind", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "available_at", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "lease_owner", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "lease_expires_at", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "attempts", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "max_attempts", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "last_error", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "signals", Column: "dead_lettered_at", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "conversation_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "turn_id", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "revision", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "superseded_by", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "cancel_requested_at", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "pool", Migration: "005_priority_queue_and_aggregator.sql"},
	{Table: "tasks", Column: "approval_binding", Migration: "005_priority_queue_and_aggregator.sql"},
	// 006_memory_tags.sql
	{Table: "memory_claims", Column: "tags", Migration: "006_memory_tags.sql"},
	{Table: "memory_revisions", Column: "tags", Migration: "006_memory_tags.sql"},
	// 007_dream_observation.sql
	{Table: "signals", Column: "dream_observed_ns", Migration: "007_dream_observation.sql"},
	// 008_github_watches.sql
	{Table: "github_watches", Migration: "008_github_watches.sql"},
	// 009_self_evolve.sql
	{Table: "self_evolve_settings", Migration: "009_self_evolve.sql"},
	{Table: "self_evolve_persona_state", Migration: "009_self_evolve.sql"},
	{Table: "self_evolve_persona_versions", Migration: "009_self_evolve.sql"},
	{Table: "self_evolve_diary_entries", Migration: "009_self_evolve.sql"},
	{Table: "self_evolve_proposals", Migration: "009_self_evolve.sql"},
	// 010_runtime_settings.sql
	{Table: "runtime_settings", Migration: "010_runtime_settings.sql"},
	{Table: "runtime_settings_audit", Migration: "010_runtime_settings.sql"},
	// 011_persona_affect.sql
	{Table: "persona_affect_settings", Migration: "011_persona_affect.sql"},
	{Table: "persona_affect_state", Migration: "011_persona_affect.sql"},
	// 012_stickers.sql
	{Table: "sticker_settings", Migration: "012_stickers.sql"},
	{Table: "stickers", Migration: "012_stickers.sql"},
	{Table: "sticker_gen_events", Migration: "012_stickers.sql"},
	// 013_memory_candidates.sql
	{Table: "signals", Column: "is_direct", Migration: "013_memory_candidates.sql"},
	{Table: "memory_candidates", Migration: "013_memory_candidates.sql"},
	// 014_owner_profiles.sql
	{Table: "owner_profiles", Migration: "014_owner_profiles.sql"},
	// 015_memory_search_tokens.sql
	{Table: "memory_claims", Column: "search_tokens", Migration: "015_memory_search_tokens.sql"},
	// 016_memory_embeddings.sql
	{Table: "memory_embedding_settings", Migration: "016_memory_embeddings.sql"},
	{Table: "memory_claim_embeddings", Migration: "016_memory_embeddings.sql"},
	// 017_github_issue_templates.sql
	{Table: "github_issue_template_meta", Migration: "017_github_issue_templates.sql"},
	{Table: "github_issue_templates", Migration: "017_github_issue_templates.sql"},
	// 018_self_evolve_diary_review.sql
	{Table: "self_evolve_settings", Column: "diary_review_enabled", Migration: "018_self_evolve_diary_review.sql"},
	{Table: "self_evolve_settings", Column: "diary_review_time", Migration: "018_self_evolve_diary_review.sql"},
	{Table: "self_evolve_settings", Column: "last_diary_review_date", Migration: "018_self_evolve_diary_review.sql"},
	{Table: "self_evolve_settings", Column: "last_diary_review_status", Migration: "018_self_evolve_diary_review.sql"},
	{Table: "self_evolve_settings", Column: "last_diary_review_note", Migration: "018_self_evolve_diary_review.sql"},
	// 019_issue_draft_context.sql
	{Table: "tasks", Column: "issue_draft", Migration: "019_issue_draft_context.sql"},
	// 020_a2a_rooms.sql
	{Table: "a2a_rooms", Migration: "020_a2a_rooms.sql"},
	{Table: "a2a_room_members", Migration: "020_a2a_rooms.sql"},
	{Table: "a2a_room_messages", Migration: "020_a2a_rooms.sql"},
	// 021_proactive_outreach.sql
	{Table: "proactive_turns", Migration: "021_proactive_outreach.sql"},
	{Table: "telegram_message_refs", Migration: "021_proactive_outreach.sql"},
	{Table: "self_evolve_proposals", Column: "notified_at", Migration: "021_proactive_outreach.sql"},
	{Table: "self_evolve_proposals", Column: "claim_instance_id", Migration: "021_proactive_outreach.sql"},
	// 022_memory_tag_registry.sql
	{Table: "memory_tags", Migration: "022_memory_tag_registry.sql"},
	{Table: "memory_claim_tags", Migration: "022_memory_tag_registry.sql"},
	{Table: "memory_candidates", Column: "tags", Migration: "022_memory_tag_registry.sql"},
	{Table: "memory_candidates", Column: "claim_instance_id", Migration: "022_memory_tag_registry.sql"},
	{Table: "self_evolve_proposals", Column: "world_tags", Migration: "022_memory_tag_registry.sql"},
	// 023_component_logs.sql
	{Table: "component_logs", Migration: "023_component_logs.sql"},
	{Table: "component_log_sources", Migration: "023_component_logs.sql"},
	// 024_control_tower_privileges.sql
	{Table: "capability_privileges", Migration: "024_control_tower_privileges.sql"},
	{Table: "capability_telemetry", Migration: "024_control_tower_privileges.sql"},
	{Table: "tasks", Column: "domain", Migration: "024_control_tower_privileges.sql"},
	// 025_control_tower_reminders.sql
	{Table: "reminder_proposals", Migration: "025_control_tower_reminders.sql"},
	{Table: "reminders", Migration: "025_control_tower_reminders.sql"},
}

func verifyPostgresSchema(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public'`)
	if err != nil {
		return fmt.Errorf("verify postgres schema: %w", err)
	}
	defer rows.Close()

	tables := make(map[string]bool)
	cols := make(map[string]bool)
	for rows.Next() {
		var tbl, col string
		if err := rows.Scan(&tbl, &col); err != nil {
			return fmt.Errorf("verify postgres schema scan: %w", err)
		}
		tables[tbl] = true
		cols[tbl+"."+col] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("verify postgres schema rows: %w", err)
	}

	for _, req := range requiredPostgresSchema {
		if req.Column == "" {
			if !tables[req.Table] {
				return fmt.Errorf("database schema missing table %s; apply migrations/%s", req.Table, req.Migration)
			}
			continue
		}
		if !cols[req.Table+"."+req.Column] {
			return fmt.Errorf("database schema missing %s.%s; apply migrations/%s", req.Table, req.Column, req.Migration)
		}
	}
	return nil
}

type sqliteDriver struct{ base sqlite.Driver }

func init() { sql.Register("assistant_sqlite", &sqliteDriver{}) }
func (d *sqliteDriver) Open(dsn string) (driver.Conn, error) {
	c, err := d.base.Open(dsn)
	if err != nil {
		return nil, err
	}
	return sqliteConn{c}, nil
}

type sqliteConn struct{ driver.Conn }

var sqliteTokens = regexp.MustCompile(`(?i)'(?:''|[^'])*'|\bFOR\s+UPDATE(?:\s+SKIP\s+LOCKED)?\b|::(?:text|jsonb)\b|\bNOW\(\)|\bleft\(id, -16\)|\bILIKE\b|\bGREATEST\b|fts @@ plainto_tsquery\('english', \$5\)|\$[0-9]+`)

func rewriteSQLite(q string) string {
	return sqliteTokens.ReplaceAllStringFunc(q, func(token string) string {
		switch strings.ToLower(token) {
		case "now()":
			return "strftime('%Y-%m-%d %H:%M:%f000000','now')"
		case "left(id, -16)":
			return "substr(id,1,length(id)-16)"
		case "ilike":
			return "LIKE"
		case "greatest":
			return "max"
		case "fts @@ plainto_tsquery('english', $5)":
			return "fts LIKE '%' || ?5 || '%'"
		}
		if token[0] == '\'' {
			return token
		}
		if token[0] == '$' {
			return "?" + token[1:]
		}
		return ""
	})
}
func (c sqliteConn) Prepare(q string) (driver.Stmt, error) { return c.Conn.Prepare(rewriteSQLite(q)) }
func (c sqliteConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, rewriteSQLite(q))
	}
	return c.Conn.Prepare(rewriteSQLite(q))
}
func (c sqliteConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}
func (c sqliteConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, rewriteSQLite(q), args)
}
func (c sqliteConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, rewriteSQLite(q), args)
}
func (c sqliteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{ReadOnly: opts.ReadOnly})
}
func (c sqliteConn) CheckNamedValue(v *driver.NamedValue) error {
	value, err := driver.DefaultParameterConverter.ConvertValue(v.Value)
	if err != nil {
		return err
	}
	v.Value = value
	if t, ok := value.(time.Time); ok {
		v.Value = t.UTC().Format("2006-01-02 15:04:05.000000000")
		return nil
	}
	return nil
}
