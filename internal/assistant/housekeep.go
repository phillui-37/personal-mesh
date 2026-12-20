package assistant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// HousekeepConfig configures built-in database retention pruning and vacuum maintenance.
type HousekeepConfig struct {
	Enabled               *bool `json:"enabled,omitempty"`
	IntervalHours         int   `json:"interval_hours,omitempty"`
	ProcessedSignalsDays  int   `json:"processed_signals_days,omitempty"`
	DeadLetterSignalsDays int   `json:"dead_letter_signals_days,omitempty"`
	TerminalOutboxDays    int   `json:"terminal_outbox_days,omitempty"`
	TerminalTasksDays     int   `json:"terminal_tasks_days,omitempty"`
	RetrievalAuditDays    int   `json:"retrieval_audit_days,omitempty"`
	DeviceOutboxDays      int   `json:"device_outbox_days,omitempty"`
	ComponentLogsDays     int   `json:"component_logs_days,omitempty"`
	RunVacuum             *bool `json:"run_vacuum,omitempty"`
}

func (c HousekeepConfig) isEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

func (c HousekeepConfig) shouldVacuum() bool {
	if c.RunVacuum == nil {
		return true
	}
	return *c.RunVacuum
}

func (c HousekeepConfig) normalized() HousekeepConfig {
	out := c
	if out.IntervalHours <= 0 {
		out.IntervalHours = 24
	}
	if out.ProcessedSignalsDays <= 0 {
		out.ProcessedSignalsDays = 30
	}
	if out.DeadLetterSignalsDays <= 0 {
		out.DeadLetterSignalsDays = 90
	}
	if out.TerminalOutboxDays <= 0 {
		out.TerminalOutboxDays = 30
	}
	if out.TerminalTasksDays <= 0 {
		out.TerminalTasksDays = 90
	}
	if out.RetrievalAuditDays <= 0 {
		out.RetrievalAuditDays = 60
	}
	if out.DeviceOutboxDays <= 0 {
		out.DeviceOutboxDays = 30
	}
	if out.ComponentLogsDays <= 0 {
		out.ComponentLogsDays = 7
	}
	return out
}

// HousekeepReport summarizes one retention pruning and vacuum/compaction run (zero secrets/PII).
type HousekeepReport struct {
	Dialect                  DBDialect `json:"dialect"`
	DryRun                   bool      `json:"dry_run"`
	RanAt                    time.Time `json:"ran_at"`
	DurationMS               int64     `json:"duration_ms"`
	ProcessedSignalsPruned   int64     `json:"processed_signals_pruned"`
	DeadLetterSignalsPruned  int64     `json:"dead_letter_signals_pruned"`
	TerminalOutboxPruned     int64     `json:"terminal_outbox_pruned"`
	TerminalTasksPruned      int64     `json:"terminal_tasks_pruned"`
	RetrievalAuditsPruned    int64     `json:"retrieval_audits_pruned"`
	DeviceOutboxEventsPruned int64     `json:"device_outbox_events_pruned"`
	TelegramRefsPruned       int64     `json:"telegram_refs_pruned"`
	ProactiveTurnsPruned     int64     `json:"proactive_turns_pruned"`
	ComponentLogsPruned      int64     `json:"component_logs_pruned"`
	VacuumRan                bool      `json:"vacuum_ran"`
	VacuumStatements         []string  `json:"vacuum_statements,omitempty"`
}

// RunDBHousekeep prunes expired operational rows while strictly preserving active tasks,
// shared-memory ledger claims/revisions, and snapshot history, then runs engine-appropriate
// non-blocking vacuum/compaction outside any transaction.
func RunDBHousekeep(
	ctx context.Context,
	db *sql.DB,
	dialect DBDialect,
	rawCfg HousekeepConfig,
	dryRun bool,
	now time.Time,
) (HousekeepReport, error) {
	if db == nil {
		return HousekeepReport{}, errors.New("database handle is required for housekeeping")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	start := time.Now()
	cfg := rawCfg.normalized()

	rep := HousekeepReport{
		Dialect: dialect,
		DryRun:  dryRun,
		RanAt:   now,
	}

	cutSignals := now.AddDate(0, 0, -cfg.ProcessedSignalsDays)
	cutDLQ := now.AddDate(0, 0, -cfg.DeadLetterSignalsDays)
	cutOutbox := now.AddDate(0, 0, -cfg.TerminalOutboxDays)
	cutTasks := now.AddDate(0, 0, -cfg.TerminalTasksDays)
	cutAudit := now.AddDate(0, 0, -cfg.RetrievalAuditDays)
	cutDevOutbox := now.AddDate(0, 0, -cfg.DeviceOutboxDays)
	cutComponentLogs := now.AddDate(0, 0, -cfg.ComponentLogsDays)

	type pruneRule struct {
		name      string
		countSQL  string
		deleteSQL string
		cutoff    time.Time
		dest      *int64
	}
	rules := []pruneRule{
		{
			name:      "processed_signals",
			countSQL:  `SELECT COUNT(*) FROM signals WHERE processed_at IS NOT NULL AND dead_lettered_at IS NULL AND processed_at < $1`,
			deleteSQL: `DELETE FROM signals WHERE processed_at IS NOT NULL AND dead_lettered_at IS NULL AND processed_at < $1`,
			cutoff:    cutSignals,
			dest:      &rep.ProcessedSignalsPruned,
		},
		{
			name:      "dead_letter_signals",
			countSQL:  `SELECT COUNT(*) FROM signals WHERE dead_lettered_at IS NOT NULL AND dead_lettered_at < $1`,
			deleteSQL: `DELETE FROM signals WHERE dead_lettered_at IS NOT NULL AND dead_lettered_at < $1`,
			cutoff:    cutDLQ,
			dest:      &rep.DeadLetterSignalsPruned,
		},
		{
			name:      "terminal_outbox",
			countSQL:  `SELECT COUNT(*) FROM outbox_actions WHERE status IN ('delivered', 'failed', 'dropped') AND created_at < $1 AND task_id IN (SELECT id FROM tasks WHERE status IN ('completed', 'failed', 'cancelled'))`,
			deleteSQL: `DELETE FROM outbox_actions WHERE status IN ('delivered', 'failed', 'dropped') AND created_at < $1 AND task_id IN (SELECT id FROM tasks WHERE status IN ('completed', 'failed', 'cancelled'))`,
			cutoff:    cutOutbox,
			dest:      &rep.TerminalOutboxPruned,
		},
		{
			name:      "terminal_tasks",
			countSQL:  `SELECT COUNT(*) FROM tasks WHERE status IN ('completed', 'failed', 'cancelled') AND updated_at < $1 AND NOT EXISTS (SELECT 1 FROM outbox_actions oa WHERE oa.task_id = tasks.id AND oa.status IN ('pending', 'uncertain'))`,
			deleteSQL: `DELETE FROM tasks WHERE status IN ('completed', 'failed', 'cancelled') AND updated_at < $1 AND NOT EXISTS (SELECT 1 FROM outbox_actions oa WHERE oa.task_id = tasks.id AND oa.status IN ('pending', 'uncertain'))`,
			cutoff:    cutTasks,
			dest:      &rep.TerminalTasksPruned,
		},
		{
			name:      "retrieval_audits",
			countSQL:  `SELECT COUNT(*) FROM memory_retrieval_audit WHERE recorded_at < $1`,
			deleteSQL: `DELETE FROM memory_retrieval_audit WHERE recorded_at < $1`,
			cutoff:    cutAudit,
			dest:      &rep.RetrievalAuditsPruned,
		},
		{
			name:      "device_outbox_events",
			countSQL:  `SELECT COUNT(*) FROM device_outbox_events WHERE created_at < $1 AND target_device_id <> '' AND EXISTS (SELECT 1 FROM device_outbox_acks a WHERE a.event_seq = device_outbox_events.event_seq AND a.device_id = device_outbox_events.target_device_id)`,
			deleteSQL: `DELETE FROM device_outbox_events WHERE created_at < $1 AND target_device_id <> '' AND EXISTS (SELECT 1 FROM device_outbox_acks a WHERE a.event_seq = device_outbox_events.event_seq AND a.device_id = device_outbox_events.target_device_id)`,
			cutoff:    cutDevOutbox,
			dest:      &rep.DeviceOutboxEventsPruned,
		},
		{
			name:      "telegram_message_refs",
			countSQL:  `SELECT COUNT(*) FROM telegram_message_refs WHERE created_at < $1`,
			deleteSQL: `DELETE FROM telegram_message_refs WHERE created_at < $1`,
			cutoff:    cutSignals,
			dest:      &rep.TelegramRefsPruned,
		},
		{
			name:      "proactive_turns",
			countSQL:  `SELECT COUNT(*) FROM proactive_turns WHERE created_at < $1 AND NOT (kind = 'proactive_chat' AND acknowledged_at IS NULL AND status IN ('pending', 'delivered', 'uncertain'))`,
			deleteSQL: `DELETE FROM proactive_turns WHERE created_at < $1 AND NOT (kind = 'proactive_chat' AND acknowledged_at IS NULL AND status IN ('pending', 'delivered', 'uncertain'))`,
			cutoff:    cutSignals,
			dest:      &rep.ProactiveTurnsPruned,
		},
		{
			name:      "component_logs",
			countSQL:  `SELECT COUNT(*) FROM component_logs WHERE ts < $1`,
			deleteSQL: `DELETE FROM component_logs WHERE ts < $1`,
			cutoff:    cutComponentLogs,
			dest:      &rep.ComponentLogsPruned,
		},
	}

	if dryRun {
		for _, r := range rules {
			var n int64
			if err := db.QueryRowContext(ctx, r.countSQL, r.cutoff).Scan(&n); err != nil {
				if isMissingTableErr(err) {
					continue
				}
				return rep, fmt.Errorf("housekeep dry-run %s: %w", r.name, err)
			}
			*r.dest = n
		}
		rep.DurationMS = time.Since(start).Milliseconds()
		return rep, nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return rep, fmt.Errorf("begin housekeep tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, r := range rules {
		res, execErr := tx.ExecContext(ctx, r.deleteSQL, r.cutoff)
		if execErr != nil {
			if isMissingTableErr(execErr) {
				continue
			}
			return rep, fmt.Errorf("housekeep delete %s: %w", r.name, execErr)
		}
		if rows, rerr := res.RowsAffected(); rerr == nil {
			*r.dest = rows
		}
	}
	if err := tx.Commit(); err != nil {
		return rep, fmt.Errorf("commit housekeep prune tx: %w", err)
	}

	// Engine-specific vacuum & compaction strictly OUTSIDE any transaction.
	if cfg.shouldVacuum() {
		var stmts []string
		switch dialect {
		case DialectPostgres:
			stmts = []string{
				`VACUUM (ANALYZE) signals`,
				`VACUUM (ANALYZE) outbox_actions`,
				`VACUUM (ANALYZE) tasks`,
				`VACUUM (ANALYZE) task_events`,
				`VACUUM (ANALYZE) memory_retrieval_audit`,
				`VACUUM (ANALYZE) device_outbox_events`,
				`VACUUM (ANALYZE) component_logs`,
			}
		case DialectSQLite:
			stmts = []string{
				`PRAGMA wal_checkpoint(TRUNCATE)`,
				`PRAGMA optimize`,
				`VACUUM`,
			}
		}
		for _, stmt := range stmts {
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				if isMissingTableErr(err) {
					continue
				}
				return rep, fmt.Errorf("housekeep vacuum (%s): %w", stmt, err)
			}
			rep.VacuumStatements = append(rep.VacuumStatements, stmt)
		}
		rep.VacuumRan = len(rep.VacuumStatements) > 0
	}

	rep.DurationMS = time.Since(start).Milliseconds()
	return rep, nil
}

func isMissingTableErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "no such table") || strings.Contains(s, "does not exist")
}
