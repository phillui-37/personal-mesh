package assistant

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestRunDBHousekeepSQLiteRetentionAndVacuum(t *testing.T) {
	ctx := context.Background()
	db, dialect, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "housekeep.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if dialect != DialectSQLite {
		t.Fatalf("expected sqlite dialect, got %s", dialect)
	}

	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	// Seed a durable shared-memory claim (MUST NEVER be deleted by housekeeping).
	_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "mut-keep-1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "Durable fact",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		ContentBody:       "Must survive housekeeping forever",
		Actor:             "owner-1",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	oldProcessed := now.AddDate(0, 0, -45)
	recentProcessed := now.AddDate(0, 0, -5)
	oldDLQ := now.AddDate(0, 0, -100)
	oldTerminal := now.AddDate(0, 0, -120)

	// Seed expired + recent signals, expired terminal task + active task.
	if _, err := db.ExecContext(ctx, `INSERT INTO signals (source, event_id, emitted_at, kind, payload, processed_at) VALUES ('s', 'old-proc', $1, 'k', '{}', $1)`, oldProcessed); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO signals (source, event_id, emitted_at, kind, payload, processed_at) VALUES ('s', 'new-proc', $1, 'k', '{}', $1)`, recentProcessed); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO signals (source, event_id, emitted_at, kind, payload, dead_lettered_at) VALUES ('s', 'old-dlq', $1, 'k', '{}', $1)`, oldDLQ); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tasks (id, title, status, created_at, updated_at) VALUES ('task-old-done', 'Old Done', 'completed', $1, $1)`, oldTerminal); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tasks (id, title, status, created_at, updated_at) VALUES ('task-old-active', 'Old Active', 'waiting_consumer', $1, $1)`, oldTerminal); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, created_at) VALUES ('act-old-done', 'task-old-done', 'consumer.dagu', 'enqueue_dag', '{}', 'delivered', $1)`, oldTerminal); err != nil {
		t.Fatal(err)
	}

	// 1. Dry-run reports exact counts without deleting anything.
	dryRep, err := RunDBHousekeep(ctx, db, DialectSQLite, HousekeepConfig{}, true, now)
	if err != nil {
		t.Fatalf("dry-run failed: %v", err)
	}
	if dryRep.ProcessedSignalsPruned != 1 || dryRep.DeadLetterSignalsPruned != 1 || dryRep.TerminalOutboxPruned != 1 || dryRep.TerminalTasksPruned != 1 || dryRep.VacuumRan {
		t.Fatalf("unexpected dry-run report: %+v", dryRep)
	}

	// 2. Real run prunes expired rows, runs SQLite WAL checkpoint + optimize + VACUUM, and preserves active/recent/memory rows.
	rep, err := RunDBHousekeep(ctx, db, DialectSQLite, HousekeepConfig{}, false, now)
	if err != nil {
		t.Fatalf("real housekeep failed: %v", err)
	}
	if rep.ProcessedSignalsPruned != 1 || rep.DeadLetterSignalsPruned != 1 || rep.TerminalOutboxPruned != 1 || rep.TerminalTasksPruned != 1 || !rep.VacuumRan {
		t.Fatalf("unexpected housekeep report: %+v", rep)
	}

	var sigCount, taskCount, claimCount int
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM signals`).Scan(&sigCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&taskCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_claims`).Scan(&claimCount)
	if sigCount != 1 || taskCount != 1 || claimCount != 1 {
		t.Fatalf("expected 1 recent signal, 1 active task, 1 durable claim remaining; got signals=%d tasks=%d claims=%d", sigCount, taskCount, claimCount)
	}
}

type hkFakeDriver struct {
	mu       sync.Mutex
	inTx     bool
	execLogs []string
	vacInTx  bool
}

func (d *hkFakeDriver) Open(_ string) (driver.Conn, error) { return &hkFakeConn{d: d}, nil }

type hkFakeConn struct{ d *hkFakeDriver }

func (c *hkFakeConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (c *hkFakeConn) Close() error                        { return nil }
func (c *hkFakeConn) Begin() (driver.Tx, error) {
	c.d.mu.Lock()
	c.d.inTx = true
	c.d.mu.Unlock()
	return &hkFakeTx{d: c.d}, nil
}
func (c *hkFakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.d.execLogs = append(c.d.execLogs, strings.TrimSpace(query))
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "VACUUM") && c.d.inTx {
		c.d.vacInTx = true
	}
	return driver.RowsAffected(0), nil
}

type hkFakeTx struct{ d *hkFakeDriver }

func (t *hkFakeTx) Commit() error {
	t.d.mu.Lock()
	t.d.inTx = false
	t.d.mu.Unlock()
	return nil
}
func (t *hkFakeTx) Rollback() error {
	t.d.mu.Lock()
	t.d.inTx = false
	t.d.mu.Unlock()
	return nil
}

func TestRunDBHousekeepPostgresRunsVacuumAnalyzeOutsideTx(t *testing.T) {
	drv := &hkFakeDriver{}
	sql.Register("hk_fake_pg", drv)
	db, err := sql.Open("hk_fake_pg", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	rep, err := RunDBHousekeep(context.Background(), db, DialectPostgres, HousekeepConfig{}, false, time.Now().UTC())
	if err != nil {
		t.Fatalf("postgres housekeep failed: %v", err)
	}
	if !rep.VacuumRan || len(rep.VacuumStatements) == 0 {
		t.Fatalf("expected postgres VACUUM (ANALYZE) statements, got %+v", rep)
	}
	if drv.vacInTx {
		t.Fatal("VACUUM must NEVER execute inside a transaction block")
	}
	for _, q := range rep.VacuumStatements {
		if strings.Contains(strings.ToUpper(q), "VACUUM FULL") {
			t.Fatalf("must NEVER run blocking VACUUM FULL: %s", q)
		}
		if !strings.HasPrefix(q, "VACUUM (ANALYZE)") {
			t.Fatalf("unexpected postgres vacuum statement: %s", q)
		}
	}
}

func TestHousekeepPreservesBroadcastAndUnackedTargetOutboxEvents(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := EnsureSQLiteSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	old := now.Add(-45 * 24 * time.Hour)

	// 1) Broadcast event acked by dev-a only (must NOT be pruned).
	// 2) Targeted event for dev-a acked by dev-b (must NOT be pruned).
	// 3) Targeted event for dev-a acked by dev-a (MUST be pruned).
	for _, stmt := range []string{
		`INSERT INTO device_outbox_events(event_seq, event_id, owner_id, target_device_id, origin_kind, source_label, payload, created_at) VALUES (1, 'ev-bcast', 'owner-1', '', 'memory_sync', 'test', '{}', ?)`,
		`INSERT INTO device_outbox_events(event_seq, event_id, owner_id, target_device_id, origin_kind, source_label, payload, created_at) VALUES (2, 'ev-wrong-ack', 'owner-1', 'dev-a', 'memory_sync', 'test', '{}', ?)`,
		`INSERT INTO device_outbox_events(event_seq, event_id, owner_id, target_device_id, origin_kind, source_label, payload, created_at) VALUES (3, 'ev-target-acked', 'owner-1', 'dev-a', 'memory_sync', 'test', '{}', ?)`,
	} {
		if _, err := db.ExecContext(ctx, stmt, old); err != nil {
			t.Fatal(err)
		}
	}
	for _, ack := range []struct {
		dev string
		seq int64
	}{
		{"dev-a", 1},
		{"dev-b", 2},
		{"dev-a", 3},
	} {
		if _, err := db.ExecContext(ctx, `INSERT INTO device_outbox_acks(device_id, event_seq, acked_at) VALUES (?, ?, ?)`, ack.dev, ack.seq, old); err != nil {
			t.Fatal(err)
		}
	}

	// Also verify SQLLedger.AckDeviceOutbox rejects wrong target device (dev-b acking event targeted at dev-a).
	sqlLedger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := sqlLedger.AckDeviceOutbox(ctx, "owner-1", "dev-b", 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound when wrong device acks targeted event, got %v", err)
	}

	rep, err := RunDBHousekeep(ctx, db, DialectSQLite, HousekeepConfig{DeviceOutboxDays: 14}, false, now)
	if err != nil {
		t.Fatalf("housekeep failed: %v", err)
	}
	if rep.DeviceOutboxEventsPruned != 1 {
		t.Fatalf("expected exactly 1 targeted+acked device_outbox_event pruned, got %d", rep.DeviceOutboxEventsPruned)
	}
	var remaining int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM device_outbox_events`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 2 {
		t.Fatalf("expected 2 events remaining (broadcast + wrong-device-ack), got %d", remaining)
	}
}
