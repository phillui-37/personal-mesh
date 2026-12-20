package assistant

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func openPrivilegeSQLite(t *testing.T) *SQLStore {
	t.Helper()
	db, _, err := OpenDatabase(t.Context(), filepath.Join(t.TempDir(), "privileges.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func testPrivilegeStores(t *testing.T, test func(*testing.T, PrivilegeStore)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { test(t, NewMemoryStore()) })
	t.Run("sqlite", func(t *testing.T) { test(t, openPrivilegeSQLite(t)) })
}

func TestPrivilegeStoreOwnerAndDomain(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, store PrivilegeStore) {
		ctx := t.Context()
		const account, action = "default", "calendar.read"
		p, err := store.GetPrivilege(ctx, account, action)
		if err != nil || p.Level != contracts.PrivilegeL0 || p.Domain != contracts.DomainPersonal || p.PolicyRevision != "0" {
			t.Fatalf("unregistered privilege = %+v, %v", p, err)
		}
		if _, err := store.SetPrivilege(ctx, account, action, contracts.DomainPersonal, contracts.PrivilegeL2, "assistant"); !errors.Is(err, ErrPrivilegeOwnerRequired) {
			t.Fatalf("non-owner = %v", err)
		}
		if _, err := store.SetPrivilege(ctx, account, action, contracts.DomainOps, contracts.PrivilegeL3, "owner"); !errors.Is(err, ErrInvalidPrivilege) {
			t.Fatalf("personal account registered as ops = %v", err)
		}
		for _, bad := range []string{"", "*.read", "bad id", "account\n", strings.Repeat("a", 129)} {
			if err := store.RecordPoll(ctx, bad, action); !errors.Is(err, ErrInvalidPrivilege) {
				t.Fatalf("invalid account returned %v", err)
			}
		}
		if err := store.RecordOutcome(ctx, account, action, "untrusted provider detail"); !errors.Is(err, ErrInvalidPrivilege) {
			t.Fatalf("invalid outcome = %v", err)
		}
		if statuses, err := store.ListCapabilities(ctx); err != nil || len(statuses) != 0 {
			t.Fatalf("reads or failed writes created rows: %+v, %v", statuses, err)
		}
		if err := store.RecordPoll(ctx, account, action); err != nil {
			t.Fatal(err)
		}
		p, err = store.GetPrivilege(ctx, account, action)
		if err != nil || p.Level != contracts.PrivilegeL0 || p.Domain != contracts.DomainPersonal {
			t.Fatalf("poll default = %+v, %v", p, err)
		}
		if err := store.RecordPoll(ctx, "second", action); err != nil {
			t.Fatal(err)
		}
		p, err = store.SetPrivilege(ctx, "second", action, contracts.DomainPersonal, contracts.PrivilegeL1, "owner")
		if err != nil || p.PolicyRevision != "1" || p.UpdatedBy != "owner" {
			t.Fatalf("initial grant = %+v, %v", p, err)
		}
		if _, err := store.SetPrivilege(ctx, "second", action, contracts.DomainOps, contracts.PrivilegeL2, "owner"); !errors.Is(err, ErrInvalidPrivilege) {
			t.Fatalf("domain mutation = %v", err)
		}
	})
}

func TestPrivilegeStoreBreaker(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, store PrivilegeStore) {
		ctx := t.Context()
		grant := func(revision string) {
			t.Helper()
			p, err := store.SetPrivilege(ctx, "sample", "task.update", contracts.DomainOps, contracts.PrivilegeL3, "owner")
			if err != nil || p.PolicyRevision != revision || p.BreakerTripped || p.ConsecutiveFailures != 0 || p.LastError != "" {
				t.Fatalf("grant = %+v, %v", p, err)
			}
		}
		record := func(outcomes ...CapabilityOutcome) CapabilityPrivilege {
			t.Helper()
			for _, outcome := range outcomes {
				if err := store.RecordOutcome(ctx, "sample", "task.update", outcome); err != nil {
					t.Fatal(err)
				}
			}
			p, err := store.GetPrivilege(ctx, "sample", "task.update")
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		grant("1")
		p := record(OutcomeFailure, OutcomeFailure, OutcomeSuccess, OutcomeFailure, OutcomeUnknown)
		if p.BreakerTripped || p.Level != contracts.PrivilegeL3 || p.ConsecutiveFailures != 2 || p.PolicyRevision != "1" {
			t.Fatalf("early trip = %+v", p)
		}
		p = record(OutcomeFailure)
		if !p.BreakerTripped || p.Level != contracts.PrivilegeL2 || p.PolicyRevision != "2" || p.UpdatedBy != "breaker" {
			t.Fatalf("third failure = %+v", p)
		}
		p = record(OutcomeFailure, OutcomeSuccess)
		if !p.BreakerTripped || p.Level != contracts.PrivilegeL2 || p.PolicyRevision != "2" {
			t.Fatalf("subsequent outcomes changed policy = %+v", p)
		}
		grant("3")
		p = record(OutcomeOwnerUndo)
		if !p.BreakerTripped || p.Level != contracts.PrivilegeL2 || p.PolicyRevision != "4" || p.LastError != "owner_undo" {
			t.Fatalf("owner undo = %+v", p)
		}
		statuses, err := store.ListCapabilities(ctx)
		if err != nil || len(statuses) != 1 || statuses[0].Telemetry.Failures != 5 || statuses[0].Telemetry.UnknownOutcomes != 1 {
			t.Fatalf("counters = %+v, %v", statuses, err)
		}
	})
}

func TestPrivilegeStoreReadOnlyHygiene(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, store PrivilegeStore) {
		ctx := t.Context()
		const acct, action = "sample", "ticket.review"
		p, err := store.SetPrivilege(ctx, acct, action, contracts.DomainOps, contracts.PrivilegeL0, "owner")
		if err != nil {
			t.Fatal(err)
		}
		for range 7 {
			if err := store.RecordPoll(ctx, acct, action); err != nil {
				t.Fatal(err)
			}
		}
		for range 3 {
			if err := store.RecordApprovalDecision(ctx, acct, action, false); err != nil {
				t.Fatal(err)
			}
			if err := store.RecordOutcome(ctx, acct, action, OutcomeFailure); err != nil {
				t.Fatal(err)
			}
		}
		before, err := store.ListCapabilities(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := []HygieneRecommendation{
			{acct, action, "polling_without_actions"},
			{acct, action, "high_rejections"},
			{acct, action, "high_failures"},
			{acct, action, "disabled_over_30_days"},
		}
		for days, expected := range map[int][]HygieneRecommendation{30: want[:3], 31: want} {
			got, err := store.EvaluateHygieneRecommendations(ctx, p.UpdatedAt.AddDate(0, 0, days))
			if err != nil || !reflect.DeepEqual(got, expected) {
				t.Fatalf("day %d = %+v, %v", days, got, err)
			}
		}
		if after, err := store.ListCapabilities(ctx); err != nil || !reflect.DeepEqual(before, after) {
			t.Fatalf("review changed state = %+v, %v", after, err)
		}
		if err := store.RecordOwnerAction(ctx, acct, action); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			if err := store.RecordApprovalDecision(ctx, acct, action, true); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := store.EvaluateHygieneRecommendations(ctx, p.UpdatedAt); err != nil || !reflect.DeepEqual(got, want[2:3]) {
			t.Fatalf("after owner action and approvals = %+v, %v", got, err)
		}
	})
}

func TestPrivilegeStoreConcurrentUpdates(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, store PrivilegeStore) {
		ctx := t.Context()
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := store.SetPrivilege(ctx, "example", "list", contracts.DomainOps, contracts.PrivilegeL1, "owner"); err != nil {
					t.Error(err)
				}
				if err := store.RecordPoll(ctx, "example", "list"); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		rows, err := store.ListCapabilities(ctx)
		if err != nil || len(rows) != 1 || rows[0].PolicyRevision != "16" || rows[0].Telemetry.PollCount != 16 {
			t.Fatalf("lost concurrent update = %+v, %v", rows, err)
		}
	})
}

func TestPrivilegeStoreRollbackAndSchemaParity(t *testing.T) {
	migration, err := os.ReadFile("../../migrations/024_control_tower_privileges.sql")
	if err != nil {
		t.Fatal(err)
	}
	tablePart, _, _ := strings.Cut(string(migration), "ALTER TABLE tasks")
	ddl := strings.NewReplacer("BIGINT", "INTEGER", "TIMESTAMPTZ", "TIMESTAMP").Replace(tablePart)
	flatSQLite := strings.Join(strings.Fields(sqliteSchema), " ")
	if !strings.Contains(flatSQLite, strings.Join(strings.Fields(ddl), " ")) {
		t.Fatal("capability SQLite schema diverges from PostgreSQL")
	}
	if !strings.Contains(flatSQLite, "domain TEXT NOT NULL DEFAULT ''") {
		t.Fatal("tasks.domain column missing from SQLite schema")
	}
	store := openPrivilegeSQLite(t)
	ctx := t.Context()
	if _, err := store.SetPrivilege(ctx, "sample", "task.update", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `CREATE TRIGGER reject_telemetry BEFORE INSERT ON capability_telemetry
		BEGIN SELECT RAISE(ABORT, 'private database error'); END`); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordOutcome(ctx, "sample", "task.update", OutcomeOwnerUndo); err != ErrPrivilegeStore {
		t.Fatalf("database failure not sanitized = %v", err)
	}
	statuses, err := store.ListCapabilities(ctx)
	if err != nil || len(statuses) != 1 || statuses[0].Level != contracts.PrivilegeL3 || statuses[0].PolicyRevision != "1" || statuses[0].Telemetry.OwnerActions != 0 {
		t.Fatalf("failed transaction leaked change = %+v, %v", statuses, err)
	}
}
