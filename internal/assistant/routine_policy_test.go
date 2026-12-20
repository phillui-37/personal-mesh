package assistant

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestRoutineBreakerSQLiteRestart(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	owner := DeviceIdentity{OwnerID: "owner", DeviceID: "user", Role: "user"}
	path := filepath.Join(t.TempDir(), "routines.db")
	dagu := &schedulerFakeDagu{available: true, enqueueErr: errors.New("enqueue failed")}
	var store *SQLStore
	var ledger *SQLLedger
	var api *Server
	var scheduler *RoutineScheduler
	open := func() {
		db, _, err := OpenDatabase(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if store, err = NewSQLStore(db); err != nil {
			t.Fatal(err)
		}
		if ledger, err = NewSQLLedger(db); err != nil {
			t.Fatal(err)
		}
		ledger.SetRouteResolver(testRouteResolver())
		api = NewServerWithOptions(store, ledger, "", map[string]DeviceIdentity{
			"dispatch": {OwnerID: "owner", DeviceID: "dispatcher", Role: "dispatcher"},
		}, nil)
		api.SetClock(func() time.Time { return now })
		api.SetHandoffReconciler(dagu)
		scheduler = api.SetRoutineScheduler(ledger, dagu, ConsumerEndpoints{RoutineAllowedDAGs: []string{"build"}})
	}
	open()
	grant := func() {
		if _, err := store.SetPrivilege(ctx, "dagu", "routine:build", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
			t.Fatal(err)
		}
	}
	create := func() string {
		routine, err := ledger.CreateRoutine(ctx, owner, testRoutineDefinition("10:00", "catch_up"), now.Add(-24*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return routine.RoutineID
	}
	queued := create()
	if _, err := scheduler.TickRoutine(ctx, owner, queued, now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected explicit L3 grant, got %v", err)
	}
	prepared, err := ledger.PrepareOccurrence(ctx, owner, queued, now, true, false, now)
	if err != nil || prepared.HandoffID == nil {
		t.Fatalf("prepare queued child: %+v %v", prepared, err)
	}
	grant()
	for i := 1; i <= 3; i++ {
		id := create()
		for range 2 {
			if _, err = scheduler.TickRoutine(ctx, owner, id, now); err != nil {
				t.Fatal(err)
			}
		}
		p, err := store.GetPrivilege(ctx, "dagu", "routine:build")
		if err != nil || p.ConsecutiveFailures != i || p.BreakerTripped != (i == 3) {
			t.Fatalf("attempt %d: %+v err=%v", i, p, err)
		}
	}
	if err = store.db.Close(); err != nil {
		t.Fatal(err)
	}
	open()
	p, err := store.GetPrivilege(ctx, "dagu", "routine:build")
	if err != nil || p.Level != contracts.PrivilegeL2 || !p.BreakerTripped || p.Domain != contracts.DomainOps {
		t.Fatalf("persisted downgrade: %+v err=%v", p, err)
	}
	for _, endpoint := range []string{
		"/v1/routines/" + queued + "/tick",
		"/v1/handoffs/" + *prepared.HandoffID + "/dispatch",
	} {
		w := handoffHTTPRequest(t, api, http.MethodPost, endpoint, "dispatch", nil, nil)
		if w.Code != http.StatusForbidden {
			t.Fatalf("queued %s: %d %s", endpoint, w.Code, w.Body.String())
		}
	}
	if _, err := scheduler.TickRoutine(ctx, owner, create(), now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("future dispatch: %v", err)
	}
	if count, _ := dagu.counts(); count != 3 {
		t.Fatalf("POSTs before owner re-enable = %d", count)
	}
	grant()
	dagu.enqueueErr = nil
	if _, err := scheduler.TickRoutine(ctx, owner, queued, now); err != nil {
		t.Fatal(err)
	}
	if count, _ := dagu.counts(); count != 4 {
		t.Fatalf("owner re-enable must allow queued child, POSTs=%d", count)
	}
}

func TestRoutineTerminalOutcomeOnce(t *testing.T) {
	srv, ledger, identities, now := handoffHTTPFixture(t)
	owner := identities["user-token"]
	ctx := t.Context()
	store := srv.store.(PrivilegeStore)
	if _, err := store.SetPrivilege(ctx, "dagu", "routine:build", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
		t.Fatal(err)
	}
	dagu := &schedulerFakeDagu{available: true}
	srv.SetHandoffReconciler(dagu)
	scheduler := srv.SetRoutineScheduler(ledger, dagu, ConsumerEndpoints{RoutineAllowedDAGs: []string{"build"}})
	for i, status := range []string{"failed", "aborted", "succeeded", "failed", "failed", "failed"} {
		r, err := ledger.CreateRoutine(ctx, owner, testRoutineDefinition("12:00", "catch_up"), now.Add(-24*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		occ, err := scheduler.TickRoutine(ctx, owner, r.RoutineID, now)
		if err != nil || len(occ) != 1 || occ[0].HandoffID == nil {
			t.Fatalf("tick %d: %+v err=%v", i, occ, err)
		}
		dagu.lookup = RunObservation{Found: true, WorkerID: "worker-a", Status: status}
		if _, err := scheduler.TickRoutine(ctx, owner, r.RoutineID, now); err != nil {
			t.Fatal(err)
		}
		// A later worker lookup sees the same terminal state.
		h, err := ledger.GetHandoff(ctx, owner, *occ[0].HandoffID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := scheduler.lookupHandoff(ctx, h); err != nil {
			t.Fatal(err)
		}
		p, err := store.GetPrivilege(ctx, "dagu", "routine:build")
		if err != nil || p.ConsecutiveFailures != []int{1, 2, 0, 1, 2, 3}[i] || p.BreakerTripped != (i == 5) {
			t.Fatalf("%s: %+v err=%v", status, p, err)
		}
	}
}

type routineRevokingProbe struct {
	*schedulerFakeDagu
	store PrivilegeStore
}

func (p routineRevokingProbe) Available(ctx context.Context, _ string) (bool, error) {
	_, err := p.store.SetPrivilege(ctx, "dagu", "routine:build", contracts.DomainOps, contracts.PrivilegeL2, "owner")
	return true, err
}

func TestRoutinePrivilegeRevokedDuringProbe(t *testing.T) {
	srv, ledger, ids, now := handoffHTTPFixture(t)
	ctx := t.Context()
	owner := ids["user-token"]
	store := srv.store.(PrivilegeStore)
	if _, err := store.SetPrivilege(ctx, "dagu", "routine:build", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
		t.Fatal(err)
	}
	dagu := routineRevokingProbe{&schedulerFakeDagu{}, store}
	srv.SetHandoffReconciler(dagu)
	scheduler := srv.SetRoutineScheduler(ledger, dagu, ConsumerEndpoints{})
	r, err := ledger.CreateRoutine(ctx, owner, testRoutineDefinition("12:00", "catch_up"), now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = scheduler.TickRoutine(ctx, owner, r.RoutineID, now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("revocation after probe: %v", err)
	}
	if calls, _ := dagu.counts(); calls != 0 {
		t.Fatalf("POSTs after revocation: %d", calls)
	}
}
