package assistant

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type schedulerFakeDagu struct {
	mu         sync.Mutex
	enqueues   int
	lookups    int
	enqueueErr error
	lookup     RunObservation
	available  bool
	availableRoutes map[string]bool
	detachedRoute string
}

func (f *schedulerFakeDagu) Available(_ context.Context, route string) (bool, error) {
	if available, ok := f.availableRoutes[route]; ok {
		return available, nil
	}
	return f.available, nil
}

func (f *schedulerFakeDagu) Lookup(context.Context, RunKey) (RunObservation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups++
	return f.lookup, nil
}

func (f *schedulerFakeDagu) Enqueue(context.Context, RunKey, string, contracts.HandoffOffer) (RunObservation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enqueues++
	if f.enqueueErr != nil {
		return RunObservation{}, f.enqueueErr
	}
	return RunObservation{Found: true, WorkerID: "worker-a", Status: "running"}, nil
}

func (f *schedulerFakeDagu) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.enqueues, f.lookups
}

func newSchedulerHandoff(t *testing.T, now time.Time) (*MemoryLedger, DeviceIdentity, contracts.Handoff) {
	t.Helper()
	ledger := NewMemoryLedger()
	ledger.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	handoff, fresh, err := ledger.Submit(context.Background(), identity, testHandoffOffer(now.Add(time.Hour).Truncate(time.Second)), now)
	if err != nil || !fresh {
		t.Fatalf("Submit() = (%+v, %v, %v)", handoff, fresh, err)
	}
	return ledger, identity, handoff
}

func TestRoutineSchedulerRequiresDependencies(t *testing.T) {
	_, _, err := NewRoutineScheduler(nil, nil, nil).DispatchHandoff(context.Background(), DeviceIdentity{}, "id", time.Now())
	if err != ErrStoreUnavailable {
		t.Fatalf("error = %v", err)
	}
}

func TestRoutineSchedulerConcurrentDispatchPostsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger, identity, handoff := newSchedulerHandoff(t, now)
	fake := &schedulerFakeDagu{enqueueErr: context.DeadlineExceeded}
	scheduler := NewRoutineScheduler(ledger, fake, nil)

	start := make(chan struct{})
	var group sync.WaitGroup
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			_, _, _ = scheduler.DispatchHandoff(context.Background(), identity, handoff.HandoffID, now)
		}()
	}
	close(start)
	group.Wait()

	if enqueues, _ := fake.counts(); enqueues != 1 {
		t.Fatalf("Enqueue calls = %d, want 1", enqueues)
	}
	stored, err := ledger.GetHandoff(context.Background(), identity, handoff.HandoffID)
	if err != nil || stored.State != "uncertain" {
		t.Fatalf("handoff = (%+v, %v), want uncertain", stored, err)
	}
}

func TestRoutineSchedulerDroppedEnqueueResponseReconcilesWithoutPost(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger, identity, handoff := newSchedulerHandoff(t, now)
	fake := &schedulerFakeDagu{enqueueErr: context.DeadlineExceeded}
	scheduler := NewRoutineScheduler(ledger, fake, nil)
	result, pending, err := scheduler.DispatchHandoff(context.Background(), identity, handoff.HandoffID, now)
	if err != nil || !pending || result.State != "uncertain" {
		t.Fatalf("DispatchHandoff() = (%+v, %v, %v), want uncertain pending", result, pending, err)
	}
	if enqueues, _ := fake.counts(); enqueues != 1 {
		t.Fatalf("Enqueue calls = %d, want 1", enqueues)
	}

	_, pending, err = scheduler.ReconcileHandoff(context.Background(), identity, handoff.HandoffID, now)
	if err != nil || !pending {
		t.Fatalf("first ReconcileHandoff() = (pending %v, %v), want pending", pending, err)
	}
	stored, err := ledger.GetHandoff(context.Background(), identity, handoff.HandoffID)
	if err != nil || stored.State != "uncertain" {
		t.Fatalf("handoff after missing lookup = (%+v, %v), want uncertain", stored, err)
	}
	if enqueues, _ := fake.counts(); enqueues != 1 {
		t.Fatalf("Enqueue calls after missing lookup = %d, want 1", enqueues)
	}

	fake.mu.Lock()
	fake.lookup = RunObservation{Found: true, Status: "running"}
	fake.mu.Unlock()
	result, pending, err = scheduler.ReconcileHandoff(context.Background(), identity, handoff.HandoffID, now)
	if err != nil || pending || result.State != "dispatched" {
		t.Fatalf("second ReconcileHandoff() = (%+v, %v, %v), want dispatched", result, pending, err)
	}
	if enqueues, _ := fake.counts(); enqueues != 1 {
		t.Fatalf("total Enqueue calls = %d, want 1", enqueues)
	}
}

func TestRoutineSchedulerTickReconcilesUncertainOccurrenceWithoutReposting(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := NewMemoryLedger()
	ledger.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	routine, err := ledger.CreateRoutine(context.Background(), identity, testRoutineDefinition("10:00", "catch_up"), now.Add(-24*time.Hour))
	if err != nil { t.Fatal(err) }
	fake := &schedulerFakeDagu{available: true, enqueueErr: context.DeadlineExceeded}
	scheduler := NewRoutineScheduler(ledger, fake, nil)
	if _, err := scheduler.TickRoutine(context.Background(), identity, routine.RoutineID, now); err != nil { t.Fatal(err) }
	if enqueues, _ := fake.counts(); enqueues != 1 { t.Fatalf("first tick POSTs = %d", enqueues) }
	if _, err := scheduler.TickRoutine(context.Background(), identity, routine.RoutineID, now.Add(time.Minute)); err != nil { t.Fatal(err) }
	if enqueues, _ := fake.counts(); enqueues != 1 { t.Fatalf("second tick POSTs = %d", enqueues) }
	fake.mu.Lock()
	fake.lookup = RunObservation{Found: true, WorkerID: "worker-a", Status: "running"}
	fake.mu.Unlock()
	touched, err := scheduler.TickRoutine(context.Background(), identity, routine.RoutineID, now.Add(2*time.Minute))
	if err != nil { t.Fatal(err) }
	dispatched := false
	for _, occurrence := range touched {
		if occurrence.ScheduledFor.Equal(now) && occurrence.State == "dispatched" { dispatched = true }
	}
	if !dispatched { t.Fatalf("third tick did not reconcile slot to dispatched: %+v", touched) }
	if enqueues, _ := fake.counts(); enqueues != 1 { t.Fatalf("total POSTs = %d", enqueues) }
}

func TestRoutineSchedulerPendingOccurrenceUsesItsOwnVersionRoute(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := NewMemoryLedger()
	ledger.SetRouteResolver(RouteEnvelopeResolver{Routes: map[string]RoutePolicy{
		"build": {DAG: "build", PrimaryWorker: "worker-a", PrimaryRoute: "worker-route", AllowedTools: []string{"read", "write"}},
		"new-dag": {DAG: "new-dag", PrimaryWorker: "worker-a", PrimaryRoute: "new-route", AllowedTools: []string{"read", "write"}},
	}})
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("23:00", "catch_up")
	routine, err := ledger.CreateRoutine(context.Background(), identity, definition, now.Add(-24*time.Hour))
	if err != nil { t.Fatal(err) }
	slot := now.Add(-11 * time.Hour)
	ledger.mu.Lock()
	head := ledger.handoffState.Routines[routine.RoutineID]
	head.Occurrences[slot.Format(time.RFC3339)] = contracts.Occurrence{
		OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: slot,
		Deadline: now.Add(time.Hour), State: "deferred", Reason: "worker_unavailable",
	}
	ledger.mu.Unlock()
	updatedDefinition := definition
	updatedDefinition.HandoffTemplate.DaguDAG = "new-dag"
	_, err = ledger.UpdateRoutine(context.Background(), identity, routine.RoutineID, 1, updatedDefinition, now)
	if err != nil { t.Fatal(err) }
	fake := &schedulerFakeDagu{available: true, availableRoutes: map[string]bool{"worker-route": true, "new-route": false}}
	if _, err := NewRoutineScheduler(ledger, fake, nil).TickRoutine(context.Background(), identity, routine.RoutineID, now); err != nil {
		t.Fatal(err)
	}
	if enqueues, _ := fake.counts(); enqueues != 1 { t.Fatalf("version 1 occurrence enqueues = %d, want 1", enqueues) }
}

func TestRoutineSchedulerUnavailablePolicies(t *testing.T) {
	for _, test := range []struct {
		policy string
		want   string
	}{
		{policy: "defer", want: "deferred"},
		{policy: "fail", want: "failed"},
		{policy: "fallback", want: "dispatched"},
	} {
		t.Run(test.policy, func(t *testing.T) {
			now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
			ledger := NewMemoryLedger()
			ledger.SetRouteResolver(testRouteResolver())
			identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
			definition := testRoutineDefinition("10:00", "catch_up")
			definition.WorkerUnavailablePolicy = test.policy
			if test.policy == "fallback" {
				route := "worker-b"
				definition.PermittedFallback = &route
			}
			routine, err := ledger.CreateRoutine(context.Background(), identity, definition, now.Add(-24*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			fake := &schedulerFakeDagu{available: false}
			if test.policy == "fallback" {
				fake.availableRoutes = map[string]bool{"worker-route": false, "fallback-route": true}
			}
			touched, err := NewRoutineScheduler(ledger, fake, nil).TickRoutine(context.Background(), identity, routine.RoutineID, now)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, occurrence := range touched {
				if occurrence.ScheduledFor.Equal(now) {
					found = true
					if occurrence.State != test.want {
						t.Fatalf("occurrence state = %q, want %q", occurrence.State, test.want)
					}
					if test.policy == "fallback" && occurrence.HandoffID == nil {
						t.Fatal("fallback occurrence has no handoff")
					}
				}
			}
			if !found {
				t.Fatalf("TickRoutine() did not touch slot %s: %+v", now, touched)
			}
		})
	}
}

func TestRoutineSchedulerScheduledChildRequiresItsPersistedRoute(t *testing.T) {
	for _, test := range []struct {
		name          string
		initial       map[string]bool
		swapped        map[string]bool
		recovered      map[string]bool
		persistedRoute string
	}{
		{name: "primary", initial: map[string]bool{"worker-route": true, "fallback-route": false}, swapped: map[string]bool{"worker-route": false, "fallback-route": true}, recovered: map[string]bool{"worker-route": true, "fallback-route": false}, persistedRoute: "worker-route"},
		{name: "fallback", initial: map[string]bool{"worker-route": false, "fallback-route": true}, swapped: map[string]bool{"worker-route": true, "fallback-route": false}, recovered: map[string]bool{"worker-route": false, "fallback-route": true}, persistedRoute: "fallback-route"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
			ledger := NewMemoryLedger()
			ledger.SetRouteResolver(testRouteResolver())
			identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
			definition := testRoutineDefinition("10:00", "catch_up")
			definition.WorkerUnavailablePolicy = "fallback"
			fallbackWorker := "worker-b"
			definition.PermittedFallback = &fallbackWorker
			routine, err := ledger.CreateRoutine(ctx, identity, definition, now.Add(-24*time.Hour))
			if err != nil { t.Fatal(err) }
			slot := now
			ledger.mu.Lock()
			ledger.handoffState.Routines[routine.RoutineID].Occurrences[slot.Format(time.RFC3339)] = contracts.Occurrence{
				OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: slot,
				Deadline: slot.Add(time.Hour), State: "scheduled",
			}
			ledger.mu.Unlock()
			occurrence, err := ledger.PrepareOccurrence(ctx, identity, routine.RoutineID, slot, test.initial["worker-route"], test.initial["fallback-route"], now)
			if err != nil || occurrence.HandoffID == nil { t.Fatalf("prepare child = %+v, %v", occurrence, err) }
			route, err := ledger.HandoffRoute(ctx, identity, *occurrence.HandoffID)
			if err != nil || route != test.persistedRoute { t.Fatalf("persisted route = %q, %v; want %q", route, err, test.persistedRoute) }

			fake := &schedulerFakeDagu{availableRoutes: test.swapped}
			scheduler := NewRoutineScheduler(ledger, fake, nil)
			tickNow := now.Add(time.Second)
			if _, err := scheduler.TickRoutine(ctx, identity, routine.RoutineID, tickNow); err != nil { t.Fatal(err) }
			if enqueues, _ := fake.counts(); enqueues != 0 { t.Fatalf("swapped availability POSTs = %d, want 0", enqueues) }

			fake.availableRoutes = test.recovered
			if _, err := scheduler.TickRoutine(ctx, identity, routine.RoutineID, tickNow.Add(time.Second)); err != nil { t.Fatal(err) }
			if enqueues, _ := fake.counts(); enqueues != 1 { t.Fatalf("recovered availability POSTs = %d, want 1", enqueues) }
		})
	}
}

func TestRoutineSchedulerTickCatchesUpBacklogAcrossBatches(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	ledger := NewMemoryLedger()
	ledger.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("00:00", "catch_up")
	routine, err := ledger.CreateRoutine(context.Background(), identity, definition, now.Add(-41*24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	fake := &schedulerFakeDagu{available: true}
	touched, err := NewRoutineScheduler(ledger, fake, nil).TickRoutine(context.Background(), identity, routine.RoutineID, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(touched) != 41 {
		t.Fatalf("touched occurrences = %d, want 41", len(touched))
	}
	dispatched, expired := 0, 0
	slots := map[int64]bool{}
	for _, occurrence := range touched {
		slot := occurrence.ScheduledFor.UTC().Unix()
		if slots[slot] { t.Fatalf("duplicate occurrence slot %s", occurrence.ScheduledFor) }
		slots[slot] = true
		switch occurrence.State {
		case "dispatched":
			dispatched++
		case "expired":
			expired++
		default:
			t.Fatalf("occurrence at %s state = %q, want dispatched or expired", occurrence.ScheduledFor, occurrence.State)
		}
	}
	if dispatched != 0 || expired != 41 {
		t.Fatalf("dispatched/expired occurrences = %d/%d, want 0/41", dispatched, expired)
	}
	ledger.mu.Lock()
	cursor := ledger.handoffsLocked().Routines[routine.RoutineID].Cursor
	ledger.mu.Unlock()
	if !cursor.Equal(now) {
		t.Fatalf("cursor = %s, want %s", cursor, now)
	}
}

func TestRoutineSchedulerTickUsesUTCAndStableEmptyDependencies(t *testing.T) {
	ledger := NewMemoryLedger()
	fake := &schedulerFakeDagu{available: true}
	scheduler := NewRoutineScheduler(ledger, fake, func() time.Time { return time.Unix(0, 0) })
	_, err := scheduler.TickRoutine(context.Background(), DeviceIdentity{OwnerID: "owner"}, "missing", time.Now())
	if err == nil {
		t.Fatal("expected missing routine error")
	}
}

func (f *schedulerFakeDagu) RouteDetached(route string) bool {
	return route == f.detachedRoute
}

func TestDispatchAfterRouteReattached(t *testing.T) {
	now := time.Now().UTC()
	ctx := context.Background()
	ledger, owner, handoff := newSchedulerHandoff(t, now)
	fake := &schedulerFakeDagu{detachedRoute: "worker-route"}
	scheduler := NewRoutineScheduler(ledger, fake, nil)
	if _, _, err := scheduler.DispatchHandoff(ctx, owner, handoff.HandoffID, now); err != ErrWorkerUnavailable {
		t.Fatalf("detached dispatch: %v", err)
	}
	stored, err := ledger.GetHandoff(ctx, owner, handoff.HandoffID)
	if err != nil || stored.State != "accepted" || fake.enqueues != 0 {
		t.Fatalf("detached handoff state=%s enqueues=%d err=%v", stored.State, fake.enqueues, err)
	}
	fake.detachedRoute = ""
	result, pending, err := scheduler.DispatchHandoff(ctx, owner, handoff.HandoffID, now)
	if err != nil || pending || result.State != "dispatched" || fake.enqueues != 1 {
		t.Fatalf("reattached handoff state=%s pending=%v enqueues=%d err=%v", result.State, pending, fake.enqueues, err)
	}
}
