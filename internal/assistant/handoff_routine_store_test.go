package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestCanonicalOfferHashNormalizesSetsAndOffsets(t *testing.T) {
	deadline := time.Date(2026, 3, 1, 12, 0, 0, 0, time.FixedZone("plus-one", 3600))
	first := testHandoffOffer(deadline)
	second := testHandoffOffer(deadline.UTC())
	second.AllowedTools = []string{"write", "read"}
	second.AcceptanceChecks = []string{"result", "safe"}
	hash1, err := CanonicalOfferHash(first)
	if err != nil {
		t.Fatal(err)
	}
	hash2, err := CanonicalOfferHash(second)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 != hash2 {
		t.Fatalf("equivalent offers differ: %s != %s", hash1, hash2)
	}
	second.TaskID = "changed"
	hash3, err := CanonicalOfferHash(second)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 == hash3 {
		t.Fatal("changed offer retained canonical hash")
	}
}

func TestDueSlotsDSTGapAndFold(t *testing.T) {
	location, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	definition := testRoutineDefinition("02:30", "skip")
	definition.Timezone = location.String()
	gapStart := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC)
	gapEnd := time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC)
	gap, err := DueSlots(definition, gapStart, gapEnd)
	if err != nil {
		t.Fatal(err)
	}
	if len(gap) != 0 {
		t.Fatalf("spring gap produced %v", gap)
	}
	definition.Schedule = "daily 01:30"
	foldStart := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	foldEnd := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	fold, err := DueSlots(definition, foldStart, foldEnd)
	if err != nil {
		t.Fatal(err)
	}
	if len(fold) != 1 || !fold[0].Equal(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)) {
		t.Fatalf("fall fold slots = %v", fold)
	}
}

func TestDueSlotsFoldSplitAcrossPersistentTicks(t *testing.T) {
	definition := testRoutineDefinition("01:30", "catch_up")
	definition.Timezone = "America/New_York"
	first, err := DueSlots(definition, time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC))
	if err != nil || len(first) != 1 || !first[0].Equal(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)) {
		t.Fatalf("first fold tick = %v, %v", first, err)
	}
	second, err := DueSlots(definition, time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC))
	if err != nil || len(second) != 0 { t.Fatalf("second fold tick = %v, %v", second, err) }
}

func TestDueSlotsMidnightDSTTransitionSameDayWindow(t *testing.T) {
	definition := testRoutineDefinition("15:00", "catch_up")
	definition.Timezone = "America/Havana"
	slots, err := DueSlots(definition, time.Date(2026, 3, 8, 12, 0, 0, 0, time.UTC), time.Date(2026, 3, 8, 23, 0, 0, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	want := time.Date(2026, 3, 8, 19, 0, 0, 0, time.UTC)
	if len(slots) != 1 || !slots[0].Equal(want) { t.Fatalf("Havana slots = %v, want [%s]", slots, want) }
}

func TestPersistentRoutineMaterializationKeepsOneFoldOccurrenceAcrossRestart(t *testing.T) {
	directory := t.TempDir()
	store, err := NewPersistentMemoryLedger(directory)
	if err != nil { t.Fatal(err) }
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("01:30", "catch_up")
	definition.Timezone = "America/New_York"
	routine, err := store.CreateRoutine(context.Background(), identity, definition, time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	first, err := store.Materialize(context.Background(), identity, routine.RoutineID, time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	foldSlot := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)
	firstFoldCount := 0
	for _, occurrence := range first { if occurrence.ScheduledFor.Equal(foldSlot) { firstFoldCount++ } }
	if firstFoldCount != 1 { t.Fatalf("first tick fold occurrences = %d, want 1", firstFoldCount) }
	reopened, err := NewPersistentMemoryLedger(directory)
	if err != nil { t.Fatal(err) }
	reopened.SetRouteResolver(testRouteResolver())
	second, err := reopened.Materialize(context.Background(), identity, routine.RoutineID, time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	for _, occurrence := range second {
		if occurrence.ScheduledFor.Equal(foldSlot) { t.Fatal("second tick repeated the fold occurrence") }
	}
	reopened.mu.Lock()
	count := 0
	for _, occurrence := range reopened.handoffState.Routines[routine.RoutineID].Occurrences {
		if occurrence.ScheduledFor.Equal(foldSlot) { count++ }
	}
	reopened.mu.Unlock()
	if count != 1 { t.Fatalf("persistent fold occurrences = %d, want 1", count) }
}

func TestMemoryPrepareOccurrenceReplayKeepsSingleChild(t *testing.T) {
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	routine, err := store.CreateRoutine(context.Background(), identity, testRoutineDefinition("08:00", "catch_up"), time.Now())
	if err != nil { t.Fatal(err) }
	at := routine.EffectiveAt
	store.mu.Lock()
	store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{
		OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: at, Deadline: at.Add(time.Hour), State: "scheduled",
	}
	store.mu.Unlock()
	first, err := store.PrepareOccurrence(context.Background(), identity, routine.RoutineID, at, true, false, at)
	if err != nil || first.HandoffID == nil { t.Fatalf("first prepare = %+v, %v", first, err) }
	second, err := store.PrepareOccurrence(context.Background(), identity, routine.RoutineID, at, true, false, at)
	if err != nil || second.HandoffID == nil || *first.HandoffID != *second.HandoffID {
		t.Fatalf("replayed prepare = %+v, %v; first = %+v", second, err, first)
	}
	store.mu.Lock()
	childCount := len(store.handoffState.Handoffs)
	store.mu.Unlock()
	if childCount != 1 { t.Fatalf("child handoffs = %d, want 1", childCount) }
}

func TestMemoryDeferredOccurrenceRecoversThroughFallback(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("08:00", "catch_up")
	definition.WorkerUnavailablePolicy = "fallback"
	fallbackWorker := "worker-b"
	definition.PermittedFallback = &fallbackWorker
	routine, err := store.CreateRoutine(ctx, identity, definition, time.Now())
	if err != nil { t.Fatal(err) }
	at := routine.EffectiveAt
	store.mu.Lock()
	store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{
		OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: at, Deadline: at.Add(time.Hour), State: "scheduled",
	}
	store.mu.Unlock()
	first, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, at, false, false, at)
	if err != nil || first.State != "deferred" || first.HandoffID != nil { t.Fatalf("first prepare = %+v, %v", first, err) }
	second, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, at, false, true, at.Add(time.Minute))
	if err != nil || second.HandoffID == nil || second.State != "scheduled" || second.Reason != "" { t.Fatalf("fallback recovery = %+v, %v", second, err) }
	route, err := store.HandoffRoute(ctx, identity, *second.HandoffID)
	if err != nil || route != "fallback-route" { t.Fatalf("recovered route = %q, %v", route, err) }
}

func TestMemoryFallbackWorkerCanClaimSelectedHandoff(t *testing.T) {
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("08:00", "catch_up")
	fallback := "worker-b"
	definition.WorkerUnavailablePolicy, definition.PermittedFallback = "fallback", &fallback
	routine, err := store.CreateRoutine(context.Background(), identity, definition, time.Now())
	if err != nil { t.Fatal(err) }
	at := routine.EffectiveAt
	store.mu.Lock()
	store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{
		OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: at, Deadline: at.Add(time.Hour), State: "scheduled",
	}
	store.mu.Unlock()
	occurrence, err := store.PrepareOccurrence(context.Background(), identity, routine.RoutineID, at, false, true, at)
	if err != nil || occurrence.HandoffID == nil { t.Fatalf("fallback prepare = %+v, %v", occurrence, err) }
	ticket, err := store.BeginDispatch(context.Background(), identity, *occurrence.HandoffID, at, nil)
	if err != nil { t.Fatal(err) }
	handoff, err := store.Observe(context.Background(), identity, ticket, RunObservation{Found: true, WorkerID: "worker-b", Status: "running"}, at)
	if err != nil { t.Fatal(err) }
	claim := contracts.WorkerClaim{DaguDAG: handoff.DaguDAG, DaguRunID: handoff.DaguRunID, WorkerID: "worker-a", OutputRefs: []contracts.ArtifactHashRef{}}
	worker := DeviceIdentity{OwnerID: identity.OwnerID, DeviceID: "worker-device", Role: "worker"}
	if _, err := store.Claim(context.Background(), worker, handoff.HandoffID, claim, RunObservation{Found: true, WorkerID: "worker-a", Status: "succeeded"}, at); !errors.Is(err, ErrRunMismatch) {
		t.Fatalf("primary worker claim error = %v", err)
	}
	claim.WorkerID = "worker-b"
	if _, err := store.Claim(context.Background(), worker, handoff.HandoffID, claim, RunObservation{Found: true, WorkerID: "worker-b", Status: "succeeded"}, at); err != nil {
		t.Fatalf("fallback worker claim error = %v", err)
	}
}

func TestMemoryMaterializeEmitsMissedSkippedResult(t *testing.T) {
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	now := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	routine, err := store.CreateRoutine(context.Background(), identity, testRoutineDefinition("08:00", "skip"), now.Add(-48*time.Hour))
	if err != nil { t.Fatal(err) }
	if _, err := store.Materialize(context.Background(), identity, routine.RoutineID, now.Add(time.Minute)); err != nil { t.Fatal(err) }
	events, err := store.PullDeviceOutbox(context.Background(), identity.OwnerID, identity.DeviceID, 0, 20, false)
	if err != nil { t.Fatal(err) }
	for _, event := range events {
		if event.OriginKind == contracts.OutboxOriginRoutineResult { return }
	}
	t.Fatal("missed skipped occurrence emitted no routine_result")
}

func TestMemoryMaterializeAssignsBoundarySlotToNextVersion(t *testing.T) {
	store := NewMemoryLedger()
	resolver := testRouteResolver()
	resolver.Routes["dag"] = RoutePolicy{
		DAG: "dag", PrimaryWorker: "worker-a", PrimaryRoute: "worker-route",
		FallbackWorkers: map[string]string{"worker-b": "fallback-route"},
		AllowedTools: []string{"read", "write"}, AllowedDestinations: []string{},
	}
	resolver.Routes["next-dag"] = RoutePolicy{
		DAG: "next-dag", PrimaryWorker: "worker-a", PrimaryRoute: "worker-route",
		FallbackWorkers: map[string]string{"worker-b": "fallback-route"},
		AllowedTools: []string{"read", "write"}, AllowedDestinations: []string{},
	}
	store.SetRouteResolver(resolver)
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	definition := testRoutineDefinition("00:00", "catch_up")
	routine, err := store.CreateRoutine(context.Background(), identity, definition, now)
	if err != nil { t.Fatal(err) }
	nextDefinition := definition
	nextDefinition.HandoffTemplate.DaguDAG = "next-dag"
	updated, err := store.UpdateRoutine(context.Background(), identity, routine.RoutineID, 1, nextDefinition, time.Date(2026, 12, 1, 23, 59, 59, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	created, err := store.Materialize(context.Background(), identity, routine.RoutineID, updated.EffectiveAt.Add(time.Second))
	if err != nil { t.Fatal(err) }
	foundBoundary := false
	for _, occurrence := range created {
		if occurrence.ScheduledFor.Equal(updated.EffectiveAt) {
			foundBoundary = true
			if occurrence.Version != 2 {
				t.Fatalf("boundary slot version = %d, want 2", occurrence.Version)
			}
		}
	}
	if !foundBoundary { t.Fatalf("materialized occurrences omit version boundary slot %s: %+v", updated.EffectiveAt, created) }
}

func TestMemoryRunOnceKeepsLastValidMissedSlotBeforeVersionBoundary(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	firstDefinition := testRoutineDefinition("09:00", "run_once")
	firstDefinition.DeadlineSeconds = 90000
	createdAt := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	routine, err := store.CreateRoutine(ctx, identity, firstDefinition, createdAt)
	if err != nil { t.Fatal(err) }
	secondDefinition := firstDefinition
	secondDefinition.Schedule = "daily 10:00"
	updated, err := store.UpdateRoutine(ctx, identity, routine.RoutineID, 1, secondDefinition, time.Date(2026, 12, 2, 8, 59, 59, 0, time.UTC))
	if err != nil { t.Fatal(err) }
	if !updated.EffectiveAt.Equal(time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)) { t.Fatalf("v2 effective at = %s", updated.EffectiveAt) }
	if _, err := store.Materialize(ctx, identity, routine.RoutineID, time.Date(2026, 12, 2, 9, 5, 0, 0, time.UTC)); err != nil { t.Fatal(err) }
	store.mu.Lock()
	defer store.mu.Unlock()
	head := store.handoffState.Routines[routine.RoutineID]
	firstSlot := head.Occurrences[time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC).Format(time.RFC3339)]
	if firstSlot.State != "scheduled" { t.Fatalf("last valid v1 slot state = %q, want scheduled", firstSlot.State) }
	if _, exists := head.Occurrences[time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC).Format(time.RFC3339)]; exists {
		t.Fatal("v1 boundary slot was created")
	}
}

func TestRoutinePrepareOverlapAndChildLifecycle(t *testing.T) {
	ctx := context.Background()
	for _, policy := range []string{"skip", "queue", "cancel_previous"} {
		t.Run(policy, func(t *testing.T) {
			store := NewMemoryLedger()
			store.SetRouteResolver(testRouteResolver())
			identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
			definition := testRoutineDefinition("08:00", "catch_up")
			definition.OverlapPolicy = policy
			routine, err := store.CreateRoutine(ctx, identity, definition, time.Now())
			if err != nil { t.Fatal(err) }
			firstAt := routine.EffectiveAt
			secondAt := firstAt.Add(24*time.Hour)
			store.mu.Lock()
			head := store.handoffState.Routines[routine.RoutineID]
			first := contracts.Occurrence{OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: firstAt, Deadline: firstAt.Add(time.Hour), State: "scheduled"}
			second := first
			second.ScheduledFor, second.Deadline = secondAt, secondAt.Add(time.Hour)
			head.Occurrences[firstAt.Format(time.RFC3339)] = first
			head.Occurrences[secondAt.Format(time.RFC3339)] = second
			store.mu.Unlock()
			got, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, firstAt, true, false, firstAt)
			if err != nil || got.HandoffID == nil { t.Fatalf("first prepare: %+v %v", got, err) }
			next, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, secondAt, true, false, firstAt)
			if err != nil { t.Fatal(err) }
			switch policy {
			case "skip":
				if next.State != "skipped" { t.Fatalf("new occurrence = %+v", next) }
				if next.Reason != "overlap" { t.Fatalf("skip reason = %q", next.Reason) }
			case "queue":
				if next.State != "scheduled" || next.HandoffID != nil { t.Fatalf("queued occurrence = %+v", next) }
			case "cancel_previous":
				if next.HandoffID == nil || next.State != "scheduled" { t.Fatalf("replacement = %+v", next) }
				previous, _ := store.GetHandoff(ctx, identity, *got.HandoffID)
				if previous.State != "cancelled" { t.Fatalf("previous child = %s", previous.State) }
			}
			if policy == "skip" || policy == "cancel_previous" {
				events, err := store.PullDeviceOutbox(ctx, identity.OwnerID, identity.DeviceID, 0, 20, false)
				if err != nil { t.Fatal(err) }
				resultCount := 0
				for _, event := range events {
					if event.OriginKind == contracts.OutboxOriginRoutineResult { resultCount++ }
					if event.OriginKind == contracts.OutboxOriginHandoffResult { t.Fatal("overlap emitted handoff_result") }
				}
				if resultCount != 1 { t.Fatalf("routine_result count = %d", resultCount) }
			}
		})
	}
	t.Run("cancel_previous_issued_ticket_fences_until_terminal", func(t *testing.T) {
		store := NewMemoryLedger()
		store.SetRouteResolver(testRouteResolver())
		identity := DeviceIdentity{OwnerID:"owner", DeviceID:"device", Role:"user"}
		definition := testRoutineDefinition("08:00", "catch_up")
		definition.OverlapPolicy = "cancel_previous"
		routine, err := store.CreateRoutine(ctx, identity, definition, time.Now())
		if err != nil { t.Fatal(err) }
		firstAt, secondAt := routine.EffectiveAt, routine.EffectiveAt.Add(24*time.Hour)
		store.mu.Lock()
		head := store.handoffState.Routines[routine.RoutineID]
		for _, at := range []time.Time{firstAt, secondAt} {
			head.Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{OwnerID:identity.OwnerID, RoutineID:routine.RoutineID, Version:1, ScheduledFor:at, Deadline:at.Add(time.Hour), State:"scheduled"}
		}
		store.mu.Unlock()
		first, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, firstAt, true, false, firstAt)
		if err != nil { t.Fatal(err) }
		if _, err := store.BeginDispatch(ctx, identity, *first.HandoffID, firstAt, nil); err != nil { t.Fatal(err) }
		queued, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, secondAt, true, false, firstAt)
		if err != nil || queued.HandoffID != nil { t.Fatalf("fenced slot: %+v %v", queued, err) }
	})
}

func TestRoutineWorkerUnavailablePolicies(t *testing.T) {
	ctx := context.Background()
	for _, policy := range []string{"defer", "fail", "fallback"} {
		t.Run(policy, func(t *testing.T) {
			store := NewMemoryLedger()
			store.SetRouteResolver(testRouteResolver())
			identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
			definition := testRoutineDefinition("08:00", "catch_up")
			definition.WorkerUnavailablePolicy = policy
			if policy == "fallback" { route := "worker-b"; definition.PermittedFallback = &route }
			routine, err := store.CreateRoutine(ctx, identity, definition, time.Now())
			if err != nil { t.Fatal(err) }
			at := routine.EffectiveAt
			store.mu.Lock()
			store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{
				OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: at, Deadline: at.Add(time.Hour), State: "scheduled",
			}
			store.mu.Unlock()
			availableFallback := policy == "fallback"
			occurrence, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, at, false, availableFallback, at)
			if err != nil { t.Fatal(err) }
			switch policy {
			case "defer":
				if occurrence.State != "deferred" { t.Fatalf("state = %s", occurrence.State) }
				occurrence, err = store.PrepareOccurrence(ctx, identity, routine.RoutineID, at, true, false, at.Add(time.Minute))
				if err != nil || occurrence.HandoffID == nil { t.Fatalf("recovery = %+v, %v", occurrence, err) }
			case "fail":
				if occurrence.State != "failed" { t.Fatalf("state = %s", occurrence.State) }
			case "fallback":
				if occurrence.HandoffID == nil { t.Fatalf("fallback did not create child: %+v", occurrence) }
				child, _ := store.GetHandoff(ctx, identity, *occurrence.HandoffID)
				store.mu.Lock()
				route := store.handoffState.Handoffs[child.HandoffID].Route
				store.mu.Unlock()
				if route != "fallback-route" { t.Fatalf("route = %s", route) }
			}
		})
	}
}

func TestRoutineTerminalTransitionsEmitAtomicResults(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryLedger()
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	definition := testRoutineDefinition("08:00", "catch_up")
	routine, err := store.CreateRoutine(ctx, identity, definition, time.Now())
	if err != nil { t.Fatal(err) }
	at := routine.EffectiveAt
	store.mu.Lock()
	store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)] = contracts.Occurrence{
		OwnerID: identity.OwnerID, RoutineID: routine.RoutineID, Version: 1, ScheduledFor: at, Deadline: at.Add(time.Hour), State: "scheduled",
	}
	store.mu.Unlock()
	occurrence, err := store.PrepareOccurrence(ctx, identity, routine.RoutineID, at, true, false, at)
	if err != nil || occurrence.HandoffID == nil { t.Fatalf("prepare: %+v %v", occurrence, err) }
	ticket, err := store.BeginDispatch(ctx, identity, *occurrence.HandoffID, at, nil)
	if err != nil || !ticket.MayPost { t.Fatalf("dispatch: %+v %v", ticket, err) }
	dispatched, err := store.Observe(ctx, identity, ticket, RunObservation{Found:true, Status:"running"}, at)
	if err != nil || dispatched.State != "dispatched" { t.Fatalf("observe: %+v %v", dispatched, err) }
	worker := DeviceIdentity{OwnerID: identity.OwnerID, DeviceID: "worker-device", Role: "worker"}
	claim := contracts.WorkerClaim{DaguDAG: dispatched.DaguDAG, DaguRunID: dispatched.DaguRunID, WorkerID: "worker-a", OutputRefs: []contracts.ArtifactHashRef{}}
	claimed, err := store.Claim(ctx, worker, dispatched.HandoffID, claim, RunObservation{Found:true, WorkerID:"worker-a", Status:"succeeded"}, at)
	if err != nil { t.Fatal(err) }
	verifier := DeviceIdentity{OwnerID: identity.OwnerID, DeviceID: "verifier-device", Role: "verifier"}
	ref := contracts.ArtifactHashRef{URI:"artifact:result", SHA256:strings.Repeat("a", 64)}
	_, err = store.Verify(ctx, verifier, claimed.HandoffID, contracts.Verification{Verdict:"verified", Checks:[]contracts.CheckEvidence{
		{Check:"safe", Passed:true, Evidence:[]contracts.ArtifactHashRef{ref}},
		{Check:"result", Passed:true, Evidence:[]contracts.ArtifactHashRef{ref}},
	}}, at)
	if err != nil { t.Fatal(err) }
	events, err := store.PullDeviceOutbox(ctx, identity.OwnerID, identity.DeviceID, 0, 20, false)
	if err != nil { t.Fatal(err) }
	seen := map[string]bool{}
	for _, event := range events { seen[event.EventID] = true }
	if !seen["handoff_result:"+claimed.HandoffID] || !seen["routine_result:"+routine.RoutineID+":"+at.Format(time.RFC3339)] {
		t.Fatalf("terminal event set = %v", seen)
	}
}

func TestMemoryHandoffDeadlineTransitions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset time.Duration
	}{
		{name: "cancel"},
		{name: "verify", offset: time.Second},
		{name: "claim_dispatched"},
		{name: "claim_uncertain", offset: time.Second},
		{name: "verify_cancelled", offset: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := NewMemoryLedger()
			store.SetRouteResolver(testRouteResolver())
			owner := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
			worker := DeviceIdentity{OwnerID: owner.OwnerID, DeviceID: "worker-device", Role: "worker"}
			verifier := DeviceIdentity{OwnerID: owner.OwnerID, DeviceID: "verifier-device", Role: "verifier"}
			at := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
			routine, err := store.CreateRoutine(ctx, owner, testRoutineDefinition("08:00", "catch_up"), at.Add(-time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Materialize(ctx, owner, routine.RoutineID, at); err != nil {
				t.Fatal(err)
			}
			occurrence, err := store.PrepareOccurrence(ctx, owner, routine.RoutineID, at, true, false, at)
			if err != nil || occurrence.HandoffID == nil {
				t.Fatalf("prepare = %+v, %v", occurrence, err)
			}
			id := *occurrence.HandoffID
			late := occurrence.Deadline.Add(tc.offset)
			wantErr := ErrDeadlineExpired
			wantHandoff, wantOccurrence := "expired", "expired"
			verification := contracts.Verification{Verdict: "verified"}
			switch tc.name {
			case "cancel":
				_, err = store.Cancel(ctx, owner, id, late)
			case "verify_cancelled":
				if _, err := store.Cancel(ctx, owner, id, at); err != nil {
					t.Fatal(err)
				}
				_, err = store.Verify(ctx, verifier, id, verification, late)
				wantErr = ErrForbidden
				wantHandoff, wantOccurrence = "cancelled", "skipped"
			default:
				ticket, dispatchErr := store.BeginDispatch(ctx, owner, id, at, nil)
				if dispatchErr != nil || !ticket.MayPost {
					t.Fatalf("dispatch = %+v, %v", ticket, dispatchErr)
				}
				if tc.name != "claim_uncertain" {
					if _, err := store.Observe(ctx, owner, ticket, RunObservation{Found: true, Status: "running"}, at); err != nil {
						t.Fatal(err)
					}
				}
				claim := contracts.WorkerClaim{DaguDAG: ticket.Handoff.DaguDAG, DaguRunID: ticket.Handoff.DaguRunID, WorkerID: "worker-a"}
				observation := RunObservation{Found: true, WorkerID: claim.WorkerID, Status: "succeeded"}
				if tc.name == "verify" {
					if _, err := store.Claim(ctx, worker, id, claim, observation, at); err != nil {
						t.Fatal(err)
					}
					_, err = store.Verify(ctx, verifier, id, verification, late)
				} else {
					_, err = store.Claim(ctx, worker, id, claim, observation, late)
					if _, err := store.Claim(ctx, worker, id, claim, observation, late); !errors.Is(err, ErrInvalidTransition) {
						t.Errorf("claim after expiry error = %v, want %v", err, ErrInvalidTransition)
					}
				}
			}
			if !errors.Is(err, wantErr) {
				t.Errorf("transition error = %v, want %v", err, wantErr)
			}
			stored, err := store.GetHandoff(ctx, owner, id)
			if err != nil || stored.State != wantHandoff {
				t.Errorf("stored handoff state = %q, %v, want %q", stored.State, err, wantHandoff)
			}
			store.mu.Lock()
			storedOccurrence := store.handoffState.Routines[routine.RoutineID].Occurrences[at.Format(time.RFC3339)]
			store.mu.Unlock()
			if storedOccurrence.State != wantOccurrence {
				t.Errorf("stored occurrence state = %q, want %q", storedOccurrence.State, wantOccurrence)
			}
			events, err := store.PullDeviceOutbox(ctx, owner.OwnerID, owner.DeviceID, 0, 20, false)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, event := range events {
				if event.EventID != "handoff_result:"+id {
					continue
				}
				count++
				var payload map[string]string
				if err := json.Unmarshal(event.Payload, &payload); err != nil || payload["state"] != wantHandoff {
					t.Errorf("handoff result payload = %s, %v, want state %q", event.Payload, err, wantHandoff)
				}
			}
			wantCount := 1
			if tc.name == "verify_cancelled" {
				wantCount = 0
			}
			if count != wantCount {
				t.Errorf("handoff result count = %d, want %d", count, wantCount)
			}
		})
	}
}

func TestMemoryStoreReplayPrecedesDeadline(t *testing.T) {
	store := NewMemoryLedger()
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	store.SetRouteResolver(testRouteResolver())
	deadline := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	offer := testHandoffOffer(deadline)
	first, fresh, err := store.Submit(context.Background(), identity, offer, deadline.Add(-time.Minute))
	if err != nil || !fresh {
		t.Fatalf("first submit: fresh=%v err=%v", fresh, err)
	}
	replay, fresh, err := store.Submit(context.Background(), identity, offer, deadline)
	if err != nil || fresh || replay.HandoffID != first.HandoffID {
		t.Fatalf("replay after deadline: fresh=%v resource=%+v err=%v", fresh, replay, err)
	}
	offer.TaskID = "different"
	if _, _, err := store.Submit(context.Background(), identity, offer, deadline); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("changed replay error = %v", err)
	}
}

func TestPersistentMemoryLedgerRestoresHandoffAndOutbox(t *testing.T) {
	directory := t.TempDir()
	store, err := NewPersistentMemoryLedger(directory)
	if err != nil {
		t.Fatal(err)
	}
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	offer := testHandoffOffer(time.Now().UTC().Add(time.Hour).Truncate(time.Second))
	first, _, err := store.Submit(context.Background(), identity, offer, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := NewPersistentMemoryLedger(directory)
	if err != nil {
		t.Fatal(err)
	}
	replay, fresh, err := reopened.Submit(context.Background(), identity, offer, time.Now().UTC())
	if err != nil || fresh || replay.HandoffID != first.HandoffID {
		t.Fatalf("reopened replay: fresh=%v resource=%+v err=%v", fresh, replay, err)
	}
	events, err := reopened.PullDeviceOutbox(context.Background(), identity.OwnerID, identity.DeviceID, 0, 10, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 {
		t.Fatalf("non-terminal handoff emitted %d events", len(events))
	}
}

func TestPersistentMemoryLedgerRestoresRoutineAndAcknowledgements(t *testing.T) {
	directory := t.TempDir()
	store, err := NewPersistentMemoryLedger(directory)
	if err != nil { t.Fatal(err) }
	store.SetRouteResolver(testRouteResolver())
	identity := DeviceIdentity{OwnerID:"owner", DeviceID:"device", Role:"user"}
	routine, err := store.CreateRoutine(context.Background(), identity, testRoutineDefinition("09:15", "catch_up"), time.Now())
	if err != nil { t.Fatal(err) }
	mutation := contracts.MemoryMutationRequest{
		OwnerID: identity.OwnerID, DeviceID: identity.DeviceID, ClientMutationID: "mutation-1",
		MemoryID: "memory-1", Operation: contracts.MutationCreate, SchemaVersion: "1",
		RecordType: contracts.ClaimRecordFact, Scope: "user", Subject: "subject", ContentBody: "body",
		ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPublic, AllowedPurposes: []string{"handoff"}, PermittedRoutes: []string{"worker-route"},
		ContentType: "text/plain", Actor: "user", SourceType: "companion_explicit",
	}
	if _, err := store.ApplyMutation(context.Background(), mutation); err != nil { t.Fatal(err) }
	for _, memoryID := range []string{"memory-2", "memory-3", "memory-5"} {
		mutation.ClientMutationID = "mutation-" + strings.TrimPrefix(memoryID, "memory-")
		mutation.MemoryID = memoryID
		mutation.Subject = memoryID
		mutation.ContentBody = "body-" + memoryID
		if _, err := store.ApplyMutation(context.Background(), mutation); err != nil { t.Fatalf("%s mutation: %v", memoryID, err) }
	}
	events, err := store.PullDeviceOutbox(context.Background(), identity.OwnerID, identity.DeviceID, 0, 10, false)
	if err != nil || len(events) == 0 { t.Fatalf("M1 outbox = %d, %v", len(events), err) }
	if err := store.AckDeviceOutbox(context.Background(), identity.OwnerID, identity.DeviceID, events[0].EventSeq); err != nil { t.Fatal(err) }
	reopened, err := NewPersistentMemoryLedger(directory)
	if err != nil { t.Fatal(err) }
	got, err := reopened.GetRoutine(context.Background(), identity, routine.RoutineID)
	if err != nil || got.RoutineID != routine.RoutineID { t.Fatalf("routine restore: %+v %v", got, err) }
	claim, err := reopened.GetClaim(context.Background(), identity.OwnerID, "memory-1")
	if err != nil || claim.CurrentRevision != 1 { t.Fatalf("M1 restore: %+v %v", claim, err) }
	if claim.SourceType != "companion_explicit" || claim.Actor != "user" { t.Fatalf("M1 provenance restore: %+v", claim) }
	for _, memoryID := range []string{"memory-2", "memory-3", "memory-5"} {
		claim, err := reopened.GetClaim(context.Background(), identity.OwnerID, memoryID)
		if err != nil || claim.CurrentRevision == 0 || claim.ContentBody != "body-"+memoryID {
			t.Fatalf("%s restore: %+v %v", memoryID, claim, err)
		}
	}
	reopenedEvents, err := reopened.PullDeviceOutbox(context.Background(), identity.OwnerID, identity.DeviceID, 0, 10, false)
	if err != nil { t.Fatal(err) }
	if len(reopenedEvents) != len(events)-1 {
		t.Fatalf("unacked events after reopen = %d, want %d", len(reopenedEvents), len(events)-1)
	}
	for _, event := range reopenedEvents {
		if event.EventSeq == events[0].EventSeq {
			t.Fatalf("acked event replayed: %d", event.EventSeq)
		}
	}
	if _, err := reopened.GetHandoff(context.Background(), identity, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing handoff error = %v", err)
	}
}

func testHandoffOffer(deadline time.Time) contracts.HandoffOffer {
	return contracts.HandoffOffer{
		HandoffTemplate: contracts.HandoffTemplate{
			ContractVersion: "1", DaguDAG: "build", AllowedTools: []string{"read", "write"},
			AllowedDestinations: []string{}, AcceptanceChecks: []string{"safe", "result"},
		},
		ClientRequestID: "request-1", TaskID: "task-1",
		InputRefs: []contracts.ArtifactHashRef{}, Deadline: deadline,
		SuppliedMemoryRevisions: []contracts.SnapshotSource{},
	}
}

func testRoutineDefinition(hourMinute, missed string) contracts.RoutineDefinition {
	return contracts.RoutineDefinition{
		Schedule: "daily " + hourMinute, Timezone: "UTC", OverlapPolicy: "queue",
		MissedRunPolicy: missed, DeadlineSeconds: 300, WorkerUnavailablePolicy: "defer",
		HandoffTemplate: testHandoffOffer(time.Now().UTC().Add(time.Hour).Truncate(time.Second)).HandoffTemplate,
	}
}

func testRouteResolver() RouteEnvelopeResolver {
	return RouteEnvelopeResolver{Routes: map[string]RoutePolicy{
		"build": {
			DAG: "build", PrimaryWorker: "worker-a", PrimaryRoute: "worker-route",
			FallbackWorkers: map[string]string{"worker-b": "fallback-route"},
			AllowedTools: []string{"read", "write"}, AllowedDestinations: []string{},
		},
	}}
}
