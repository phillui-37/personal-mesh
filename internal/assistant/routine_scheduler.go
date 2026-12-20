package assistant

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	ErrStoreUnavailable = errors.New("assistant: handoff routine store unavailable")
	ErrDaguUnavailable = errors.New("assistant: Dagu reconciler unavailable")
	ErrWorkerUnavailable = errors.New("assistant: worker unavailable")
)

type routineRouteResolver interface {
	ResolveRoute(string, string) (contracts.HandoffEnvelope, error)
}

type pendingOccurrenceLister interface {
	ListPendingOccurrences(context.Context, DeviceIdentity, string) ([]contracts.Occurrence, error)
}

type routineVersionGetter interface {
	GetRoutineVersion(context.Context, DeviceIdentity, string, int64) (contracts.Routine, error)
}

func NewDaguReconcilerAdapter(r *dagu.HandoffReconciler) DaguReconciler {
	return daguReconcilerAdapter{reconciler: r}
}

type daguReconcilerAdapter struct { reconciler *dagu.HandoffReconciler }

func (a daguReconcilerAdapter) Available(ctx context.Context, route string) (bool, error) {
	return a.reconciler.Available(ctx, route)
}

func (a daguReconcilerAdapter) Lookup(ctx context.Context, key RunKey) (RunObservation, error) {
	out, err := a.reconciler.Lookup(ctx, key.DAG, key.RunID)
	return RunObservation{Found: out.Found, WorkerID: out.WorkerID, Status: out.Status}, err
}

func (a daguReconcilerAdapter) Enqueue(ctx context.Context, key RunKey, route string, offer contracts.HandoffOffer) (RunObservation, error) {
	out, err := a.reconciler.Enqueue(ctx, key.DAG, key.RunID, route, offer)
	return RunObservation{Found: out.Found, WorkerID: out.WorkerID, Status: out.Status}, err
}

type RoutineScheduler struct {
	store HandoffRoutineStore
	reconciler DaguReconciler
	clock func() time.Time
	policy *routinePolicy
}

func NewRoutineScheduler(store HandoffRoutineStore, reconciler DaguReconciler, clock func() time.Time) *RoutineScheduler {
	if clock == nil { clock = time.Now }
	return &RoutineScheduler{store: store, reconciler: reconciler, clock: clock}
}

func (s *RoutineScheduler) routeDetached(route string) bool {
	policy, ok := s.reconciler.(interface{ RouteDetached(string) bool })
	return ok && policy.RouteDetached(route)
}

func (a daguReconcilerAdapter) RouteDetached(route string) bool {
	return a.reconciler.RouteDetached(route)
}

func (s *RoutineScheduler) DispatchHandoff(ctx context.Context, identity DeviceIdentity, handoffID string, now time.Time) (contracts.Handoff, bool, error) {
	if s.store == nil { return contracts.Handoff{}, false, ErrStoreUnavailable }
	if s.reconciler == nil { return contracts.Handoff{}, false, ErrDaguUnavailable }
	operator := s.reconciler
	if s.policy != nil {
		h, err := s.store.GetHandoff(ctx, identity, handoffID)
		if err != nil { return h, false, err }
		if h.DeviceID == "@routine" {
			s.policy.dispatchMu.Lock()
			defer s.policy.dispatchMu.Unlock()
			if err := s.policy.check(ctx, h.DaguDAG, h.State == "accepted"); err != nil {
				return h, false, err
			}
			operator = s.policy.operator
		}
	}
	ticket, err := s.store.BeginDispatch(ctx, identity, handoffID, now, s.routeDetached)
	if err != nil { return ticket.Handoff, false, err }
	key := RunKey{DAG: ticket.Handoff.DaguDAG, RunID: ticket.Handoff.DaguRunID}
	var obs RunObservation
	if ticket.MayPost {
		obs, err = operator.Enqueue(ctx, key, ticket.Route, ticket.Handoff.HandoffOffer)
		if saveErr := s.recordRoutineOutcome(ctx, ticket.Handoff, obs, err); saveErr != nil {
			return ticket.Handoff, true, saveErr
		}
		if err != nil || !obs.Found { return ticket.Handoff, true, nil }
	} else {
		obs, err = s.lookupHandoff(ctx, ticket.Handoff)
		if errors.Is(err, ErrPrivilegeStore) || errors.Is(err, ErrForbidden) { return ticket.Handoff, false, err }
		if err != nil || !obs.Found { return ticket.Handoff, ticket.Handoff.State == "uncertain", nil }
	}
	handoff, err := s.store.Observe(ctx, identity, ticket, obs, now)
	return handoff, false, err
}

func (s *RoutineScheduler) ReconcileHandoff(ctx context.Context, identity DeviceIdentity, handoffID string, now time.Time) (contracts.Handoff, bool, error) {
	if s.store == nil { return contracts.Handoff{}, false, ErrStoreUnavailable }
	if s.reconciler == nil { return contracts.Handoff{}, false, ErrDaguUnavailable }
	handoff, err := s.store.GetHandoff(ctx, identity, handoffID)
	if err != nil { return handoff, false, err }
	if handoff.State == "accepted" { return handoff, false, ErrInvalidTransition }
	if handoff.State != "uncertain" && handoff.State != "dispatched" { return handoff, false, nil }
	if s.policy != nil && handoff.DeviceID == "@routine" {
		if err := s.policy.check(ctx, handoff.DaguDAG, false); err != nil {
			return handoff, false, err
		}
	}
	ticket, err := s.store.BeginDispatch(ctx, identity, handoffID, now, s.routeDetached)
	if err != nil { return handoff, false, err }
	obs, err := s.lookupHandoff(ctx, handoff)
	if errors.Is(err, ErrPrivilegeStore) || errors.Is(err, ErrForbidden) { return ticket.Handoff, false, err }
	if err != nil || !obs.Found { return ticket.Handoff, handoff.State == "uncertain", nil }
	result, err := s.store.Observe(ctx, identity, ticket, obs, now)
	return result, false, err
}

func (s *RoutineScheduler) TickRoutine(ctx context.Context, identity DeviceIdentity, routineID string, now time.Time) ([]contracts.Occurrence, error) {
	if s.store == nil { return nil, ErrStoreUnavailable }
	if s.reconciler == nil { return nil, ErrDaguUnavailable }
	tickNow := now.UTC()
	if err := s.store.Sweep(ctx, identity, tickNow); err != nil { return nil, err }
	touchedBySlot := make(map[int64]contracts.Occurrence)
	for batch := 0; batch < 64; batch++ {
		created, err := s.store.Materialize(ctx, identity, routineID, tickNow)
		if err != nil { return nil, err }
		for _, occurrence := range created {
			touchedBySlot[occurrence.ScheduledFor.UTC().Unix()] = occurrence
		}
		if len(created) == 0 { break }
	}
	if lister, ok := s.store.(pendingOccurrenceLister); ok {
		pending, err := lister.ListPendingOccurrences(ctx, identity, routineID)
		if err != nil { return nil, err }
		for _, occurrence := range pending {
			if occurrence.State == "dispatched" && s.policy == nil {
				continue
			}
			slot := occurrence.ScheduledFor.UTC().Unix()
			if _, exists := touchedBySlot[slot]; !exists {
				touchedBySlot[slot] = occurrence
			}
		}
	}
	routine, err := s.store.GetRoutine(ctx, identity, routineID)
	if err != nil { return nil, err }
	slots := make([]int64, 0, len(touchedBySlot))
	for slot := range touchedBySlot { slots = append(slots, slot) }
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	primaryRoute := routine.HandoffTemplate.DaguDAG
	fallbackRoute := ""
	if resolver, ok := s.store.(routineRouteResolver); ok {
		if envelope, resolveErr := resolver.ResolveRoute(routine.HandoffTemplate.DaguDAG, ""); resolveErr == nil {
			primaryRoute = envelope.WorkerRoute
		}
		if routine.PermittedFallback != nil {
			if envelope, resolveErr := resolver.ResolveRoute(routine.HandoffTemplate.DaguDAG, *routine.PermittedFallback); resolveErr == nil {
				fallbackRoute = envelope.WorkerRoute
			}
		}
	}
	if routine.PermittedFallback != nil && fallbackRoute == "" { fallbackRoute = *routine.PermittedFallback }
	for _, slot := range slots {
		occurrence := touchedBySlot[slot]
		if (occurrence.State == "uncertain" || (s.policy != nil && occurrence.State == "dispatched")) && occurrence.HandoffID != nil {
			child, pending, err := s.ReconcileHandoff(ctx, identity, *occurrence.HandoffID, tickNow)
			if errors.Is(err, ErrDeadlineExpired) {
				occurrence.State, occurrence.Reason = "expired", "deadline"
				touchedBySlot[slot] = occurrence
				continue
			}
			if err != nil { return nil, err }
			if !pending && child.State == "dispatched" { occurrence.State = "dispatched" }
			touchedBySlot[slot] = occurrence
			continue
		}
		if occurrence.State != "scheduled" && occurrence.State != "deferred" { continue }
		routineForOccurrence := routine
		if getter, ok := s.store.(routineVersionGetter); ok {
			routineForOccurrence, err = getter.GetRoutineVersion(ctx, identity, routineID, occurrence.Version)
			if err != nil { return nil, err }
		}
		if err := s.policy.check(ctx, routineForOccurrence.HandoffTemplate.DaguDAG, true); err != nil {
			return nil, err
		}
		primaryRoute, fallbackRoute = routineForOccurrence.HandoffTemplate.DaguDAG, ""
		if resolver, ok := s.store.(routineRouteResolver); ok {
			if envelope, resolveErr := resolver.ResolveRoute(routineForOccurrence.HandoffTemplate.DaguDAG, ""); resolveErr == nil {
				primaryRoute = envelope.WorkerRoute
			}
			if routineForOccurrence.PermittedFallback != nil {
				if envelope, resolveErr := resolver.ResolveRoute(routineForOccurrence.HandoffTemplate.DaguDAG, *routineForOccurrence.PermittedFallback); resolveErr == nil {
					fallbackRoute = envelope.WorkerRoute
				}
			}
		}
		if routineForOccurrence.PermittedFallback != nil && fallbackRoute == "" { fallbackRoute = *routineForOccurrence.PermittedFallback }
		primary, probeErr := s.reconciler.Available(ctx, primaryRoute)
		if probeErr != nil { primary = false }
		fallback := false
		if routineForOccurrence.PermittedFallback != nil {
			fallback, probeErr = s.reconciler.Available(ctx, fallbackRoute)
			if probeErr != nil { fallback = false }
		}
		prepared, err := s.store.PrepareOccurrence(ctx, identity, routineID, occurrence.ScheduledFor, primary, fallback, tickNow)
		if err != nil { return nil, err }
		slot := prepared.ScheduledFor.UTC().Unix()
		touchedBySlot[slot] = prepared
		workerRouteAvailable := primary || (routineForOccurrence.WorkerUnavailablePolicy == "fallback" && fallback)
		selectedRoute := ""
		if prepared.HandoffID != nil && prepared.State == "scheduled" {
			selectedRoute, err = s.store.HandoffRoute(ctx, identity, *prepared.HandoffID)
			if err != nil {
				return nil, err
			}
			switch {
			case selectedRoute == "":
				workerRouteAvailable = false
			case selectedRoute == primaryRoute:
				workerRouteAvailable = primary
			case routineForOccurrence.PermittedFallback != nil && selectedRoute == fallbackRoute:
				workerRouteAvailable = routineForOccurrence.PermittedFallback != nil && fallback
			default:
				workerRouteAvailable, probeErr = s.reconciler.Available(ctx, selectedRoute)
				if probeErr != nil {
					workerRouteAvailable = false
				}
			}
		}
		if prepared.HandoffID != nil && (prepared.State == "uncertain" || prepared.State == "dispatched" || prepared.State == "worker_claimed" || (prepared.State == "scheduled" && workerRouteAvailable)) {
			child, pending, err := s.DispatchHandoff(ctx, identity, *prepared.HandoffID, tickNow)
			if errors.Is(err, ErrDeadlineExpired) {
				prepared, err = s.store.PrepareOccurrence(ctx, identity, routineID, prepared.ScheduledFor, primary, fallback, tickNow)
				if err != nil { return nil, err }
				touchedBySlot[slot] = prepared
				continue
			}
			if err != nil { return nil, err }
			if !pending && child.State == "dispatched" { prepared.State = "dispatched" }
			if pending && child.State == "uncertain" { prepared.State = "uncertain" }
			touchedBySlot[slot] = prepared
		}
	}
	touched := make([]contracts.Occurrence, 0, len(touchedBySlot))
	for _, occurrence := range touchedBySlot {
		touched = append(touched, occurrence)
	}
	sort.Slice(touched, func(i,j int) bool { return touched[i].ScheduledFor.Before(touched[j].ScheduledFor) })
	return touched, nil
}

func (s *RoutineScheduler) Run(ctx context.Context, interval time.Duration, owners func() []DeviceIdentity) {
	if interval <= 0 { interval = 30 * time.Second }
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var mutex sync.Mutex
	tick := func() {
		mutex.Lock()
		defer mutex.Unlock()
		for _, owner := range owners() {
			if s.store == nil { continue }
			now := s.clock().UTC()
			if err := s.store.Sweep(ctx, owner, now); err != nil { continue }
			routines, err := s.store.ListRoutines(ctx, owner)
			if err != nil { continue }
			for _, routine := range routines {
				_, _ = s.TickRoutine(ctx, owner, routine.RoutineID, now)
			}
		}
	}
	tick()
	for {
		select {
		case <-ctx.Done(): return
		case <-ticker.C: tick()
		}
	}
}
