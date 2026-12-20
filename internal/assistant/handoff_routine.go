package assistant

import (
	"context"
	"errors"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	ErrVersionConflict = errors.New("assistant: routine version conflict")
	ErrMemoryRevisionStale = errors.New("assistant: supplied memory revision is stale")
	ErrMemoryNotPermitted = errors.New("assistant: supplied memory is not permitted")
	ErrRunMismatch = errors.New("assistant: observed Dagu run does not match")
	ErrInvalidContract = errors.New("assistant: invalid handoff or routine contract")
	ErrDeadlineExpired = errors.New("assistant: handoff deadline expired")
	ErrForbidden = errors.New("assistant: operation forbidden")
)

type RunKey struct {
	DAG   string
	RunID string
}

type RunObservation struct {
	Found    bool
	WorkerID string
	Status   string
}

type DispatchTicket struct {
	Handoff    contracts.Handoff
	Route      string
	Generation int64
	MayPost    bool
}

type RoutePolicy struct {
	DAG                 string
	PrimaryWorker       string
	PrimaryRoute        string
	FallbackWorkers     map[string]string
	AllowedTools        []string
	AllowedDestinations []string
	OfferTools          []string
	OfferDestinations   []string
}

type RouteEnvelopeResolver struct {
	Routes map[string]RoutePolicy
}

func (r RouteEnvelopeResolver) Resolve(dag, worker string) (contracts.HandoffEnvelope, error) {
	policy, ok := r.Routes[dag]
	if !ok || policy.DAG != dag {
		return contracts.HandoffEnvelope{}, ErrForbidden
	}
	route := ""
	if worker == "" || worker == policy.PrimaryWorker {
		worker = policy.PrimaryWorker
		route = policy.PrimaryRoute
	} else {
		route = policy.FallbackWorkers[worker]
	}
	if route == "" {
		return contracts.HandoffEnvelope{}, ErrForbidden
	}
	return contracts.HandoffEnvelope{
		DaguDAG: dag, WorkerRoute: route, WorkerID: worker,
		AllowedTools: append([]string(nil), policy.AllowedTools...),
		AllowedDestinations: append([]string(nil), policy.AllowedDestinations...),
	}, nil
}

type HandoffRoutineStore interface {
	SetRouteResolver(RouteEnvelopeResolver)
	Submit(context.Context, DeviceIdentity, contracts.HandoffOffer, time.Time) (contracts.Handoff, bool, error)
	GetHandoff(context.Context, DeviceIdentity, string) (contracts.Handoff, error)
	HandoffRoute(context.Context, DeviceIdentity, string) (string, error)
	ListHandoffs(context.Context, DeviceIdentity) ([]contracts.Handoff, error)
	BeginDispatch(context.Context, DeviceIdentity, string, time.Time, func(string) bool) (DispatchTicket, error)
	Observe(context.Context, DeviceIdentity, DispatchTicket, RunObservation, time.Time) (contracts.Handoff, error)
	Claim(context.Context, DeviceIdentity, string, contracts.WorkerClaim, RunObservation, time.Time) (contracts.Handoff, error)
	Verify(context.Context, DeviceIdentity, string, contracts.Verification, time.Time) (contracts.Handoff, error)
	Cancel(context.Context, DeviceIdentity, string, time.Time) (contracts.Handoff, error)
	CreateRoutine(context.Context, DeviceIdentity, contracts.RoutineDefinition, time.Time) (contracts.Routine, error)
	UpdateRoutine(context.Context, DeviceIdentity, string, int64, contracts.RoutineDefinition, time.Time) (contracts.Routine, error)
	GetRoutine(context.Context, DeviceIdentity, string) (contracts.Routine, error)
	ListRoutines(context.Context, DeviceIdentity) ([]contracts.Routine, error)
	Materialize(context.Context, DeviceIdentity, string, time.Time) ([]contracts.Occurrence, error)
	PrepareOccurrence(context.Context, DeviceIdentity, string, time.Time, bool, bool, time.Time) (contracts.Occurrence, error)
	Sweep(context.Context, DeviceIdentity, time.Time) error
	recordRoutineOutcome(context.Context, PrivilegeStore, contracts.Handoff, CapabilityOutcome) error
}

type DaguReconciler interface {
	Available(context.Context, string) (bool, error)
	Lookup(context.Context, RunKey) (RunObservation, error)
	Enqueue(context.Context, RunKey, string, contracts.HandoffOffer) (RunObservation, error)
}
