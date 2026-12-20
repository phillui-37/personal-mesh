package assistant

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type routinePolicy struct {
	allowed    RoutineDAGAllowlist
	privileges PrivilegeStore
	operator   DaguReconciler
	// The timer and HTTP dispatcher share the same gate. A waiting child
	// must see any downgrade caused by the previous POST.
	dispatchMu sync.Mutex
}

// SetRoutineScheduler shares one policy across automatic ticks and the
// authenticated tick, dispatch, reconciliation and worker-claim routes.
func (s *Server) SetRoutineScheduler(ledger HandoffRoutineStore, operator DaguReconciler, cfg ConsumerEndpoints) *RoutineScheduler {
	allowed := slices.Clone(cfg.RoutineAllowedDAGs)
	if cfg.RoutineDaguTokenEnv != "" && allowed == nil {
		allowed = RoutineDAGAllowlist{}
	}
	privileges, _ := s.store.(PrivilegeStore)
	scheduler := NewRoutineScheduler(ledger, operator, s.clock)
	scheduler.policy = &routinePolicy{allowed: allowed, privileges: privileges, operator: operator}
	s.routineScheduler = scheduler
	return scheduler
}

func (s *Server) handoffScheduler(st HandoffRoutineStore) *RoutineScheduler {
	if s.routineScheduler != nil {
		return s.routineScheduler
	}
	return NewRoutineScheduler(st, s.reconciler, s.clock)
}

func (p *routinePolicy) check(ctx context.Context, dag string, enqueue bool) error {
	if p == nil {
		return nil
	}
	if p.allowed != nil && !slices.Contains(p.allowed, dag) {
		return ErrForbidden
	}
	if !enqueue {
		return nil
	}
	if p.privileges == nil || p.operator == nil {
		return ErrStoreUnavailable
	}
	privilege, err := p.privileges.GetPrivilege(ctx, "dagu", "routine:"+dag)
	if err != nil {
		return err
	}
	// Only pre-policy installations with no owner decision retain legacy
	// behavior. A saved L0 or downgraded L2 is binding even after a restart.
	if p.allowed == nil && privilege.PolicyRevision == "0" {
		return nil
	}
	if privilege.Domain != contracts.DomainOps || privilege.Level != contracts.PrivilegeL3 || privilege.BreakerTripped {
		return ErrForbidden
	}
	return nil
}

func (s *RoutineScheduler) lookupHandoff(ctx context.Context, h contracts.Handoff) (RunObservation, error) {
	if h.DeviceID == "@routine" {
		if err := s.policy.check(ctx, h.DaguDAG, false); err != nil {
			return RunObservation{}, err
		}
	}
	reconciler := s.reconciler
	if h.DeviceID == "@routine" && s.policy != nil && s.policy.operator != nil {
		reconciler = s.policy.operator
	}
	obs, err := reconciler.Lookup(ctx, RunKey{DAG: h.DaguDAG, RunID: h.DaguRunID})
	if err == nil && obs.Found {
		err = s.recordRoutineOutcome(ctx, h, obs, nil)
	}
	return obs, err
}

// A queued or running response says nothing about the eventual execution.
// A terminal lookup may race with a claim or be replayed after a restart.
func (s *RoutineScheduler) recordRoutineOutcome(ctx context.Context, h contracts.Handoff, obs RunObservation, postErr error) error {
	if s.policy == nil || h.DeviceID != "@routine" {
		return nil
	}
	var outcome CapabilityOutcome
	switch {
	case errors.Is(postErr, context.Canceled), errors.Is(postErr, context.DeadlineExceeded), postErr == nil && !obs.Found:
		outcome = OutcomeUnknown
	case postErr != nil:
		outcome = OutcomeFailure
	case !isDaguTerminal(obs.Status):
		return nil
	case strings.EqualFold(obs.Status, "success"), strings.EqualFold(obs.Status, "succeeded"):
		outcome = OutcomeSuccess
	default:
		outcome = OutcomeFailure
	}
	if s.policy.privileges == nil {
		return ErrPrivilegeStore
	}
	// The initiating request can time out during a POST. Still persist its
	// outcome, bounded independently of the caller's cancelled context.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return s.store.recordRoutineOutcome(saveCtx, s.policy.privileges, h, outcome)
}
