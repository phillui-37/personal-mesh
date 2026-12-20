package assistant

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	ErrInvalidPrivilege       = errors.New("invalid capability privilege")
	ErrPrivilegeOwnerRequired = errors.New("only the owner can set capability privileges")
	ErrPrivilegeStore         = errors.New("capability storage unavailable")
	capabilityID              = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)
)

type CapabilityPrivilege struct {
	Account             string                   `json:"account"`
	Action              string                   `json:"action"`
	Domain              contracts.Domain         `json:"domain"`
	Level               contracts.PrivilegeLevel `json:"level"`
	PolicyRevision      string                   `json:"policy_revision"`
	BreakerTripped      bool                     `json:"breaker_tripped"`
	ConsecutiveFailures int                      `json:"consecutive_failures"`
	LastError           string                   `json:"last_error"`
	UpdatedAt           time.Time                `json:"updated_at"`
	UpdatedBy           string                   `json:"updated_by"`
}

type CapabilityTelemetry struct {
	PollCount       int64     `json:"poll_count"`
	OwnerActions    int64     `json:"owner_actions"`
	Approvals       int64     `json:"approvals"`
	Rejections      int64     `json:"rejections"`
	Failures        int64     `json:"failures"`
	UnknownOutcomes int64     `json:"unknown_outcomes"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type CapabilityStatus struct {
	CapabilityPrivilege
	Telemetry CapabilityTelemetry `json:"telemetry"`
}

type HygieneRecommendation struct {
	Account string `json:"account"`
	Action  string `json:"action"`
	Reason  string `json:"reason"`
}

// Only these outcome codes may be stored. Provider errors can contain credentials.
type CapabilityOutcome string

const (
	OutcomeSuccess   CapabilityOutcome = "success"
	OutcomeFailure   CapabilityOutcome = "failure"
	OutcomeUnknown   CapabilityOutcome = "unknown"
	OutcomeOwnerUndo CapabilityOutcome = "owner_undo"
)

const (
	defaultCalendarAccount = "default"
	defaultCalendarAction  = "calendar.read"
)

type PrivilegeStore interface {
	GetPrivilege(context.Context, string, string) (CapabilityPrivilege, error)
	SetPrivilege(context.Context, string, string, contracts.Domain, contracts.PrivilegeLevel, string) (CapabilityPrivilege, error)
	ListCapabilities(context.Context) ([]CapabilityStatus, error)
	RecordPoll(context.Context, string, string) error
	RecordOwnerAction(context.Context, string, string) error
	RecordApprovalDecision(context.Context, string, string, bool) error
	RecordOutcome(context.Context, string, string, CapabilityOutcome) error
	EvaluateHygieneRecommendations(context.Context, time.Time) ([]HygieneRecommendation, error)
}

var (
	_ PrivilegeStore = (*MemoryStore)(nil)
	_ PrivilegeStore = (*SQLStore)(nil)
)

func validCapabilityKey(account, action string) bool {
	return capabilityID.MatchString(account) && capabilityID.MatchString(action)
}

func personalCapability(account, action string) bool {
	return account == defaultCalendarAccount && action == defaultCalendarAction ||
		account == reminderAccount && action == reminderAction
}

func disabledPrivilege(account, action string) CapabilityPrivilege {
	domain := contracts.DomainOps
	if personalCapability(account, action) {
		domain = contracts.DomainPersonal
	}
	return CapabilityPrivilege{
		Account: account, Action: action, Domain: domain,
		Level: contracts.PrivilegeL0, PolicyRevision: "0", UpdatedBy: "system",
	}
}

func (p *CapabilityPrivilege) bumpRevision(now time.Time, actor string) error {
	revision, err := strconv.ParseInt(p.PolicyRevision, 10, 64)
	if err != nil || revision < 0 || revision == 1<<63-1 {
		return ErrPrivilegeStore
	}
	p.PolicyRevision = strconv.FormatInt(revision+1, 10)
	p.UpdatedAt, p.UpdatedBy = now, actor
	return nil
}

type capabilityMutation func(*CapabilityStatus, time.Time) error

func setPrivilege(domain contracts.Domain, level contracts.PrivilegeLevel, actor string) capabilityMutation {
	return func(status *CapabilityStatus, now time.Time) error {
		if actor != "owner" {
			return ErrPrivilegeOwnerRequired
		}
		p := &status.CapabilityPrivilege
		// Telemetry can exist before the first owner grant. Once bound, the
		// domain must never change under an existing account/action key.
		bound := p.PolicyRevision != "0" || personalCapability(p.Account, p.Action) ||
			p.Account == "dagu" && strings.HasPrefix(p.Action, "routine:")
		if domain != contracts.DomainOps && domain != contracts.DomainPersonal || bound && p.Domain != domain {
			return ErrInvalidPrivilege
		}
		switch level {
		case contracts.PrivilegeL0, contracts.PrivilegeL1, contracts.PrivilegeL2, contracts.PrivilegeL3:
		default:
			return ErrInvalidPrivilege
		}
		p.Domain, p.Level = domain, level
		p.BreakerTripped, p.ConsecutiveFailures, p.LastError = false, 0, ""
		return p.bumpRevision(now, actor)
	}
}

func recordPoll(status *CapabilityStatus, now time.Time) error {
	status.Telemetry.PollCount++
	status.Telemetry.UpdatedAt = now
	return nil
}

func recordOwnerAction(status *CapabilityStatus, now time.Time) error {
	status.Telemetry.OwnerActions++
	status.Telemetry.UpdatedAt = now
	return nil
}

func recordApprovalDecision(approved bool) capabilityMutation {
	return func(status *CapabilityStatus, now time.Time) error {
		if approved {
			status.Telemetry.Approvals++
		} else {
			status.Telemetry.Rejections++
		}
		status.Telemetry.UpdatedAt = now
		return nil
	}
}

func recordOutcome(outcome CapabilityOutcome) capabilityMutation {
	return func(status *CapabilityStatus, now time.Time) error {
		p := &status.CapabilityPrivilege
		t := &status.Telemetry
		switch outcome {
		case OutcomeSuccess:
			p.ConsecutiveFailures, p.LastError = 0, ""
		case OutcomeFailure, OutcomeUnknown:
			// Uncertain delivery is unsafe for automation. Keep a separate
			// counter so the owner can distinguish it from a known failure.
			if outcome == OutcomeUnknown {
				t.UnknownOutcomes++
			} else {
				t.Failures++
			}
			p.ConsecutiveFailures++
			p.LastError = string(outcome)
		case OutcomeOwnerUndo:
			t.OwnerActions++
			p.LastError = string(outcome)
		default:
			return ErrInvalidPrivilege
		}
		t.UpdatedAt = now
		if p.Level == contracts.PrivilegeL3 && (outcome == OutcomeOwnerUndo || p.ConsecutiveFailures >= 3) {
			p.Level, p.BreakerTripped = contracts.PrivilegeL2, true
			return p.bumpRevision(now, "breaker")
		}
		return nil
	}
}

// The weekly review uses cumulative counters. Reading recommendations never
// resets telemetry, writes policy, or schedules a change.
func hygieneRecommendations(ctx context.Context, store PrivilegeStore, now time.Time) ([]HygieneRecommendation, error) {
	statuses, err := store.ListCapabilities(ctx)
	if err != nil {
		return nil, err
	}
	return evaluateHygieneRecommendations(statuses, now), nil
}

func evaluateHygieneRecommendations(statuses []CapabilityStatus, now time.Time) []HygieneRecommendation {
	result := make([]HygieneRecommendation, 0)
	for _, status := range statuses {
		add := func(reason string) {
			result = append(result, HygieneRecommendation{Account: status.Account, Action: status.Action, Reason: reason})
		}
		t := status.Telemetry
		if t.PollCount >= 7 && t.OwnerActions == 0 {
			add("polling_without_actions")
		}
		if t.Rejections >= 3 && t.Rejections >= t.Approvals {
			add("high_rejections")
		}
		if t.Failures+t.UnknownOutcomes >= 3 {
			add("high_failures")
		}
		if status.Level == contracts.PrivilegeL0 && !status.UpdatedAt.IsZero() && now.Sub(status.UpdatedAt) > 30*24*time.Hour {
			add("disabled_over_30_days")
		}
	}
	return result
}
