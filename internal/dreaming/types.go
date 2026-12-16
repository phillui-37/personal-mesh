package dreaming

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	// ErrTierCAutoApplyRefused is returned whenever dreaming attempts to auto-apply a Tier C
	// high-risk proposal (permissions, data_policy, external_write, etc.).
	ErrTierCAutoApplyRefused = errors.New("hard invariant violated: tier_c proposals must never be auto-applied during dreaming")
	// ErrInvalidMutation is returned when a consolidator emits a malformed mutation.
	ErrInvalidMutation = errors.New("invalid consolidation mutation")
)

// EpisodicSignalKind categorizes high-signal episodic inputs consumed read-only during dreaming.
type EpisodicSignalKind string

const (
	SignalUserCorrection EpisodicSignalKind = "user_correction"
	SignalTaskOutcome    EpisodicSignalKind = "task_outcome"
	SignalClarification  EpisodicSignalKind = "clarification"
	SignalHumanOverride  EpisodicSignalKind = "human_override"
	SignalPolicyRequest  EpisodicSignalKind = "policy_request"
	SignalHeuristicNote  EpisodicSignalKind = "heuristic_note"
)

// EpisodicEvent represents one read-only episodic delta since the last dream watermark.
type EpisodicEvent struct {
	ID        string               `json:"id"`
	Kind      EpisodicSignalKind   `json:"kind"`
	Scope     string               `json:"scope"`
	MemKind   contracts.MemoryKind `json:"mem_kind,omitempty"`
	Text      string               `json:"text"`
	EmittedAt time.Time            `json:"emitted_at"`
	Metadata  map[string]string    `json:"metadata,omitempty"`
}

// EpisodicSource provides strictly read-only access to episodic deltas since watermark.
// Dreaming workers never hold write access to episodic logs or external tools.
type EpisodicSource interface {
	ListSignalsSince(ctx context.Context, since time.Time) ([]EpisodicEvent, error)
}

// BoundedEpisodicSource accepts a common inclusive upper bound for a run's
// reads, including when the source combines independently changing streams.
type BoundedEpisodicSource interface {
	EpisodicSource
	ListSignalsThrough(ctx context.Context, since, through time.Time) ([]EpisodicEvent, error)
}

// StaticEpisodicSource is a thread-safe in-memory read-only EpisodicSource for tests and offline CLI runs.
type StaticEpisodicSource struct {
	mu     sync.RWMutex
	events []EpisodicEvent
}

// NewStaticEpisodicSource constructs an EpisodicSource preloaded with events.
func NewStaticEpisodicSource(events ...EpisodicEvent) *StaticEpisodicSource {
	cp := make([]EpisodicEvent, len(events))
	copy(cp, events)
	return &StaticEpisodicSource{events: cp}
}

// ListSignalsSince returns events emitted strictly after since (or all events if since is zero).
func (s *StaticEpisodicSource) ListSignalsSince(ctx context.Context, since time.Time) ([]EpisodicEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []EpisodicEvent
	for _, ev := range s.events {
		if since.IsZero() || ev.EmittedAt.After(since) {
			cp := ev
			if ev.Metadata != nil {
				cp.Metadata = make(map[string]string, len(ev.Metadata))
				for k, v := range ev.Metadata {
					cp.Metadata[k] = v
				}
			}
			out = append(out, cp)
		}
	}
	return out, nil
}

// ConsolidationInput is the bounded context passed to a Consolidator during Phase 3.
type ConsolidationInput struct {
	DreamRunID     string                  `json:"dream_run_id"`
	IndexSummary   string                  `json:"index_summary"`
	ActiveEntries  []contracts.MemoryEntry `json:"active_entries"`
	Signals        []EpisodicEvent         `json:"signals"`
	ExpiredEntries []contracts.MemoryEntry `json:"expired_entries"`
	BrokenLinks    []BrokenWikiLink        `json:"broken_links,omitempty"`
	Now            time.Time               `json:"now"`
}

// EntryMutation describes one structured memory change planned during consolidation.
type EntryMutation struct {
	Action        string                `json:"action"` // "upsert" | "supersede" | "retract"
	TargetID      string                `json:"target_id,omitempty"`
	Entry         contracts.MemoryEntry `json:"entry,omitempty"`
	RetractReason string                `json:"retract_reason,omitempty"`
}

// ConsolidationPlan holds the structured mutations and governance-tiered improvement proposals
// generated during Phase 3.
type ConsolidationPlan struct {
	Mutations []EntryMutation                 `json:"mutations"`
	Proposals []contracts.ImprovementProposal `json:"proposals"`
}

// Consolidator transforms episodic signals and active memory into a structured ConsolidationPlan.
type Consolidator interface {
	Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error)
}

var restrictedTierCTargets = []string{
	"permissions",
	"permission",
	"data_policy",
	"external_write",
	"local_only",
	"cloud_fallback",
	"auto_approve",
	"approval_policy",
	"secrets",
}

var tierBTargets = []string{
	"role_card",
	"triage_hint",
	"routing_heuristic",
	"notification_rule",
	"playbook",
	"heuristic",
}

// IsRestrictedTierCTarget reports whether target touches high-risk governance domains that
// must always require explicit human approval.
func IsRestrictedTierCTarget(target string) bool {
	lower := strings.ToLower(strings.TrimSpace(target))
	for _, kw := range restrictedTierCTargets {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

// ClassifyTier determines the governance tier for a proposal target, always escalating
// restricted high-risk targets to TierHumanApproval.
func ClassifyTier(target string, suggested contracts.ImprovementTier) contracts.ImprovementTier {
	if IsRestrictedTierCTarget(target) {
		return contracts.TierHumanApproval
	}
	if suggested == contracts.TierHumanApproval {
		return contracts.TierHumanApproval
	}
	lower := strings.ToLower(strings.TrimSpace(target))
	for _, kw := range tierBTargets {
		if strings.Contains(lower, kw) {
			return contracts.TierShadowMeasured
		}
	}
	switch suggested {
	case contracts.TierAutoApply, contracts.TierShadowMeasured, contracts.TierHumanApproval:
		return suggested
	default:
		return contracts.TierShadowMeasured
	}
}

// ValidateProposal enforces self-improvement governance invariants on a proposal.
func ValidateProposal(p contracts.ImprovementProposal) error {
	effectiveTier := ClassifyTier(p.Target, p.Tier)
	if effectiveTier == contracts.TierHumanApproval && p.Applied {
		return fmt.Errorf("%w: proposal %q targeting %q", ErrTierCAutoApplyRefused, p.ID, p.Target)
	}
	if p.Tier == contracts.TierHumanApproval && p.Applied {
		return fmt.Errorf("%w: proposal %q", ErrTierCAutoApplyRefused, p.ID)
	}
	if effectiveTier == contracts.TierShadowMeasured && p.Applied {
		return fmt.Errorf("tier_b proposal %q targeting %q cannot be auto-applied without shadow measurement", p.ID, p.Target)
	}
	return nil
}
