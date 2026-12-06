package dreaming

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// RuleConsolidator is a deterministic, zero-network Consolidator suitable for offline runs,
// local fallback, and reproducible end-to-end tests.
type RuleConsolidator struct{}

// NewRuleConsolidator returns a deterministic rule-based Consolidator.
func NewRuleConsolidator() *RuleConsolidator {
	return &RuleConsolidator{}
}

// Consolidate executes conflict resolution, temporal normalization, deduplication, stale
// retirement, and tiered proposal generation deterministically.
func (c *RuleConsolidator) Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	if err := ctx.Err(); err != nil {
		return ConsolidationPlan{}, err
	}

	now := input.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var plan ConsolidationPlan
	propSeq := 0
	nextPropID := func() string {
		propSeq++
		return fmt.Sprintf("prop-%s-%03d", input.DreamRunID, propSeq)
	}

	// 1. Retire stale entries past valid_until.
	for _, exp := range input.ExpiredEntries {
		if exp.Source == contracts.MemorySourceHumanEdit {
			plan.Proposals = append(plan.Proposals, contracts.ImprovementProposal{
				ID:          nextPropID(),
				DreamRunID:  input.DreamRunID,
				Tier:        contracts.TierHumanApproval,
				Target:      "memory:" + exp.ID,
				Description: fmt.Sprintf("Expired human_edit memory %q requires human confirmation before retirement", exp.ID),
				Diff:        fmt.Sprintf("- [expired] %s", exp.Statement),
				Evidence:    append([]string(nil), exp.EvidenceRefs...),
				Applied:     false,
				CreatedAt:   now,
			})
			continue
		}
		plan.Mutations = append(plan.Mutations, EntryMutation{
			Action:        "retract",
			TargetID:      exp.ID,
			RetractReason: "expired_valid_until",
		})
	}

	// Index active entries for conflict and deduplication detection.
	activeByID := make(map[string]contracts.MemoryEntry, len(input.ActiveEntries))
	for _, e := range input.ActiveEntries {
		activeByID[e.ID] = e
	}

	type dedupGroup struct {
		scope        string
		kind         contracts.MemoryKind
		statement    string
		evidenceRefs []string
		supersedesID string
		topic        string
		latestAt     time.Time
		isCorrection bool
	}

	groups := make(map[string]*dedupGroup)
	var groupOrder []string

	// Sort signals chronologically so later signals take precedence cleanly.
	sortedSignals := make([]EpisodicEvent, len(input.Signals))
	copy(sortedSignals, input.Signals)
	sort.Slice(sortedSignals, func(i, j int) bool {
		if !sortedSignals[i].EmittedAt.Equal(sortedSignals[j].EmittedAt) {
			return sortedSignals[i].EmittedAt.Before(sortedSignals[j].EmittedAt)
		}
		return sortedSignals[i].ID < sortedSignals[j].ID
	})

	for _, sig := range sortedSignals {
		scope := strings.TrimSpace(sig.Scope)
		if scope == "" {
			scope = "general"
		}
		text := strings.TrimSpace(sig.Text)
		if text == "" {
			continue
		}
		anchor := sig.EmittedAt
		if anchor.IsZero() {
			anchor = now
		}
		normalizedText := NormalizeTemporalReferences(text, anchor)

		// Route policy requests and heuristic notes to explicit ImprovementProposals.
		target := ""
		if sig.Metadata != nil {
			target = sig.Metadata["proposal_target"]
		}
		if sig.Kind == SignalWorkingMemoryCandidate {
			// A model-generated candidate is evidence only. Route governance
			// language to review even without proposal metadata.
			candidateTarget := strings.ReplaceAll(strings.Join(strings.Fields(strings.ToLower(normalizedText)), "_"), "-", "_")
			switch ClassifyTier(candidateTarget, contracts.TierAutoApply) {
			case contracts.TierHumanApproval:
				target = inferPolicyTarget(normalizedText)
			case contracts.TierShadowMeasured:
				target = "triage_hint"
			}
		}
		if sig.Kind == SignalPolicyRequest || IsRestrictedTierCTarget(target) {
			if target == "" {
				target = inferPolicyTarget(normalizedText)
			}
			plan.Proposals = append(plan.Proposals, contracts.ImprovementProposal{
				ID:          nextPropID(),
				DreamRunID:  input.DreamRunID,
				Tier:        contracts.TierHumanApproval,
				Target:      target,
				Description: normalizedText,
				Diff:        fmt.Sprintf("+ policy_change(%s): %s", target, normalizedText),
				Evidence:    []string{sig.ID},
				Applied:     false, // HARD INVARIANT: Tier C is never auto-applied.
				CreatedAt:   now,
			})
			continue
		}
		if sig.Kind == SignalHeuristicNote || (target != "" && ClassifyTier(target, "") == contracts.TierShadowMeasured) {
			if target == "" {
				target = "triage_hint"
			}
			plan.Proposals = append(plan.Proposals, contracts.ImprovementProposal{
				ID:          nextPropID(),
				DreamRunID:  input.DreamRunID,
				Tier:        contracts.TierShadowMeasured,
				Target:      target,
				Description: normalizedText,
				Diff:        fmt.Sprintf("+ heuristic(%s): %s", target, normalizedText),
				Evidence:    []string{sig.ID},
				Applied:     false,
				CreatedAt:   now,
			})
			continue
		}

		memKind := sig.MemKind
		if memKind == "" {
			memKind = inferMemoryKind(sig.Kind)
		}
		canonKey := fmt.Sprintf("%s|%s|%s", scope, memKind, canonicalStatement(normalizedText))
		g, exists := groups[canonKey]
		if !exists {
			g = &dedupGroup{
				scope:     scope,
				kind:      memKind,
				statement: normalizedText,
				latestAt:  anchor,
			}
			groups[canonKey] = g
			groupOrder = append(groupOrder, canonKey)
		}
		g.evidenceRefs = appendUnique(g.evidenceRefs, sig.ID)
		if sig.Metadata != nil {
			if ref := strings.TrimSpace(sig.Metadata["evidence_ref"]); ref != "" {
				g.evidenceRefs = appendUnique(g.evidenceRefs, ref)
			}
			if sid := strings.TrimSpace(sig.Metadata["supersedes_id"]); sid != "" {
				g.supersedesID = sid
			}
			if topic := strings.TrimSpace(sig.Metadata["topic"]); topic != "" {
				g.topic = topic
			}
		}
		if anchor.After(g.latestAt) {
			g.latestAt = anchor
		}
		if sig.Kind == SignalUserCorrection || sig.Kind == SignalHumanOverride {
			g.isCorrection = true
		}
	}

	// Track which active entries have already been superseded in this run to avoid double-superseding.
	supersededIDs := make(map[string]bool)

	for _, key := range groupOrder {
		g := groups[key]
		slices.Sort(g.evidenceRefs)

		// Check exact canonical duplicate against existing active entries.
		if existing, matched := findCanonicalDuplicate(input.ActiveEntries, g.scope, g.kind, g.statement); matched {
			// Merge evidence refs onto existing entry (unless existing is human_edit and statement differs).
			mergedRefs := unionSlices(existing.EvidenceRefs, g.evidenceRefs)
			if slices.Equal(existing.EvidenceRefs, mergedRefs) {
				continue
			}
			if existing.Source == contracts.MemorySourceHumanEdit {
				// Do not overwrite human_edit entry from machine dreaming.
				continue
			}
			updated := existing
			updated.EvidenceRefs = mergedRefs
			updated.Source = contracts.MemorySourceDream
			updated.DreamRunID = input.DreamRunID
			updated.UpdatedAt = now
			plan.Mutations = append(plan.Mutations, EntryMutation{
				Action:   "upsert",
				TargetID: existing.ID,
				Entry:    updated,
			})
			continue
		}

		// Check for conflict/contradiction with an existing active entry.
		conflict, hasConflict := findConflictingEntry(input.ActiveEntries, activeByID, g.scope, g.kind, g.statement, g.supersedesID, g.topic, g.isCorrection)
		if hasConflict && !supersededIDs[conflict.ID] {
			if conflict.Source == contracts.MemorySourceHumanEdit {
				// Hard invariant: never silently override an authoritative human_edit.
				plan.Proposals = append(plan.Proposals, contracts.ImprovementProposal{
					ID:          nextPropID(),
					DreamRunID:  input.DreamRunID,
					Tier:        contracts.TierHumanApproval,
					Target:      "memory:" + conflict.ID,
					Description: fmt.Sprintf("Conflicting signal against human_edit entry %q requires explicit approval", conflict.ID),
					Diff:        fmt.Sprintf("- %s\n+ %s", conflict.Statement, g.statement),
					Evidence:    append([]string(nil), g.evidenceRefs...),
					Applied:     false,
					CreatedAt:   now,
				})
				continue
			}

			supersededIDs[conflict.ID] = true
			replacement := contracts.MemoryEntry{
				Kind:         g.kind,
				Scope:        g.scope,
				Statement:    g.statement,
				EvidenceRefs: append([]string(nil), g.evidenceRefs...),
				Source:       contracts.MemorySourceDream,
				Status:       contracts.MemoryActive,
				DreamRunID:   input.DreamRunID,
				CreatedAt:    now,
				UpdatedAt:    now,
				Revision:     1,
			}
			plan.Mutations = append(plan.Mutations, EntryMutation{
				Action:   "supersede",
				TargetID: conflict.ID,
				Entry:    replacement,
			})
			continue
		}

		// Otherwise emit a clean new consolidated entry.
		entry := contracts.MemoryEntry{
			Kind:         g.kind,
			Scope:        g.scope,
			Statement:    g.statement,
			EvidenceRefs: append([]string(nil), g.evidenceRefs...),
			Source:       contracts.MemorySourceDream,
			Status:       contracts.MemoryActive,
			DreamRunID:   input.DreamRunID,
			CreatedAt:    now,
			UpdatedAt:    now,
			Revision:     1,
		}
		plan.Mutations = append(plan.Mutations, EntryMutation{
			Action: "upsert",
			Entry:  entry,
		})
	}

	// Emit a Tier A audit summary proposal whenever factual/memory auto-applies are planned.
	if len(plan.Mutations) > 0 {
		var allEv []string
		for _, m := range plan.Mutations {
			allEv = append(allEv, m.Entry.EvidenceRefs...)
		}
		allEv = unionSlices(allEv, nil)
		plan.Proposals = append(plan.Proposals, contracts.ImprovementProposal{
			ID:          nextPropID(),
			DreamRunID:  input.DreamRunID,
			Tier:        contracts.TierAutoApply,
			Target:      "memory_consolidation",
			Description: fmt.Sprintf("Auto-applied %d Tier A memory consolidation mutations", len(plan.Mutations)),
			Diff:        fmt.Sprintf("mutations=%d", len(plan.Mutations)),
			Evidence:    allEv,
			Applied:     true,
			CreatedAt:   now,
		})
	}

	return plan, nil
}

func inferMemoryKind(sk EpisodicSignalKind) contracts.MemoryKind {
	switch sk {
	case SignalUserCorrection, SignalHumanOverride:
		return contracts.MemoryPreference
	case SignalTaskOutcome:
		return contracts.MemoryLesson
	default:
		return contracts.MemoryFact
	}
}

func inferPolicyTarget(text string) string {
	lower := strings.ToLower(text)
	switch {
	case strings.Contains(lower, "external") || strings.Contains(lower, "email") || strings.Contains(lower, "git push"):
		return "external_write"
	case strings.Contains(lower, "cloud") || strings.Contains(lower, "local_only") || strings.Contains(lower, "data"):
		return "data_policy"
	default:
		return "permissions"
	}
}

func canonicalStatement(s string) string {
	lower := strings.ToLower(strings.TrimSpace(s))
	lower = strings.TrimRight(lower, ".!?;:")
	return strings.Join(strings.Fields(lower), " ")
}

func extractSubjectKey(stmt string) string {
	lower := canonicalStatement(stmt)
	separators := []string{" is ", " are ", " uses ", " use ", " prefers ", " prefer ", " runs on ", " defaults to ", ": ", " = "}
	for _, sep := range separators {
		if idx := strings.Index(lower, sep); idx > 0 {
			subj := strings.TrimSpace(lower[:idx])
			if len(subj) >= 3 {
				return subj
			}
		}
	}
	return ""
}

func findCanonicalDuplicate(active []contracts.MemoryEntry, scope string, kind contracts.MemoryKind, stmt string) (contracts.MemoryEntry, bool) {
	want := canonicalStatement(stmt)
	for _, e := range active {
		if e.Status != contracts.MemoryActive {
			continue
		}
		if e.Scope == scope && e.Kind == kind && canonicalStatement(e.Statement) == want {
			return e, true
		}
	}
	return contracts.MemoryEntry{}, false
}

func findConflictingEntry(
	active []contracts.MemoryEntry,
	activeByID map[string]contracts.MemoryEntry,
	scope string,
	kind contracts.MemoryKind,
	stmt string,
	supersedesID string,
	topic string,
	isCorrection bool,
) (contracts.MemoryEntry, bool) {
	if supersedesID != "" {
		if existing, ok := activeByID[supersedesID]; ok && existing.Status == contracts.MemoryActive && existing.Scope == scope {
			return existing, true
		}
	}

	newSubj := extractSubjectKey(stmt)
	topicLower := strings.ToLower(strings.TrimSpace(topic))
	stmtLower := strings.ToLower(stmt)

	for _, e := range active {
		if e.Status != contracts.MemoryActive || e.Scope != scope {
			continue
		}
		if topicLower != "" && strings.Contains(strings.ToLower(e.Statement), topicLower) {
			return e, true
		}
		if newSubj != "" {
			if oldSubj := extractSubjectKey(e.Statement); oldSubj != "" && oldSubj == newSubj {
				return e, true
			}
		}
		if isCorrection && e.Kind == kind && hasSignificantOverlap(e.Statement, stmtLower) {
			return e, true
		}
	}
	return contracts.MemoryEntry{}, false
}

func hasSignificantOverlap(a, b string) bool {
	stop := map[string]bool{
		"the": true, "a": true, "an": true, "is": true, "are": true, "to": true, "for": true,
		"in": true, "on": true, "of": true, "and": true, "or": true, "with": true, "use": true,
		"prefer": true, "always": true, "never": true, "not": true, "now": true,
	}
	toks := func(s string) map[string]bool {
		m := make(map[string]bool)
		cleaned := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == ' ' || r == '-' || r == '_' {
				return r
			}
			return ' '
		}, strings.ToLower(s))
		for _, w := range strings.Fields(cleaned) {
			if len(w) >= 3 && !stop[w] {
				m[w] = true
			}
		}
		return m
	}
	ta := toks(a)
	tb := toks(b)
	if len(ta) == 0 || len(tb) == 0 {
		return false
	}
	shared := 0
	for w := range ta {
		if tb[w] {
			shared++
		}
	}
	minLen := len(ta)
	if len(tb) < minLen {
		minLen = len(tb)
	}
	return shared >= 2 && float64(shared)/float64(minLen) >= 0.5
}

func appendUnique(dst []string, val string) []string {
	val = strings.TrimSpace(val)
	if val == "" {
		return dst
	}
	for _, existing := range dst {
		if existing == val {
			return dst
		}
	}
	return append(dst, val)
}

func unionSlices(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range append(append([]string(nil), a...), b...) {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}
