package dreaming

import (
	"context"
	"slices"
	"strings"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	SignalWorkingMemoryCandidate EpisodicSignalKind = "working_memory_candidate"
	WorkingMemoryScopePrefix                        = "working-conversation"
)

func IsWorkingMemoryScope(scope string) bool {
	return strings.HasPrefix(scope, WorkingMemoryScopePrefix+"-")
}

func IsWorkingMemoryEvidence(id string) bool {
	return strings.HasPrefix(id, "working-memory-")
}

// consolidate keeps conversation-scoped evidence and entries out of the general
// model context. The rule consolidator preserves scopes and evidence references.
func (e *Engine) consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	public := input
	var private ConsolidationInput
	private.Now = input.Now
	private.DreamRunID = input.DreamRunID + "-working"
	private.Signals = filterPrivateSignals(input.Signals)
	private.ActiveEntries = filterPrivateEntries(input.ActiveEntries)
	private.ExpiredEntries = filterPrivateEntries(input.ExpiredEntries)
	public.Signals = slices.DeleteFunc(slices.Clone(input.Signals), func(event EpisodicEvent) bool {
		return IsWorkingMemoryScope(event.Scope) || event.Kind == SignalWorkingMemoryCandidate
	})
	public.ActiveEntries = slices.DeleteFunc(slices.Clone(input.ActiveEntries), func(entry contracts.MemoryEntry) bool {
		return IsWorkingMemoryScope(entry.Scope)
	})
	public.ExpiredEntries = slices.DeleteFunc(slices.Clone(input.ExpiredEntries), func(entry contracts.MemoryEntry) bool {
		return IsWorkingMemoryScope(entry.Scope)
	})
	if strings.Contains(input.IndexSummary, WorkingMemoryScopePrefix+"-") {
		lines := strings.Split(input.IndexSummary, "\n")
		public.IndexSummary = strings.Join(slices.DeleteFunc(lines, func(line string) bool {
			return strings.Contains(line, "](scopes/"+WorkingMemoryScopePrefix+"-") ||
				strings.Contains(line, " **["+WorkingMemoryScopePrefix+"-")
		}), "\n")
	}

	hasPrivateWork := len(private.Signals)+len(private.ExpiredEntries) != 0
	var plan ConsolidationPlan
	if !hasPrivateWork || len(public.Signals)+len(public.ExpiredEntries) != 0 {
		var err error
		plan, err = e.consolidator.Consolidate(ctx, public)
		if err != nil {
			return ConsolidationPlan{}, err
		}
	}
	if !hasPrivateWork {
		return plan, nil
	}
	scoped, err := NewRuleConsolidator().Consolidate(ctx, private)
	if err != nil {
		return ConsolidationPlan{}, err
	}
	for i := range scoped.Proposals {
		// The dream request may originate in a different conversation.
		scoped.Proposals[i].Evidence = append(scoped.Proposals[i].Evidence, "working-memory-private")
	}
	plan.Mutations = append(plan.Mutations, scoped.Mutations...)
	plan.Proposals = append(plan.Proposals, scoped.Proposals...)
	return plan, nil
}

func filterPrivateSignals(events []EpisodicEvent) []EpisodicEvent {
	var scoped []EpisodicEvent
	for _, event := range events {
		if event.Kind == SignalWorkingMemoryCandidate && IsWorkingMemoryScope(event.Scope) {
			scoped = append(scoped, event)
		}
	}
	return scoped
}

func filterPrivateEntries(entries []contracts.MemoryEntry) []contracts.MemoryEntry {
	var scoped []contracts.MemoryEntry
	for _, entry := range entries {
		if IsWorkingMemoryScope(entry.Scope) {
			scoped = append(scoped, entry)
		}
	}
	return scoped
}
