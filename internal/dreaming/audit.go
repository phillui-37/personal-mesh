package dreaming

import (
	"errors"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	DefaultFailureStreakThreshold = 2
)

// ErrWikiBloatLimitExceeded is returned when a consolidation plan would push active wiki
// statements beyond the configured MaxActiveWikiBytes budget without pruning ("map bigger than the empire").
var ErrWikiBloatLimitExceeded = errors.New("dreaming: active wiki bloat limit exceeded without pruning")

// BrokenWikiLink describes a cross-entry or cross-scope link whose target is missing or inactive.
type BrokenWikiLink struct {
	SourceEntryID string `json:"source_entry_id"`
	SourceScope   string `json:"source_scope"`
	Target        string `json:"target"`
	Kind          string `json:"kind"` // "wikilink" | "scope_link"
}

// WikiAudit summarizes wiki health, trigger reason, and broken cross-links observed during a dream run.
type WikiAudit struct {
	TriggerReason    string           `json:"trigger_reason,omitempty"`
	ActiveEntries    int              `json:"active_entries"`
	TotalActiveBytes int              `json:"total_active_bytes"`
	BrokenLinks      []BrokenWikiLink `json:"broken_links,omitempty"`
}

var (
	wikiBracketLinkRe = regexp.MustCompile(`\[\[([A-Za-z0-9][A-Za-z0-9._:/-]{0,127})\]\]`)
	scopeMDLinkRe     = regexp.MustCompile(`\]\(scopes/([A-Za-z0-9][A-Za-z0-9._-]{0,63})\.md\)`)
)

// AuditWikiLinks scans active memory statements for [[scope]] / [[scope/id]] and
// [label](scopes/<scope>.md) links and reports every link whose target does not exist
// among currently active scopes or entry IDs.
func AuditWikiLinks(active []contracts.MemoryEntry) []BrokenWikiLink {
	activeScopes := make(map[string]struct{}, len(active))
	activeIDs := make(map[string]struct{}, len(active))
	activeScopeID := make(map[string]struct{}, len(active))

	for _, e := range active {
		sc := strings.ToLower(strings.TrimSpace(e.Scope))
		id := strings.ToLower(strings.TrimSpace(e.ID))
		if sc != "" {
			activeScopes[sc] = struct{}{}
		}
		if id != "" {
			activeIDs[id] = struct{}{}
		}
		if sc != "" && id != "" {
			activeScopeID[sc+"/"+id] = struct{}{}
		}
	}

	var broken []BrokenWikiLink
	seen := make(map[string]struct{})
	addBroken := func(srcID, srcScope, target, kind string) {
		key := srcID + "|" + target + "|" + kind
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		broken = append(broken, BrokenWikiLink{
			SourceEntryID: srcID,
			SourceScope:   srcScope,
			Target:        target,
			Kind:          kind,
		})
	}

	for _, e := range active {
		stmt := e.Statement
		for _, m := range wikiBracketLinkRe.FindAllStringSubmatch(stmt, -1) {
			if len(m) < 2 {
				continue
			}
			rawTarget := strings.TrimSpace(m[1])
			norm := strings.ToLower(rawTarget)
			if _, ok := activeScopes[norm]; ok {
				continue
			}
			if _, ok := activeIDs[norm]; ok {
				continue
			}
			if _, ok := activeScopeID[norm]; ok {
				continue
			}
			addBroken(e.ID, e.Scope, rawTarget, "wikilink")
		}
		for _, m := range scopeMDLinkRe.FindAllStringSubmatch(stmt, -1) {
			if len(m) < 2 {
				continue
			}
			rawScope := strings.TrimSpace(m[1])
			if _, ok := activeScopes[strings.ToLower(rawScope)]; ok {
				continue
			}
			addBroken(e.ID, e.Scope, "scopes/"+rawScope+".md", "scope_link")
		}
	}

	sort.Slice(broken, func(i, j int) bool {
		if broken[i].SourceScope != broken[j].SourceScope {
			return broken[i].SourceScope < broken[j].SourceScope
		}
		if broken[i].SourceEntryID != broken[j].SourceEntryID {
			return broken[i].SourceEntryID < broken[j].SourceEntryID
		}
		return broken[i].Target < broken[j].Target
	})
	return broken
}

// ComputeActiveWikiBytes returns the total statement byte footprint across active entries.
func ComputeActiveWikiBytes(active []contracts.MemoryEntry) int {
	total := 0
	for _, e := range active {
		total += len(strings.TrimSpace(e.Statement))
	}
	return total
}

// ProjectActiveWikiBytes estimates the post-plan active wiki statement footprint before applying mutations.
func ProjectActiveWikiBytes(active []contracts.MemoryEntry, mutations []EntryMutation) int {
	byID := make(map[string]int, len(active))
	for _, e := range active {
		byID[e.ID] = len(strings.TrimSpace(e.Statement))
	}
	anonAdded := 0
	for _, m := range mutations {
		switch m.Action {
		case "upsert":
			size := len(strings.TrimSpace(m.Entry.Statement))
			if id := strings.TrimSpace(m.Entry.ID); id != "" {
				byID[id] = size
			} else {
				anonAdded += size
			}
		case "supersede":
			delete(byID, strings.TrimSpace(m.TargetID))
			size := len(strings.TrimSpace(m.Entry.Statement))
			if id := strings.TrimSpace(m.Entry.ID); id != "" {
				byID[id] = size
			} else {
				anonAdded += size
			}
		case "retract":
			delete(byID, strings.TrimSpace(m.TargetID))
		}
	}
	total := anonAdded
	for _, sz := range byID {
		total += sz
	}
	return total
}

// EvaluateDreamTrigger determines whether a Dreaming cycle should execute now and why.
// Returns (shouldRun, reason). High-signal corrections, repeated failures, volatile scopes,
// and expired entries trigger consolidation without waiting for 24h or 5 generic signals.
func EvaluateDreamTrigger(force bool, watermark, now time.Time, signals []EpisodicEvent, expired []contracts.MemoryEntry, cfg EngineConfig) (bool, string) {
	if force {
		return true, "force"
	}
	if !watermark.IsZero() && now.Sub(watermark) >= cfg.MinInterval {
		return true, "interval"
	}
	if len(signals) >= cfg.MinSignals {
		return true, "volume"
	}
	failThreshold := cfg.FailureStreakThreshold
	if failThreshold <= 0 {
		failThreshold = DefaultFailureStreakThreshold
	}
	volatile := make([]string, 0, len(cfg.VolatileScopes))
	for _, sc := range cfg.VolatileScopes {
		if norm := strings.ToLower(strings.TrimSpace(sc)); norm != "" {
			volatile = append(volatile, norm)
		}
	}
	failures := 0
	for _, sig := range signals {
		if sig.Kind == SignalUserCorrection || sig.Kind == SignalHumanOverride {
			return true, "correction"
		}
		if len(volatile) > 0 && slices.Contains(volatile, strings.ToLower(strings.TrimSpace(sig.Scope))) {
			return true, "volatile_scope"
		}
		if sig.Kind == SignalTaskOutcome && isFailureOutcomeText(sig.Text) {
			failures++
			if failures >= failThreshold {
				return true, "failure_streak"
			}
		}
	}
	if len(expired) > 0 {
		return true, "expired"
	}
	return false, "skipped"
}

func isFailureOutcomeText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	return strings.Contains(lower, "failed") ||
		strings.Contains(lower, "failure") ||
		strings.Contains(lower, "error") ||
		strings.Contains(lower, "timed out") ||
		strings.Contains(lower, "timeout")
}
