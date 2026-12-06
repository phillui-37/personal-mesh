package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	// DefaultMaxIndexLines is the default strict line ceiling for materialized INDEX.md.
	DefaultMaxIndexLines = 200
)

var (
	// ErrNotFound is returned when a memory entry cannot be found.
	ErrNotFound = errors.New("memory entry not found")
	// ErrHumanEditProtected is returned when an automated write attempts to silently overwrite an active human_edit entry.
	ErrHumanEditProtected = errors.New("cannot silently overwrite authoritative human_edit memory entry")
	// ErrInvalidEntry is returned when a memory entry violates schema or scope invariants.
	ErrInvalidEntry = errors.New("invalid memory entry")
	// ErrSnapshotNotFound is returned when a rollback snapshot for a dream run does not exist.
	ErrSnapshotNotFound = errors.New("memory snapshot not found")
)

// QueryFilter controls scoped/filtered reads against a Store.
type QueryFilter struct {
	Scope          string
	Kind           contracts.MemoryKind
	Status         contracts.MemoryStatus
	Keyword        string
	IncludeExpired bool
	Now            time.Time
}

// Snapshot captures a restorable point-in-time copy of structured memory state keyed by DreamRunID.
type Snapshot struct {
	DreamRunID       string                  `json:"dream_run_id"`
	CreatedAt        time.Time               `json:"created_at"`
	Watermark        time.Time               `json:"watermark,omitempty"`
	SourceWatermarks map[string]time.Time    `json:"source_watermarks,omitempty"`
	Entries          []contracts.MemoryEntry `json:"entries"`
}

// SyncResult summarizes human edits imported from materialized Markdown files.
type SyncResult struct {
	UpdatedIDs     []string `json:"updated_ids,omitempty"`
	AddedIDs       []string `json:"added_ids,omitempty"`
	UnchangedCount int      `json:"unchanged_count"`
}

// Store is the pluggable persistence contract for curated semantic memory.
type Store interface {
	Upsert(ctx context.Context, entry contracts.MemoryEntry) (contracts.MemoryEntry, error)
	Get(ctx context.Context, id string) (contracts.MemoryEntry, error)
	Query(ctx context.Context, filter QueryFilter) ([]contracts.MemoryEntry, error)
	Supersede(ctx context.Context, oldID string, replacement contracts.MemoryEntry) (oldEntry contracts.MemoryEntry, newEntry contracts.MemoryEntry, err error)
	Retract(ctx context.Context, id string, reason string) (contracts.MemoryEntry, error)
	ListActive(ctx context.Context, now time.Time) ([]contracts.MemoryEntry, error)
	Snapshot(ctx context.Context, dreamRunID string) (Snapshot, error)
	RestoreSnapshot(ctx context.Context, dreamRunID string) (Snapshot, error)
}

func validateKind(k contracts.MemoryKind) error {
	switch k {
	case contracts.MemoryPreference, contracts.MemoryFact, contracts.MemoryProject, contracts.MemoryLesson:
		return nil
	default:
		return fmt.Errorf("%w: unsupported kind %q", ErrInvalidEntry, k)
	}
}

func validateStatus(s contracts.MemoryStatus) error {
	switch s {
	case contracts.MemoryActive, contracts.MemorySuperseded, contracts.MemoryRetracted:
		return nil
	default:
		return fmt.Errorf("%w: unsupported status %q", ErrInvalidEntry, s)
	}
}

func validateSource(s contracts.MemorySource) error {
	switch s {
	case contracts.MemorySourceAssistant, contracts.MemorySourceDream, contracts.MemorySourceHumanEdit:
		return nil
	default:
		return fmt.Errorf("%w: unsupported source %q", ErrInvalidEntry, s)
	}
}

// ValidateScope rejects empty scopes and any path-traversal or unsafe filename characters.
func ValidateScope(scope string) error {
	trimmed := strings.TrimSpace(scope)
	if trimmed == "" {
		return fmt.Errorf("%w: scope is required", ErrInvalidEntry)
	}
	if strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, `/\:*?"<>|`) {
		return fmt.Errorf("%w: invalid scope %q", ErrInvalidEntry, scope)
	}
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return fmt.Errorf("%w: invalid character %q in scope %q", ErrInvalidEntry, r, scope)
	}
	return nil
}

func normalizeEvidence(refs []string) []string {
	if len(refs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(refs))
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		r := strings.TrimSpace(ref)
		if r == "" {
			continue
		}
		if _, ok := seen[r]; ok {
			continue
		}
		seen[r] = struct{}{}
		out = append(out, r)
	}
	slices.Sort(out)
	return out
}

func unionEvidence(a, b []string) []string {
	combined := make([]string, 0, len(a)+len(b))
	combined = append(combined, a...)
	combined = append(combined, b...)
	return normalizeEvidence(combined)
}

func cloneEntry(e contracts.MemoryEntry) contracts.MemoryEntry {
	cp := e
	if e.EvidenceRefs != nil {
		cp.EvidenceRefs = append([]string(nil), e.EvidenceRefs...)
	}
	if e.ValidUntil != nil {
		t := *e.ValidUntil
		cp.ValidUntil = &t
	}
	return cp
}

func isExpired(e contracts.MemoryEntry, now time.Time) bool {
	if e.ValidUntil == nil || now.IsZero() {
		return false
	}
	return !e.ValidUntil.After(now)
}
