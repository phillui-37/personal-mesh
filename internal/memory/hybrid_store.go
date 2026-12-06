package memory

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	ErrDuplicateDreamRunID = errors.New("duplicate dream run id")
	ErrSnapshotExists      = errors.New("dream snapshot already exists")
)

type persistedState struct {
	SchemaVersion    int                             `json:"schema_version"`
	Watermark        time.Time                       `json:"watermark,omitempty"`
	SourceWatermarks map[string]time.Time            `json:"source_watermarks,omitempty"`
	Entries          []contracts.MemoryEntry         `json:"entries"`
	DreamRuns        []contracts.DreamRun            `json:"dream_runs,omitempty"`
	Proposals        []contracts.ImprovementProposal `json:"proposals,omitempty"`
}

// SwapFunc replaces live materialized files (INDEX.md and scopes/) from a validated staging directory.
type SwapFunc func(stagingDir, rootDir string) error

// HybridStore combines a durable JSON-backed transactional structured store (with atomic writes
// and snapshot history keyed by dream_run_id) with a Materialized Markdown Knowledge Workspace
// (INDEX.md + scopes/<scope>.md).
type HybridStore struct {
	mu       sync.Mutex
	rootDir  string
	nowFunc  func() time.Time
	swapFunc SwapFunc

	watermark        time.Time
	sourceWatermarks map[string]time.Time
	entries          map[string]contracts.MemoryEntry
	dreamRuns        map[string]contracts.DreamRun
	proposals        map[string]contracts.ImprovementProposal
}

// Option configures a HybridStore.
type Option func(*HybridStore)

// WithNowFunc overrides the store clock for deterministic testing.
func WithNowFunc(fn func() time.Time) Option {
	return func(s *HybridStore) {
		if fn != nil {
			s.nowFunc = fn
		}
	}
}

// WithSwapFunc overrides the atomic swap function (useful for fault-injection tests).
func WithSwapFunc(fn SwapFunc) Option {
	return func(s *HybridStore) {
		if fn != nil {
			s.swapFunc = fn
		}
	}
}

// NewHybridStore opens or initializes a HybridStore at rootDir.
func NewHybridStore(rootDir string, opts ...Option) (*HybridStore, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, errors.New("rootDir is required")
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("resolve rootDir: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(absRoot, ".state", "snapshots"), 0o755); err != nil {
		return nil, fmt.Errorf("create store directories: %w", err)
	}

	s := &HybridStore{
		rootDir: absRoot,
		nowFunc: func() time.Time { return time.Now().UTC() },
	}
	s.swapFunc = s.defaultAtomicSwap
	for _, opt := range opts {
		opt(s)
	}

	unlock, err := s.lockState(context.Background())
	if err != nil {
		return nil, err
	}
	unlock()
	return s, nil
}

// RootDir returns the store's root workspace directory.
func (s *HybridStore) RootDir() string {
	return s.rootDir
}

// IndexPath returns the canonical path to INDEX.md.
func (s *HybridStore) IndexPath() string {
	return filepath.Join(s.rootDir, "INDEX.md")
}

// ScopePath returns the canonical path to scopes/<scope>.md.
func (s *HybridStore) ScopePath(scope string) string {
	return filepath.Join(s.rootDir, "scopes", scope+".md")
}

func (s *HybridStore) statePath() string {
	return filepath.Join(s.rootDir, ".state", "store.json")
}

func (s *HybridStore) snapshotPath(dreamRunID string) (string, error) {
	id := strings.TrimSpace(dreamRunID)
	if id == "" || strings.Contains(id, "..") || strings.ContainsAny(id, `/\:*?"<>|`) {
		return "", fmt.Errorf("invalid dream_run_id %q", dreamRunID)
	}
	return filepath.Join(s.rootDir, ".state", "snapshots", id+".json"), nil
}

func (s *HybridStore) lockPath() string {
	return filepath.Join(s.rootDir, ".state", "store.lock")
}

// LockDreamWorkspace serializes consolidation and recovery across processes.
func (s *HybridStore) LockDreamWorkspace(ctx context.Context) (func() error, error) {
	return acquireFileLock(ctx, filepath.Join(s.rootDir, ".state", "dream.lock"))
}

func acquireFileLock(ctx context.Context, path string) (func() error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for ctx.Err() == nil {
		locked, err := tryFileLock(f)
		if err != nil {
			f.Close()
			return nil, err
		}
		if locked {
			return func() error { return errors.Join(unlockFile(f), f.Close()) }, nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Millisecond):
		}
	}
	f.Close()
	return nil, ctx.Err()
}

// lockFileOnly holds the in-process mutex and cross-process file lock without reloading state.
func (s *HybridStore) lockFileOnly(ctx context.Context) (func(), error) {
	s.mu.Lock()
	release, err := acquireFileLock(ctx, s.lockPath())
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	return func() {
		release()
		s.mu.Unlock()
	}, nil
}

// lockState holds both locks until the caller has finished using the reloaded state.
func (s *HybridStore) lockState(ctx context.Context) (func(), error) {
	unlock, err := s.lockFileOnly(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.reloadStateLocked(); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (s *HybridStore) reloadStateLocked() error {
	var st persistedState
	raw, err := os.ReadFile(s.statePath())
	if err == nil {
		if err := json.Unmarshal(raw, &st); err != nil {
			return fmt.Errorf("decode memory state: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read memory state: %w", err)
	}
	s.entries = make(map[string]contracts.MemoryEntry, len(st.Entries))
	s.dreamRuns = make(map[string]contracts.DreamRun, len(st.DreamRuns))
	s.proposals = make(map[string]contracts.ImprovementProposal, len(st.Proposals))
	s.watermark = st.Watermark
	s.sourceWatermarks = st.SourceWatermarks
	for _, e := range st.Entries {
		s.entries[e.ID] = cloneEntry(e)
	}
	for _, r := range st.DreamRuns {
		s.dreamRuns[r.ID] = r
	}
	for _, p := range st.Proposals {
		s.proposals[p.ID] = p
	}
	return nil
}

func (s *HybridStore) persistStateLocked() error {
	entries := make([]contracts.MemoryEntry, 0, len(s.entries))
	for _, e := range s.entries {
		entries = append(entries, cloneEntry(e))
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })

	runs := make([]contracts.DreamRun, 0, len(s.dreamRuns))
	for _, r := range s.dreamRuns {
		runs = append(runs, r)
	}
	sort.Slice(runs, func(i, j int) bool {
		return runs[i].StartedAt.Before(runs[j].StartedAt) || (runs[i].StartedAt.Equal(runs[j].StartedAt) && runs[i].ID < runs[j].ID)
	})

	proposals := make([]contracts.ImprovementProposal, 0, len(s.proposals))
	for _, p := range s.proposals {
		proposals = append(proposals, p)
	}
	sort.Slice(proposals, func(i, j int) bool {
		return proposals[i].CreatedAt.Before(proposals[j].CreatedAt) || (proposals[i].CreatedAt.Equal(proposals[j].CreatedAt) && proposals[i].ID < proposals[j].ID)
	})

	st := persistedState{
		SchemaVersion:    1,
		Watermark:        s.watermark,
		SourceWatermarks: s.sourceWatermarks,
		Entries:          entries,
		DreamRuns:        runs,
		Proposals:        proposals,
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("encode memory state: %w", err)
	}
	raw = append(raw, '\n')
	return atomicWriteFile(s.statePath(), raw, 0o600)
}

func newID(prefix string) string {
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UTC().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(buf[:]))
}

// Upsert inserts a new entry or updates an existing entry while protecting authoritative human_edit entries.
func (s *HybridStore) Upsert(ctx context.Context, entry contracts.MemoryEntry) (contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryEntry{}, err
	}
	if err := validateKind(entry.Kind); err != nil {
		return contracts.MemoryEntry{}, err
	}
	if err := ValidateScope(entry.Scope); err != nil {
		return contracts.MemoryEntry{}, err
	}
	entry.Scope = strings.TrimSpace(entry.Scope)
	entry.Statement = strings.TrimSpace(entry.Statement)
	if entry.Statement == "" {
		return contracts.MemoryEntry{}, fmt.Errorf("%w: statement is required", ErrInvalidEntry)
	}
	if entry.Status == "" {
		entry.Status = contracts.MemoryActive
	}
	if err := validateStatus(entry.Status); err != nil {
		return contracts.MemoryEntry{}, err
	}
	if entry.Source == "" {
		entry.Source = contracts.MemorySourceAssistant
	}
	if err := validateSource(entry.Source); err != nil {
		return contracts.MemoryEntry{}, err
	}

	unlock, err := s.lockState(ctx)
	if err != nil {
		return contracts.MemoryEntry{}, err
	}
	defer unlock()

	now := s.nowFunc().UTC()
	if strings.TrimSpace(entry.ID) == "" {
		entry.ID = newID("mem")
	}

	if existing, exists := s.entries[entry.ID]; exists {
		// Hard protection: never silently overwrite an active human_edit entry from an automated source.
		if existing.Source == contracts.MemorySourceHumanEdit &&
			existing.Status == contracts.MemoryActive &&
			entry.Source != contracts.MemorySourceHumanEdit {
			return contracts.MemoryEntry{}, fmt.Errorf("%w: entry %q", ErrHumanEditProtected, existing.ID)
		}
		if entry.CreatedAt.IsZero() {
			entry.CreatedAt = existing.CreatedAt
		}
		if entry.UpdatedAt.IsZero() {
			entry.UpdatedAt = now
		}
		entry.Revision = existing.Revision + 1
		entry.EvidenceRefs = unionEvidence(existing.EvidenceRefs, entry.EvidenceRefs)
	} else {
		if entry.CreatedAt.IsZero() {
			entry.CreatedAt = now
		}
		if entry.UpdatedAt.IsZero() {
			entry.UpdatedAt = entry.CreatedAt
		}
		if entry.Revision <= 0 {
			entry.Revision = 1
		}
		entry.EvidenceRefs = normalizeEvidence(entry.EvidenceRefs)
	}

	prev, hadPrev := s.entries[entry.ID]
	s.entries[entry.ID] = cloneEntry(entry)
	if err := s.persistStateLocked(); err != nil {
		if hadPrev {
			s.entries[entry.ID] = prev
		} else {
			delete(s.entries, entry.ID)
		}
		return contracts.MemoryEntry{}, err
	}
	return cloneEntry(entry), nil
}

// Get returns a single entry by ID.
func (s *HybridStore) Get(ctx context.Context, id string) (contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryEntry{}, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return contracts.MemoryEntry{}, err
	}
	defer unlock()
	e, ok := s.entries[id]
	if !ok {
		return contracts.MemoryEntry{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return cloneEntry(e), nil
}

// Query filters entries by scope, kind, status, keyword, and optional expiry.
func (s *HybridStore) Query(ctx context.Context, filter QueryFilter) ([]contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()

	now := filter.Now
	if now.IsZero() {
		now = s.nowFunc().UTC()
	}
	kw := strings.ToLower(strings.TrimSpace(filter.Keyword))

	out := make([]contracts.MemoryEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if filter.Scope != "" && e.Scope != filter.Scope {
			continue
		}
		if filter.Kind != "" && e.Kind != filter.Kind {
			continue
		}
		if filter.Status != "" && e.Status != filter.Status {
			continue
		}
		if !filter.IncludeExpired && e.Status == contracts.MemoryActive && isExpired(e, now) {
			continue
		}
		if kw != "" {
			haystack := strings.ToLower(e.Statement + " " + e.Scope + " " + string(e.Kind) + " " + strings.Join(e.EvidenceRefs, " "))
			if !strings.Contains(haystack, kw) {
				continue
			}
		}
		out = append(out, cloneEntry(e))
	}

	sortEntriesDeterministic(out)
	return out, nil
}

// Supersede marks oldID as MemorySuperseded with a SupersededBy pointer to the newly inserted replacement.
// Provenance of oldID is never deleted.
func (s *HybridStore) Supersede(ctx context.Context, oldID string, replacement contracts.MemoryEntry) (contracts.MemoryEntry, contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}
	if err := validateKind(replacement.Kind); err != nil {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}
	if err := ValidateScope(replacement.Scope); err != nil {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}
	replacement.Scope = strings.TrimSpace(replacement.Scope)
	replacement.Statement = strings.TrimSpace(replacement.Statement)
	if replacement.Statement == "" {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, fmt.Errorf("%w: statement is required", ErrInvalidEntry)
	}
	if replacement.Source == "" {
		replacement.Source = contracts.MemorySourceAssistant
	}
	if err := validateSource(replacement.Source); err != nil {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}

	unlock, err := s.lockState(ctx)
	if err != nil {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}
	defer unlock()

	oldEntry, ok := s.entries[oldID]
	if !ok {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, fmt.Errorf("%w: %s", ErrNotFound, oldID)
	}
	if oldEntry.Source == contracts.MemorySourceHumanEdit &&
		oldEntry.Status == contracts.MemoryActive &&
		replacement.Source != contracts.MemorySourceHumanEdit {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, fmt.Errorf("%w: cannot supersede human_edit entry %q from source %q", ErrHumanEditProtected, oldID, replacement.Source)
	}

	replacement.ID = strings.TrimSpace(replacement.ID)
	if replacement.ID == "" || replacement.ID == oldID {
		for {
			replacement.ID = newID("mem")
			if _, exists := s.entries[replacement.ID]; !exists {
				break
			}
		}
	}
	if _, exists := s.entries[replacement.ID]; exists {
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, fmt.Errorf("%w: replacement ID %q already exists", ErrInvalidEntry, replacement.ID)
	}

	now := s.nowFunc().UTC()
	if replacement.CreatedAt.IsZero() {
		replacement.CreatedAt = now
	}
	if replacement.UpdatedAt.IsZero() {
		replacement.UpdatedAt = now
	}
	replacement.Status = contracts.MemoryActive
	if replacement.Revision <= 0 {
		replacement.Revision = 1
	}
	replacement.EvidenceRefs = normalizeEvidence(replacement.EvidenceRefs)

	updatedOld := cloneEntry(oldEntry)
	updatedOld.Status = contracts.MemorySuperseded
	updatedOld.SupersededBy = replacement.ID
	updatedOld.UpdatedAt = now
	updatedOld.Revision++
	if replacement.DreamRunID != "" {
		updatedOld.DreamRunID = replacement.DreamRunID
	}

	s.entries[oldID] = updatedOld
	s.entries[replacement.ID] = cloneEntry(replacement)

	if err := s.persistStateLocked(); err != nil {
		s.entries[oldID] = oldEntry
		delete(s.entries, replacement.ID)
		return contracts.MemoryEntry{}, contracts.MemoryEntry{}, err
	}
	return cloneEntry(updatedOld), cloneEntry(replacement), nil
}

// Retract marks an entry as retracted while retaining full provenance.
func (s *HybridStore) Retract(ctx context.Context, id string, reason string) (contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryEntry{}, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return contracts.MemoryEntry{}, err
	}
	defer unlock()

	existing, ok := s.entries[id]
	if !ok {
		return contracts.MemoryEntry{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}

	now := s.nowFunc().UTC()
	updated := cloneEntry(existing)
	updated.Status = contracts.MemoryRetracted
	updated.UpdatedAt = now
	updated.Revision++
	if trimmed := strings.TrimSpace(reason); trimmed != "" {
		updated.EvidenceRefs = unionEvidence(updated.EvidenceRefs, []string{"retract:" + trimmed})
	}

	s.entries[id] = updated
	if err := s.persistStateLocked(); err != nil {
		s.entries[id] = existing
		return contracts.MemoryEntry{}, err
	}
	return cloneEntry(updated), nil
}

// ListActive returns all non-expired active entries at now.
func (s *HybridStore) ListActive(ctx context.Context, now time.Time) ([]contracts.MemoryEntry, error) {
	return s.Query(ctx, QueryFilter{
		Status:         contracts.MemoryActive,
		IncludeExpired: false,
		Now:            now,
	})
}

// ListExpiredActive returns active entries whose ValidUntil is <= now.
func (s *HybridStore) ListExpiredActive(ctx context.Context, now time.Time) ([]contracts.MemoryEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()

	if now.IsZero() {
		now = s.nowFunc().UTC()
	}
	var expired []contracts.MemoryEntry
	for _, e := range s.entries {
		if e.Status == contracts.MemoryActive && isExpired(e, now) {
			expired = append(expired, cloneEntry(e))
		}
	}
	sortEntriesDeterministic(expired)
	return expired, nil
}

// Snapshot persists a full point-in-time snapshot keyed by dreamRunID for exact rollback.
func (s *HybridStore) Snapshot(ctx context.Context, dreamRunID string) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	snapPath, err := s.snapshotPath(dreamRunID)
	if err != nil {
		return Snapshot{}, err
	}

	unlock, err := s.lockState(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	defer unlock()
	if _, err := os.Stat(snapPath); err == nil {
		return Snapshot{}, fmt.Errorf("%w: %s", ErrSnapshotExists, dreamRunID)
	} else if !errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, err
	}
	entries := make([]contracts.MemoryEntry, 0, len(s.entries))
	for _, e := range s.entries {
		entries = append(entries, cloneEntry(e))
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	snap := Snapshot{
		DreamRunID:       dreamRunID,
		CreatedAt:        s.nowFunc().UTC(),
		Watermark:        s.watermark,
		SourceWatermarks: maps.Clone(s.sourceWatermarks),
		Entries:          entries,
	}
	raw, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return Snapshot{}, fmt.Errorf("encode snapshot: %w", err)
	}
	raw = append(raw, '\n')
	if err := atomicWriteFile(snapPath, raw, 0o600); err != nil {
		return Snapshot{}, fmt.Errorf("write snapshot %q: %w", dreamRunID, err)
	}
	return snap, nil
}

// RestoreSnapshot restores exact structured entries and watermark from the snapshot keyed by dreamRunID.
func (s *HybridStore) RestoreSnapshot(ctx context.Context, dreamRunID string) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	snapPath, err := s.snapshotPath(dreamRunID)
	if err != nil {
		return Snapshot{}, err
	}
	unlock, err := s.lockFileOnly(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	defer unlock()

	// Preserve existing dream runs/proposals when store.json is readable, but still
	// allow snapshot recovery when store.json is missing or corrupted.
	if err := s.reloadStateLocked(); err != nil {
		s.entries = make(map[string]contracts.MemoryEntry)
		s.dreamRuns = make(map[string]contracts.DreamRun)
		s.proposals = make(map[string]contracts.ImprovementProposal)
		s.watermark = time.Time{}
		s.sourceWatermarks = nil
	}

	raw, err := os.ReadFile(snapPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Snapshot{}, fmt.Errorf("%w: %s", ErrSnapshotNotFound, dreamRunID)
		}
		return Snapshot{}, fmt.Errorf("read snapshot %q: %w", dreamRunID, err)
	}
	var snap Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return Snapshot{}, fmt.Errorf("decode snapshot %q: %w", dreamRunID, err)
	}

	prevEntries := s.entries
	prevWatermark := s.watermark
	prevSourceWatermarks := s.sourceWatermarks

	restored := make(map[string]contracts.MemoryEntry, len(snap.Entries))
	for _, e := range snap.Entries {
		restored[e.ID] = cloneEntry(e)
	}
	s.entries = restored
	s.watermark = snap.Watermark
	s.sourceWatermarks = snap.SourceWatermarks

	if err := s.persistStateLocked(); err != nil {
		s.entries = prevEntries
		s.watermark = prevWatermark
		s.sourceWatermarks = prevSourceWatermarks
		return Snapshot{}, err
	}
	return snap, nil
}

// GetWatermark returns the last committed dreaming watermark.
func (s *HybridStore) GetWatermark(ctx context.Context) (time.Time, error) {
	return s.GetSourceWatermark(ctx, "")
}

// GetSourceWatermark reads a source-specific cursor. The empty source uses the default cursor.
func (s *HybridStore) GetSourceWatermark(ctx context.Context, source string) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return time.Time{}, err
	}
	defer unlock()
	if source != "" {
		return s.sourceWatermarks[source], nil
	}
	return s.watermark, nil
}

// SetWatermark updates and persists the dreaming watermark atomically.
func (s *HybridStore) SetWatermark(ctx context.Context, ts time.Time) error {
	return s.SetSourceWatermark(ctx, "", ts)
}

// SetSourceWatermark persists a source-specific cursor or the default cursor for an empty source.
func (s *HybridStore) SetSourceWatermark(ctx context.Context, source string, ts time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if source != "" {
		prev := s.sourceWatermarks
		s.sourceWatermarks = maps.Clone(prev)
		if s.sourceWatermarks == nil {
			s.sourceWatermarks = make(map[string]time.Time)
		}
		s.sourceWatermarks[source] = ts.UTC()
		if err := s.persistStateLocked(); err != nil {
			s.sourceWatermarks = prev
			return err
		}
		return nil
	}
	prev := s.watermark
	s.watermark = ts.UTC()
	if err := s.persistStateLocked(); err != nil {
		s.watermark = prev
		return err
	}
	return nil
}

// ReserveDreamRun persists a new run before it can create a rollback point.
func (s *HybridStore) ReserveDreamRun(ctx context.Context, run contracts.DreamRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	run.ID = strings.TrimSpace(run.ID)
	snapPath, err := s.snapshotPath(run.ID)
	if err != nil {
		return err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if _, exists := s.dreamRuns[run.ID]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateDreamRunID, run.ID)
	}
	for existingID := range s.dreamRuns {
		if strings.TrimSpace(existingID) == run.ID {
			return fmt.Errorf("%w: %s", ErrDuplicateDreamRunID, run.ID)
		}
	}
	if _, err := os.Stat(snapPath); err == nil {
		return fmt.Errorf("%w: %s", ErrDuplicateDreamRunID, run.ID)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	s.dreamRuns[run.ID] = run
	if err := s.persistStateLocked(); err != nil {
		delete(s.dreamRuns, run.ID)
		return err
	}
	return nil
}

// SaveDreamRun persists a dream run record.
func (s *HybridStore) SaveDreamRun(ctx context.Context, run contracts.DreamRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	run.ID = strings.TrimSpace(run.ID)
	if run.ID == "" {
		return errors.New("dream run ID is required")
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	prev, had := s.dreamRuns[run.ID]
	s.dreamRuns[run.ID] = run
	if err := s.persistStateLocked(); err != nil {
		if had {
			s.dreamRuns[run.ID] = prev
		} else {
			delete(s.dreamRuns, run.ID)
		}
		return err
	}
	return nil
}

// GetDreamRun retrieves a dream run record by ID.
func (s *HybridStore) GetDreamRun(ctx context.Context, id string) (contracts.DreamRun, error) {
	if err := ctx.Err(); err != nil {
		return contracts.DreamRun{}, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return contracts.DreamRun{}, err
	}
	defer unlock()
	r, ok := s.dreamRuns[id]
	if !ok {
		return contracts.DreamRun{}, fmt.Errorf("%w: dream run %s", ErrNotFound, id)
	}
	return r, nil
}

// ListDreamRuns returns all recorded dream runs ordered by start time.
func (s *HybridStore) ListDreamRuns(ctx context.Context) ([]contracts.DreamRun, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	out := make([]contracts.DreamRun, 0, len(s.dreamRuns))
	for _, r := range s.dreamRuns {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].StartedAt.Before(out[j].StartedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// SaveProposal persists an improvement proposal.
func (s *HybridStore) SaveProposal(ctx context.Context, p contracts.ImprovementProposal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(p.ID) == "" {
		p.ID = newID("prop")
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	prev, had := s.proposals[p.ID]
	s.proposals[p.ID] = p
	if err := s.persistStateLocked(); err != nil {
		if had {
			s.proposals[p.ID] = prev
		} else {
			delete(s.proposals, p.ID)
		}
		return err
	}
	return nil
}

// DeleteProposalsForRun removes proposals belonging to an interrupted or failed run.
func (s *HybridStore) DeleteProposalsForRun(ctx context.Context, dreamRunID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dreamRunID = strings.TrimSpace(dreamRunID)
	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	var deleted []contracts.ImprovementProposal
	for id, p := range s.proposals {
		if strings.TrimSpace(p.DreamRunID) == dreamRunID {
			deleted = append(deleted, p)
			delete(s.proposals, id)
		}
	}
	if len(deleted) == 0 {
		return nil
	}
	if err := s.persistStateLocked(); err != nil {
		for _, p := range deleted {
			s.proposals[p.ID] = p
		}
		return err
	}
	return nil
}

// ListProposals returns all stored improvement proposals ordered by creation time.
func (s *HybridStore) ListProposals(ctx context.Context) ([]contracts.ImprovementProposal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unlock, err := s.lockState(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	out := make([]contracts.ImprovementProposal, 0, len(s.proposals))
	for _, p := range s.proposals {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// Materialize renders INDEX.md (strictly capped at maxIndexLines, default 200) and per-scope
// Markdown files into a staging directory, validates invariants, and atomically swaps into place.
func (s *HybridStore) Materialize(ctx context.Context, maxIndexLines int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if maxIndexLines <= 0 {
		maxIndexLines = DefaultMaxIndexLines
	}

	unlock, err := s.lockState(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	now := s.nowFunc().UTC()
	watermark := s.watermark
	active := make([]contracts.MemoryEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if e.Status == contracts.MemoryActive && !isExpired(e, now) {
			active = append(active, cloneEntry(e))
		}
	}
	swapFn := s.swapFunc

	sortEntriesDeterministic(active)

	// Group active entries by scope.
	byScope := make(map[string][]contracts.MemoryEntry)
	scopeNames := make([]string, 0)
	for _, e := range active {
		if _, exists := byScope[e.Scope]; !exists {
			scopeNames = append(scopeNames, e.Scope)
		}
		byScope[e.Scope] = append(byScope[e.Scope], e)
	}
	sort.Strings(scopeNames)

	stagingDir, err := os.MkdirTemp(s.rootDir, ".staging-*")
	if err != nil {
		return fmt.Errorf("create staging dir: %w", err)
	}
	defer os.RemoveAll(stagingDir)

	stagingScopesDir := filepath.Join(stagingDir, "scopes")
	if err := os.MkdirAll(stagingScopesDir, 0o755); err != nil {
		return fmt.Errorf("create staging scopes dir: %w", err)
	}

	// Render per-scope Markdown files.
	for _, scope := range scopeNames {
		content := renderScopeMarkdown(scope, byScope[scope])
		dst := filepath.Join(stagingScopesDir, scope+".md")
		if err := os.WriteFile(dst, []byte(content), 0o644); err != nil {
			return fmt.Errorf("write staged scope %q: %w", scope, err)
		}
	}

	// Render INDEX.md strictly capped at maxIndexLines.
	indexContent := renderIndexMarkdown(watermark, scopeNames, byScope, active, maxIndexLines)
	stagedIndexPath := filepath.Join(stagingDir, "INDEX.md")
	if err := os.WriteFile(stagedIndexPath, []byte(indexContent), 0o644); err != nil {
		return fmt.Errorf("write staged INDEX.md: %w", err)
	}

	// Validate staging invariants before touching live files.
	if err := validateStagedWorkspace(stagingDir, scopeNames, maxIndexLines); err != nil {
		return fmt.Errorf("validate staged workspace: %w", err)
	}

	if err := swapFn(stagingDir, s.rootDir); err != nil {
		return fmt.Errorf("atomic swap failed: %w", err)
	}
	return nil
}

// SyncFromMarkdown scans materialized scope Markdown files for human edits, imports them as
// authoritative MemorySourceHumanEdit revisions, and protects them from silent automated overwrite.
func (s *HybridStore) SyncFromMarkdown(ctx context.Context) (SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return SyncResult{}, err
	}

	unlock, err := s.lockState(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	defer unlock()

	scopesDir := filepath.Join(s.rootDir, "scopes")
	dirEntries, err := os.ReadDir(scopesDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return SyncResult{}, nil
		}
		return SyncResult{}, fmt.Errorf("read scopes dir: %w", err)
	}

	var parsedAll []parsedMarkdownEntry
	for _, de := range dirEntries {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".md") {
			continue
		}
		scope := strings.TrimSuffix(de.Name(), ".md")
		if err := ValidateScope(scope); err != nil {
			return SyncResult{}, fmt.Errorf("scope file %q: %w", de.Name(), err)
		}
		fullPath := filepath.Join(scopesDir, de.Name())
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return SyncResult{}, fmt.Errorf("read %q: %w", fullPath, err)
		}
		parsed, err := parseScopeMarkdown(scope, string(raw))
		if err != nil {
			return SyncResult{}, fmt.Errorf("parse %q: %w", fullPath, err)
		}
		parsedAll = append(parsedAll, parsed...)
	}

	now := s.nowFunc().UTC()
	var res SyncResult
	changed := false
	backup := make(map[string]contracts.MemoryEntry, len(s.entries))
	for k, v := range s.entries {
		backup[k] = cloneEntry(v)
	}

	for _, pe := range parsedAll {
		stmt := strings.TrimSpace(pe.Statement)
		if stmt == "" {
			continue
		}
		existing, ok := s.entries[pe.ID]
		if ok {
			if strings.TrimSpace(existing.Statement) == stmt && existing.Kind == pe.Kind && existing.Scope == pe.Scope {
				res.UnchangedCount++
				continue
			}
			// Human edit detected! Promote to authoritative MemorySourceHumanEdit revision.
			updated := cloneEntry(existing)
			updated.Statement = stmt
			updated.Kind = pe.Kind
			updated.Scope = pe.Scope
			updated.Source = contracts.MemorySourceHumanEdit
			updated.Status = contracts.MemoryActive
			updated.UpdatedAt = now
			updated.Revision = existing.Revision + 1
			updated.EvidenceRefs = unionEvidence(existing.EvidenceRefs, append(pe.EvidenceRefs, "human_edit:scopes/"+pe.Scope+".md"))
			if pe.ValidUntil != nil {
				t := *pe.ValidUntil
				updated.ValidUntil = &t
			}
			s.entries[pe.ID] = updated
			res.UpdatedIDs = append(res.UpdatedIDs, pe.ID)
			changed = true
		} else {
			// New entry authored directly in Markdown.
			if err := validateKind(pe.Kind); err != nil {
				return SyncResult{}, err
			}
			id := pe.ID
			if id == "" {
				id = newID("mem")
			}
			created := contracts.MemoryEntry{
				ID:           id,
				Kind:         pe.Kind,
				Scope:        pe.Scope,
				Statement:    stmt,
				EvidenceRefs: unionEvidence(pe.EvidenceRefs, []string{"human_edit:scopes/" + pe.Scope + ".md"}),
				Source:       contracts.MemorySourceHumanEdit,
				Status:       contracts.MemoryActive,
				CreatedAt:    now,
				UpdatedAt:    now,
				ValidUntil:   pe.ValidUntil,
				Revision:     1,
			}
			s.entries[id] = created
			res.AddedIDs = append(res.AddedIDs, id)
			changed = true
		}
	}

	if changed {
		if err := s.persistStateLocked(); err != nil {
			s.entries = backup
			return SyncResult{}, err
		}
	}
	sort.Strings(res.UpdatedIDs)
	sort.Strings(res.AddedIDs)
	return res, nil
}

func (s *HybridStore) defaultAtomicSwap(stagingDir, rootDir string) error {
	backupDir, err := os.MkdirTemp(rootDir, ".backup-*")
	if err != nil {
		return fmt.Errorf("create swap backup dir: %w", err)
	}
	defer os.RemoveAll(backupDir)

	liveIndex := filepath.Join(rootDir, "INDEX.md")
	liveScopes := filepath.Join(rootDir, "scopes")
	stagedIndex := filepath.Join(stagingDir, "INDEX.md")
	stagedScopes := filepath.Join(stagingDir, "scopes")

	backupIndex := filepath.Join(backupDir, "INDEX.md")
	backupScopes := filepath.Join(backupDir, "scopes")

	hadIndex := fileExists(liveIndex)
	hadScopes := dirExists(liveScopes)

	// Step 1: backup existing live files before swapping.
	if hadIndex {
		if err := copyFile(liveIndex, backupIndex); err != nil {
			return fmt.Errorf("backup INDEX.md: %w", err)
		}
	}
	if hadScopes {
		if err := os.Rename(liveScopes, backupScopes); err != nil {
			return fmt.Errorf("backup scopes dir: %w", err)
		}
	}

	restore := func() {
		_ = os.RemoveAll(liveScopes)
		if hadScopes {
			_ = os.Rename(backupScopes, liveScopes)
		}
		if hadIndex {
			_ = copyFile(backupIndex, liveIndex)
		} else {
			_ = os.Remove(liveIndex)
		}
	}

	// Step 2: move staged scopes into place.
	if err := os.Rename(stagedScopes, liveScopes); err != nil {
		restore()
		return fmt.Errorf("swap scopes dir: %w", err)
	}

	// Step 3: atomically swap INDEX.md (same directory rename).
	if err := os.Rename(stagedIndex, liveIndex); err != nil {
		restore()
		return fmt.Errorf("swap INDEX.md: %w", err)
	}

	return nil
}

func validateStagedWorkspace(stagingDir string, scopeNames []string, maxIndexLines int) error {
	indexBytes, err := os.ReadFile(filepath.Join(stagingDir, "INDEX.md"))
	if err != nil {
		return fmt.Errorf("read staged INDEX.md: %w", err)
	}
	lines := countLines(string(indexBytes))
	if lines > maxIndexLines {
		return fmt.Errorf("staged INDEX.md has %d lines, exceeding maxIndexLines=%d", lines, maxIndexLines)
	}
	for _, scope := range scopeNames {
		p := filepath.Join(stagingDir, "scopes", scope+".md")
		raw, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("read staged scope %q: %w", scope, err)
		}
		parsed, err := parseScopeMarkdown(scope, string(raw))
		if err != nil {
			return fmt.Errorf("parse staged scope %q: %w", scope, err)
		}
		if len(parsed) == 0 {
			return fmt.Errorf("staged scope %q contains zero valid memory entries", scope)
		}
	}
	return nil
}

func renderScopeMarkdown(scope string, entries []contracts.MemoryEntry) string {
	var b strings.Builder
	b.WriteString("# Scope: " + scope + "\n\n")
	b.WriteString("> Materialized semantic memory. Edit statements beneath markers and run `assistantctl memory sync` to import authoritative human overrides.\n\n")
	for _, e := range entries {
		b.WriteString(formatMarker(e) + "\n")
		b.WriteString(strings.TrimSpace(e.Statement) + "\n")
		var metaParts []string
		if len(e.EvidenceRefs) > 0 {
			metaParts = append(metaParts, "evidence="+strings.Join(e.EvidenceRefs, ","))
		}
		if e.ValidUntil != nil {
			metaParts = append(metaParts, "valid_until="+e.ValidUntil.UTC().Format(time.RFC3339))
		}
		if len(metaParts) > 0 {
			b.WriteString("<!-- mem:meta " + strings.Join(metaParts, " ") + " -->\n")
		}
		b.WriteString("\n")
	}
	return b.String()
}

func formatMarker(e contracts.MemoryEntry) string {
	return fmt.Sprintf("<!-- mem:id=%s rev=%d kind=%s source=%s -->", e.ID, e.Revision, e.Kind, e.Source)
}

func renderIndexMarkdown(watermark time.Time, scopeNames []string, byScope map[string][]contracts.MemoryEntry, active []contracts.MemoryEntry, maxIndexLines int) string {
	wm := "none"
	if !watermark.IsZero() {
		wm = watermark.UTC().Format(time.RFC3339)
	}

	var lines []string
	lines = append(lines, "# Memory Index")
	lines = append(lines, "")
	lines = append(lines, fmt.Sprintf("- Watermark: %s", wm))
	lines = append(lines, fmt.Sprintf("- Active Entries: %d", len(active)))
	lines = append(lines, fmt.Sprintf("- Scopes: %d", len(scopeNames)))

	if len(scopeNames) > 0 {
		lines = append(lines, "")
		lines = append(lines, "## Scopes")
		for _, sc := range scopeNames {
			lines = append(lines, fmt.Sprintf("- [%s](scopes/%s.md) (%d active)", sc, sc, len(byScope[sc])))
		}
	}

	if len(active) > 0 {
		lines = append(lines, "")
		lines = append(lines, "## Active Memory")
		for _, e := range active {
			oneLineStmt := singleLineSummary(e.Statement, 120)
			lines = append(lines, fmt.Sprintf("- %s **[%s/%s]** %s", formatMarker(e), e.Scope, e.Kind, oneLineStmt))
		}
	}

	if len(lines) > maxIndexLines {
		if maxIndexLines <= 1 {
			lines = lines[:1]
		} else {
			omitted := len(lines) - (maxIndexLines - 1)
			lines = append(lines[:maxIndexLines-1], fmt.Sprintf("<!-- truncated: %d additional lines omitted; see scopes/*.md -->", omitted))
		}
	}

	return strings.Join(lines, "\n") + "\n"
}

func singleLineSummary(s string, maxChars int) string {
	collapsed := strings.Join(strings.Fields(s), " ")
	runes := []rune(collapsed)
	if len(runes) <= maxChars {
		return collapsed
	}
	return string(runes[:maxChars-3]) + "..."
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	trimmed := strings.TrimSuffix(s, "\n")
	if trimmed == "" {
		return 0
	}
	return strings.Count(trimmed, "\n") + 1
}

type parsedMarkdownEntry struct {
	ID           string
	Revision     int
	Kind         contracts.MemoryKind
	Source       contracts.MemorySource
	Scope        string
	Statement    string
	EvidenceRefs []string
	ValidUntil   *time.Time
}

func parseScopeMarkdown(scope string, content string) ([]parsedMarkdownEntry, error) {
	var out []parsedMarkdownEntry
	var cur *parsedMarkdownEntry
	var stmtLines []string

	flush := func() {
		if cur == nil {
			return
		}
		cur.Statement = strings.TrimSpace(strings.Join(stmtLines, "\n"))
		out = append(out, *cur)
		cur = nil
		stmtLines = nil
	}

	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)

		if strings.HasPrefix(trimmed, "<!-- mem:id=") && strings.HasSuffix(trimmed, "-->") {
			flush()
			pe, err := parseMarkerLine(trimmed, scope)
			if err != nil {
				return nil, err
			}
			cur = &pe
			continue
		}

		if cur == nil {
			continue
		}

		if strings.HasPrefix(trimmed, "<!-- mem:meta ") && strings.HasSuffix(trimmed, "-->") {
			parseMetaLine(trimmed, cur)
			continue
		}

		if strings.HasPrefix(trimmed, "# ") || strings.HasPrefix(trimmed, "## ") {
			flush()
			continue
		}

		if trimmed == "" && len(stmtLines) == 0 {
			continue
		}
		stmtLines = append(stmtLines, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	flush()
	return out, nil
}

func parseMarkerLine(line string, scope string) (parsedMarkdownEntry, error) {
	inner := strings.TrimPrefix(line, "<!--")
	inner = strings.TrimSuffix(inner, "-->")
	inner = strings.TrimSpace(inner)
	inner = strings.TrimPrefix(inner, "mem:")

	fields := strings.Fields(inner)
	pe := parsedMarkdownEntry{Scope: scope}
	for _, f := range fields {
		k, v, ok := strings.Cut(f, "=")
		if !ok {
			continue
		}
		switch k {
		case "id":
			pe.ID = v
		case "rev":
			n, err := strconv.Atoi(v)
			if err != nil {
				return parsedMarkdownEntry{}, fmt.Errorf("invalid rev %q in marker", v)
			}
			pe.Revision = n
		case "kind":
			pe.Kind = contracts.MemoryKind(v)
		case "source":
			pe.Source = contracts.MemorySource(v)
		}
	}
	if pe.ID == "" {
		return parsedMarkdownEntry{}, fmt.Errorf("missing id in marker %q", line)
	}
	if err := validateKind(pe.Kind); err != nil {
		return parsedMarkdownEntry{}, err
	}
	return pe, nil
}

func parseMetaLine(line string, pe *parsedMarkdownEntry) {
	inner := strings.TrimPrefix(line, "<!-- mem:meta ")
	inner = strings.TrimSuffix(inner, "-->")
	for _, f := range strings.Fields(inner) {
		k, v, ok := strings.Cut(f, "=")
		if !ok {
			continue
		}
		switch k {
		case "evidence":
			if v != "" {
				pe.EvidenceRefs = normalizeEvidence(strings.Split(v, ","))
			}
		case "valid_until":
			if t, err := time.Parse(time.RFC3339, v); err == nil {
				utc := t.UTC()
				pe.ValidUntil = &utc
			}
		}
	}
}

func sortEntriesDeterministic(entries []contracts.MemoryEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Scope != entries[j].Scope {
			return entries[i].Scope < entries[j].Scope
		}
		if entries[i].Kind != entries[j].Kind {
			return entries[i].Kind < entries[j].Kind
		}
		if !entries[i].UpdatedAt.Equal(entries[j].UpdatedAt) {
			return entries[i].UpdatedAt.After(entries[j].UpdatedAt)
		}
		return entries[i].ID < entries[j].ID
	})
}

func atomicWriteFile(dst string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		return err
	}
	success = true
	return nil
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
