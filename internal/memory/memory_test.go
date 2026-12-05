package memory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// runStoreConformanceSuite exercises the full Store contract against any backend implementation.
func runStoreConformanceSuite(t *testing.T, newStore func(t *testing.T, now func() time.Time) Store) {
	t.Helper()
	ctx := context.Background()
	baseTime := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	now := baseTime
	clock := func() time.Time { return now }

	t.Run("upsert_get_and_revision_increment", func(t *testing.T) {
		s := newStore(t, clock)
		created, err := s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "mem-pref-1",
			Kind:         contracts.MemoryPreference,
			Scope:        "communication",
			Statement:    "Prefer bullet summaries for morning digests.",
			EvidenceRefs: []string{"sig-001"},
			Source:       contracts.MemorySourceAssistant,
		})
		if err != nil {
			t.Fatalf("Upsert failed: %v", err)
		}
		if created.Revision != 1 || created.Status != contracts.MemoryActive {
			t.Fatalf("unexpected created entry: %+v", created)
		}

		got, err := s.Get(ctx, "mem-pref-1")
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if got.Statement != created.Statement {
			t.Fatalf("statement mismatch: got %q want %q", got.Statement, created.Statement)
		}

		now = baseTime.Add(10 * time.Minute)
		updated, err := s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "mem-pref-1",
			Kind:         contracts.MemoryPreference,
			Scope:        "communication",
			Statement:    "Prefer concise 3-bullet summaries for morning digests.",
			EvidenceRefs: []string{"sig-002"},
			Source:       contracts.MemorySourceDream,
		})
		if err != nil {
			t.Fatalf("Upsert update failed: %v", err)
		}
		if updated.Revision != 2 {
			t.Fatalf("expected revision 2, got %d", updated.Revision)
		}
		if len(updated.EvidenceRefs) != 2 {
			t.Fatalf("expected unioned evidence refs, got %v", updated.EvidenceRefs)
		}
	})

	t.Run("supersede_preserves_provenance", func(t *testing.T) {
		s := newStore(t, clock)
		orig, err := s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "mem-fact-old",
			Kind:         contracts.MemoryFact,
			Scope:        "project",
			Statement:    "Primary build target is Linux amd64 only.",
			EvidenceRefs: []string{"sig-10"},
			Source:       contracts.MemorySourceAssistant,
		})
		if err != nil {
			t.Fatalf("Upsert failed: %v", err)
		}

		oldEntry, newEntry, err := s.Supersede(ctx, orig.ID, contracts.MemoryEntry{
			ID:           "mem-fact-new",
			Kind:         contracts.MemoryFact,
			Scope:        "project",
			Statement:    "Primary build targets are Linux amd64 and Windows amd64.",
			EvidenceRefs: []string{"sig-20"},
			Source:       contracts.MemorySourceDream,
			DreamRunID:   "dream-001",
		})
		if err != nil {
			t.Fatalf("Supersede failed: %v", err)
		}
		if oldEntry.Status != contracts.MemorySuperseded {
			t.Fatalf("expected old entry superseded, got %q", oldEntry.Status)
		}
		if oldEntry.SupersededBy != newEntry.ID {
			t.Fatalf("expected SupersededBy=%q, got %q", newEntry.ID, oldEntry.SupersededBy)
		}

		// Provenance must remain queryable and never deleted.
		fetchedOld, err := s.Get(ctx, orig.ID)
		if err != nil {
			t.Fatalf("expected superseded entry to remain readable: %v", err)
		}
		if fetchedOld.Statement != orig.Statement || fetchedOld.SupersededBy != newEntry.ID {
			t.Fatalf("provenance damaged: %+v", fetchedOld)
		}

		active, err := s.ListActive(ctx, now)
		if err != nil {
			t.Fatalf("ListActive failed: %v", err)
		}
		if len(active) != 1 || active[0].ID != newEntry.ID {
			t.Fatalf("expected only new entry active, got %+v", active)
		}
	})

	t.Run("query_scope_kind_status_keyword_and_expiry", func(t *testing.T) {
		s := newStore(t, clock)
		expiredAt := baseTime.Add(-1 * time.Hour)
		futureAt := baseTime.Add(24 * time.Hour)

		_, err := s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "m1",
			Kind:         contracts.MemoryLesson,
			Scope:        "shaders",
			Statement:    "Compile HLSL shaders offline before packaging.",
			EvidenceRefs: []string{"task-1"},
			ValidUntil:   &futureAt,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "m2",
			Kind:         contracts.MemoryFact,
			Scope:        "shaders",
			Statement:    "Temporary debug shader cache expires today.",
			EvidenceRefs: []string{"task-2"},
			ValidUntil:   &expiredAt,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "m3",
			Kind:         contracts.MemoryPreference,
			Scope:        "email",
			Statement:    "Hold non-urgent digests during quiet hours.",
			EvidenceRefs: []string{"task-3"},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Scope + keyword query excludes expired by default.
		res, err := s.Query(ctx, QueryFilter{Scope: "shaders", Keyword: "shader", Now: baseTime})
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 1 || res[0].ID != "m1" {
			t.Fatalf("expected only non-expired m1, got %+v", res)
		}

		// IncludeExpired returns both.
		resAll, err := s.Query(ctx, QueryFilter{Scope: "shaders", IncludeExpired: true, Now: baseTime})
		if err != nil {
			t.Fatalf("Query IncludeExpired failed: %v", err)
		}
		if len(resAll) != 2 {
			t.Fatalf("expected 2 entries in shaders scope, got %d", len(resAll))
		}

		// Kind filter.
		prefs, err := s.Query(ctx, QueryFilter{Kind: contracts.MemoryPreference, Now: baseTime})
		if err != nil {
			t.Fatal(err)
		}
		if len(prefs) != 1 || prefs[0].ID != "m3" {
			t.Fatalf("expected m3 preference, got %+v", prefs)
		}
	})

	t.Run("retract_and_snapshot_restore", func(t *testing.T) {
		s := newStore(t, clock)
		_, err := s.Upsert(ctx, contracts.MemoryEntry{
			ID:           "m-keep",
			Kind:         contracts.MemoryFact,
			Scope:        "ops",
			Statement:    "Control plane runs on minimal resource budget.",
			EvidenceRefs: []string{"sig-1"},
		})
		if err != nil {
			t.Fatal(err)
		}

		snap, err := s.Snapshot(ctx, "dream-snap-1")
		if err != nil {
			t.Fatalf("Snapshot failed: %v", err)
		}
		if len(snap.Entries) != 1 {
			t.Fatalf("expected 1 entry in snapshot, got %d", len(snap.Entries))
		}

		retracted, err := s.Retract(ctx, "m-keep", "stale_assumption")
		if err != nil {
			t.Fatalf("Retract failed: %v", err)
		}
		if retracted.Status != contracts.MemoryRetracted {
			t.Fatalf("expected retracted status, got %q", retracted.Status)
		}
		active, err := s.ListActive(ctx, baseTime)
		if err != nil {
			t.Fatal(err)
		}
		if len(active) != 0 {
			t.Fatalf("expected 0 active entries after retract, got %d", len(active))
		}

		// Restore snapshot brings m-keep back to active rev 1.
		if _, err := s.RestoreSnapshot(ctx, "dream-snap-1"); err != nil {
			t.Fatalf("RestoreSnapshot failed: %v", err)
		}
		restored, err := s.Get(ctx, "m-keep")
		if err != nil {
			t.Fatalf("Get after restore failed: %v", err)
		}
		if restored.Status != contracts.MemoryActive || restored.Revision != 1 {
			t.Fatalf("expected active rev 1 after restore, got %+v", restored)
		}
	})
}

func TestDreamRunReservationAndSnapshotCollisions(t *testing.T) {
	ctx := context.Background()
	s, err := NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := contracts.DreamRun{ID: "record", Status: "completed"}
	if err := s.ReserveDreamRun(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(ctx, "snapshot"); err != nil {
		t.Fatal(err)
	}
	path, err := s.snapshotPath("snapshot")
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetWatermark(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"record", " record ", "snapshot", " snapshot "} {
		err := s.ReserveDreamRun(ctx, contracts.DreamRun{ID: id, Status: "running"})
		if !errors.Is(err, ErrDuplicateDreamRunID) {
			t.Fatalf("reserve %q: %v", id, err)
		}
	}
	if _, err := s.Snapshot(ctx, "snapshot"); !errors.Is(err, ErrSnapshotExists) {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) {
		t.Fatalf("snapshot changed: %v", err)
	}
	got, err := s.GetDreamRun(ctx, first.ID)
	if err != nil || !reflect.DeepEqual(got, first) {
		t.Fatalf("original run: %+v, %v", got, err)
	}
}

func TestDeleteProposalsForRunAcrossReopen(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	s, err := NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	keep := contracts.ImprovementProposal{ID: "keep", DreamRunID: "other"}
	for _, p := range []contracts.ImprovementProposal{keep, {ID: "a", DreamRunID: "failed"}, {ID: "b", DreamRunID: "failed"}} {
		if err := s.SaveProposal(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeleteProposalsForRun(ctx, "failed"); err != nil {
		t.Fatal(err)
	}
	s, err = NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.ListProposals(ctx)
	if err != nil || !reflect.DeepEqual(got, []contracts.ImprovementProposal{keep}) {
		t.Fatalf("reopened proposals: %+v, %v", got, err)
	}
}

func TestHybridStoreConformance(t *testing.T) {
	runStoreConformanceSuite(t, func(t *testing.T, now func() time.Time) Store {
		store, err := NewHybridStore(t.TempDir(), WithNowFunc(now))
		if err != nil {
			t.Fatalf("NewHybridStore failed: %v", err)
		}
		return store
	})
}

func TestSupersedeReplacementCollision(t *testing.T) {
	ctx := context.Background()
	memoryEntry := func(id, statement string, source contracts.MemorySource) contracts.MemoryEntry {
		return contracts.MemoryEntry{
			ID:        id,
			Kind:      contracts.MemoryFact,
			Scope:     "project",
			Statement: statement,
			Source:    source,
		}
	}
	assertEntryEqual := func(t *testing.T, store *HybridStore, want contracts.MemoryEntry) {
		t.Helper()
		got, err := store.Get(ctx, want.ID)
		if err != nil {
			t.Fatalf("Get(%q) failed: %v", want.ID, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("entry %q changed:\ngot:  %+v\nwant: %+v", want.ID, got, want)
		}
	}

	collisionTests := []struct {
		name           string
		targetSource   contracts.MemorySource
		targetInactive bool
	}{
		{name: "human_edit_active", targetSource: contracts.MemorySourceHumanEdit},
		{name: "assistant_active", targetSource: contracts.MemorySourceAssistant},
		{name: "assistant_superseded", targetSource: contracts.MemorySourceAssistant, targetInactive: true},
	}
	for _, test := range collisionTests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			store, err := NewHybridStore(root)
			if err != nil {
				t.Fatal(err)
			}
			oldEntry, err := store.Upsert(ctx, memoryEntry("entry-1", "Original statement.", contracts.MemorySourceAssistant))
			if err != nil {
				t.Fatal(err)
			}
			targetEntry, err := store.Upsert(ctx, memoryEntry("entry-2", "Existing target statement.", test.targetSource))
			if err != nil {
				t.Fatal(err)
			}
			if test.targetInactive {
				_, _, err = store.Supersede(ctx, targetEntry.ID, memoryEntry("entry-2-replacement", "Target replacement.", contracts.MemorySourceAssistant))
				if err != nil {
					t.Fatal(err)
				}
				targetEntry, err = store.Get(ctx, targetEntry.ID)
				if err != nil {
					t.Fatal(err)
				}
			}

			_, _, err = store.Supersede(ctx, oldEntry.ID, memoryEntry("entry-2", "Colliding replacement.", contracts.MemorySourceAssistant))
			if !errors.Is(err, ErrInvalidEntry) {
				t.Fatalf("expected ErrInvalidEntry for replacement ID collision, got %v", err)
			}
			assertEntryEqual(t, store, oldEntry)
			assertEntryEqual(t, store, targetEntry)

			reopened, err := NewHybridStore(root)
			if err != nil {
				t.Fatalf("reopen HybridStore failed: %v", err)
			}
			assertEntryEqual(t, reopened, oldEntry)
			assertEntryEqual(t, reopened, targetEntry)
		})
	}

	successTests := []struct {
		name          string
		replacementID string
		wantID        string
	}{
		{name: "fresh_explicit_id", replacementID: " replacement-fresh ", wantID: "replacement-fresh"},
		{name: "empty_id", replacementID: "  "},
		{name: "self_id", replacementID: " entry-1 "},
	}
	for _, test := range successTests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			store, err := NewHybridStore(root)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Upsert(ctx, memoryEntry("entry-1", "Original statement.", contracts.MemorySourceAssistant)); err != nil {
				t.Fatal(err)
			}

			updatedOld, inserted, err := store.Supersede(ctx, "entry-1", memoryEntry(test.replacementID, "Replacement statement.", contracts.MemorySourceAssistant))
			if err != nil {
				t.Fatalf("Supersede failed: %v", err)
			}
			if test.wantID != "" && inserted.ID != test.wantID {
				t.Fatalf("replacement ID = %q, want %q", inserted.ID, test.wantID)
			}
			if test.wantID == "" && (inserted.ID == "" || inserted.ID == "entry-1") {
				t.Fatalf("expected fresh generated replacement ID, got %q", inserted.ID)
			}
			if updatedOld.Status != contracts.MemorySuperseded || updatedOld.SupersededBy != inserted.ID {
				t.Fatalf("unexpected superseded old entry: %+v", updatedOld)
			}
			if inserted.Status != contracts.MemoryActive {
				t.Fatalf("expected active replacement, got %+v", inserted)
			}

			reopened, err := NewHybridStore(root)
			if err != nil {
				t.Fatalf("reopen HybridStore failed: %v", err)
			}
			assertEntryEqual(t, reopened, updatedOld)
			assertEntryEqual(t, reopened, inserted)
		})
	}
}

func TestHybridStoreMaterializeMaxIndexLinesCap(t *testing.T) {
	ctx := context.Background()
	store, err := NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 45; i++ {
		_, err := store.Upsert(ctx, contracts.MemoryEntry{
			ID:           fmt.Sprintf("mem-%03d", i),
			Kind:         contracts.MemoryLesson,
			Scope:        fmt.Sprintf("scope-%02d", i%5),
			Statement:    fmt.Sprintf("Lesson number %d: keep automated jobs idempotent across restarts.", i),
			EvidenceRefs: []string{fmt.Sprintf("task-%d", i)},
			Source:       contracts.MemorySourceAssistant,
		})
		if err != nil {
			t.Fatalf("Upsert %d failed: %v", i, err)
		}
	}

	const maxLines = 25
	if err := store.Materialize(ctx, maxLines); err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}

	rawIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatalf("read INDEX.md: %v", err)
	}
	gotLines := countLines(string(rawIndex))
	if gotLines > maxLines {
		t.Fatalf("INDEX.md exceeded maxIndexLines: got %d > %d\n%s", gotLines, maxLines, string(rawIndex))
	}
	if !strings.Contains(string(rawIndex), "<!-- truncated:") {
		t.Fatalf("expected truncation marker in capped INDEX.md")
	}

	// Verify scope files carry all entries with stable markers.
	rawScope, err := os.ReadFile(store.ScopePath("scope-00"))
	if err != nil {
		t.Fatalf("read scope-00.md: %v", err)
	}
	if !strings.Contains(string(rawScope), "<!-- mem:id=mem-000 rev=1 kind=lesson source=assistant_inferred -->") {
		t.Fatalf("missing stable marker in scope-00.md:\n%s", string(rawScope))
	}
}

func TestHybridStoreSyncFromMarkdownAndHumanEditProtection(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}

	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-style-1",
		Kind:         contracts.MemoryPreference,
		Scope:        "workflow",
		Statement:    "Send verbose multi-paragraph status updates.",
		EvidenceRefs: []string{"sig-100"},
		Source:       contracts.MemorySourceAssistant,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(ctx, DefaultMaxIndexLines); err != nil {
		t.Fatal(err)
	}

	// Simulate human editing the materialized Markdown file directly.
	scopeFile := store.ScopePath("workflow")
	raw, err := os.ReadFile(scopeFile)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(
		string(raw),
		"Send verbose multi-paragraph status updates.",
		"Send concise single-line bullet updates only when action is needed.",
		1,
	)
	if edited == string(raw) {
		t.Fatal("failed to locate original statement in materialized scope file")
	}
	if err := os.WriteFile(scopeFile, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}

	// SyncFromMarkdown imports human edit as authoritative MemorySourceHumanEdit.
	syncRes, err := store.SyncFromMarkdown(ctx)
	if err != nil {
		t.Fatalf("SyncFromMarkdown failed: %v", err)
	}
	if len(syncRes.UpdatedIDs) != 1 || syncRes.UpdatedIDs[0] != "mem-style-1" {
		t.Fatalf("expected mem-style-1 updated, got %+v", syncRes)
	}

	got, err := store.Get(ctx, "mem-style-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Source != contracts.MemorySourceHumanEdit {
		t.Fatalf("expected source=human_edit, got %q", got.Source)
	}
	if got.Revision != 2 {
		t.Fatalf("expected revision=2, got %d", got.Revision)
	}
	if got.Statement != "Send concise single-line bullet updates only when action is needed." {
		t.Fatalf("unexpected imported statement: %q", got.Statement)
	}

	// Automated Upsert must NOT overwrite authoritative human_edit entry.
	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-style-1",
		Kind:         contracts.MemoryPreference,
		Scope:        "workflow",
		Statement:    "Machine attempted overwrite.",
		EvidenceRefs: []string{"sig-200"},
		Source:       contracts.MemorySourceDream,
	})
	if !errors.Is(err, ErrHumanEditProtected) {
		t.Fatalf("expected ErrHumanEditProtected on automated Upsert, got %v", err)
	}

	// Automated Supersede must NOT silently supersede authoritative human_edit entry.
	_, _, err = store.Supersede(ctx, "mem-style-1", contracts.MemoryEntry{
		Kind:         contracts.MemoryPreference,
		Scope:        "workflow",
		Statement:    "Machine attempted supersede.",
		EvidenceRefs: []string{"sig-201"},
		Source:       contracts.MemorySourceDream,
	})
	if !errors.Is(err, ErrHumanEditProtected) {
		t.Fatalf("expected ErrHumanEditProtected on automated Supersede, got %v", err)
	}

	// Verify persistence survives fresh reopen from disk.
	reopened, err := NewHybridStore(root)
	if err != nil {
		t.Fatalf("reopen HybridStore failed: %v", err)
	}
	persisted, err := reopened.Get(ctx, "mem-style-1")
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Source != contracts.MemorySourceHumanEdit || persisted.Statement != got.Statement {
		t.Fatalf("persisted human edit mismatch after reopen: %+v", persisted)
	}
}

func TestHybridStoreSwapFailureLeavesPriorWorkspaceIntact(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	failSwap := false

	var store *HybridStore
	var err error
	store, err = NewHybridStore(root, WithSwapFunc(func(stagingDir, rootDir string) error {
		if failSwap {
			return errors.New("simulated disk rename fault")
		}
		return store.defaultAtomicSwap(stagingDir, rootDir)
	}))
	if err != nil {
		t.Fatal(err)
	}

	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-v1",
		Kind:         contracts.MemoryFact,
		Scope:        "core",
		Statement:    "Original materialized statement v1.",
		EvidenceRefs: []string{"sig-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(ctx, DefaultMaxIndexLines); err != nil {
		t.Fatal(err)
	}
	beforeIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}

	// Mutate and trigger swap fault.
	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-v2",
		Kind:         contracts.MemoryFact,
		Scope:        "core",
		Statement:    "Second statement v2 should not appear on swap failure.",
		EvidenceRefs: []string{"sig-2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	failSwap = true
	if err := store.Materialize(ctx, DefaultMaxIndexLines); err == nil {
		t.Fatal("expected Materialize error on induced swap failure")
	}

	afterIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}
	if string(afterIndex) != string(beforeIndex) {
		t.Fatalf("INDEX.md changed despite swap failure!\nbefore:\n%s\nafter:\n%s", beforeIndex, afterIndex)
	}
}

func openTestStore(t *testing.T, root string) *HybridStore {
	t.Helper()
	s, err := NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testLockEntry(id string) contracts.MemoryEntry {
	return contracts.MemoryEntry{ID: id, Kind: contracts.MemoryPreference, Scope: "shared", Statement: id}
}

func TestAlreadyOpenStoresPreserveWrites(t *testing.T) {
	root := t.TempDir()
	a, b := openTestStore(t, root), openTestStore(t, root)
	if _, err := a.Upsert(t.Context(), testLockEntry("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Upsert(t.Context(), testLockEntry("y")); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*HybridStore{a, b, openTestStore(t, root)} {
		for _, id := range []string{"x", "y"} {
			if _, err := s.Get(t.Context(), id); err != nil {
				t.Errorf("Get(%q): %v", id, err)
			}
		}
	}
}

func TestConcurrentStoresPreserveWrites(t *testing.T) {
	root := t.TempDir()
	stores := []*HybridStore{openTestStore(t, root), openTestStore(t, root)}
	const n = 32
	start := make(chan struct{})
	errs := make(chan error, n)
	for i := range n {
		go func() {
			<-start
			_, err := stores[i%2].Upsert(t.Context(), testLockEntry(fmt.Sprint(i)))
			errs <- err
		}()
	}
	close(start)
	for range n {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	entries, err := openTestStore(t, root).Query(t.Context(), QueryFilter{})
	if err != nil || len(entries) != n {
		t.Fatalf("reopened with %d entries, want %d: %v", len(entries), n, err)
	}
}

func TestSharedRunAndProposalState(t *testing.T) {
	root := t.TempDir()
	a, b := openTestStore(t, root), openTestStore(t, root)
	ctx := t.Context()
	run := contracts.DreamRun{ID: "run"}
	if err := a.SaveDreamRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := a.SaveProposal(ctx, contracts.ImprovementProposal{ID: "proposal", DreamRunID: run.ID}); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteProposalsForRun(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	run.StartedAt = time.Now().UTC()
	if err := b.SaveDreamRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	got, err := a.GetDreamRun(ctx, run.ID)
	if err != nil || !got.StartedAt.Equal(run.StartedAt) {
		t.Fatalf("updated run: %+v, %v", got, err)
	}
	proposals, err := a.ListProposals(ctx)
	if err != nil || len(proposals) != 0 {
		t.Fatalf("after deletion: %+v, %v", proposals, err)
	}
}

func TestContendedStoreLockDeadline(t *testing.T) {
	s := openTestStore(t, t.TempDir())
	unlock, err := acquireFileLock(t.Context(), s.lockPath())
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.Upsert(ctx, testLockEntry("blocked"))
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("contended Upsert: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Upsert hung after deadline")
	}
}

func TestHybridStoreRestoreSnapshotRecoversCorruptStoreJSON(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	s, err := NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	want, err := s.Upsert(ctx, testLockEntry("before-corrupt"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(ctx, "snap-corrupt-1"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.statePath(), []byte("{not-valid-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RestoreSnapshot(ctx, "snap-corrupt-1"); err != nil {
		t.Fatalf("RestoreSnapshot failed on corrupt store.json: %v", err)
	}
	reopened, err := NewHybridStore(root)
	if err != nil {
		t.Fatalf("reopen after restore failed: %v", err)
	}
	got, err := reopened.Get(ctx, want.ID)
	if err != nil || got.Statement != want.Statement {
		t.Fatalf("restored entry = %+v, err=%v", got, err)
	}
}
