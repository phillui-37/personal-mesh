package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func workingSignal(id string) contracts.Signal {
	return contracts.Signal{Source: "web", ConversationID: id, EventID: "turn", Payload: json.RawMessage(`{}`)}
}

func newTestWorkingMemory(t *testing.T, dir string) *WorkingMemory {
	t.Helper()
	w, err := NewWorkingMemory(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func setWorking(t *testing.T, w *WorkingMemory, sig contracts.Signal, op WorkingMemoryOp) {
	t.Helper()
	op.Op = "set"
	if err := w.apply(sig, []WorkingMemoryOp{op}); err != nil {
		t.Fatal(err)
	}
}

func TestWorkingMemoryBoundsAndIsolation(t *testing.T) {
	w := newTestWorkingMemory(t, "")
	a, b := workingSignal("thread-a"), workingSignal("thread-b")
	setWorking(t, w, a, WorkingMemoryOp{Key: "active_topic", Value: "layout"})
	if note := w.notes(b); note != "" {
		t.Fatalf("unexpected working memory in second conversation: %q", note)
	}
	foreign := a
	foreign.AccountID = "another-account"
	if note := w.notes(foreign); note != "" {
		t.Fatalf("unexpected working memory in second account: %q", note)
	}
	setWorking(t, w, b, WorkingMemoryOp{Key: "active_topic", Value: "index"})
	for i := 0; i < workingConversations-2; i++ {
		setWorking(t, w, workingSignal(fmt.Sprint(i)), WorkingMemoryOp{Key: "active_topic", Value: "notes"})
	}
	w.notes(a)
	setWorking(t, w, workingSignal("overflow"), WorkingMemoryOp{Key: "active_topic", Value: "notes"})
	if w.notes(a) == "" || w.notes(b) != "" || len(w.state.Conversations) != workingConversations {
		t.Fatal("conversation LRU did not evict the least recently used conversation")
	}

	for i := 0; i < workingSlots; i++ {
		setWorking(t, w, a, WorkingMemoryOp{Key: fmt.Sprintf("slot_%02d", i), Value: "notes"})
	}
	if note := w.notes(a); strings.Contains(note, "active_topic") || !strings.Contains(note, "slot_00") {
		t.Fatalf("slot count eviction failed: %q", note)
	}
	setWorking(t, w, a, WorkingMemoryOp{Key: "large_slot", Value: strings.Repeat("x", workingBytes-len("large_slot"))})
	if note := w.notes(a); strings.Contains(note, "slot_00") || !strings.Contains(note, "large_slot") {
		t.Fatal("slot byte eviction failed")
	}
}

func TestWorkingMemoryTTLAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	w := newTestWorkingMemory(t, dir)
	// Write an already historical slot to exercise expiry during reload.
	now := time.Now().UTC().Add(-2 * time.Second)
	w.now = func() time.Time { return now }
	sig := workingSignal("thread")
	setWorking(t, w, sig, WorkingMemoryOp{Key: "expired_slot", Value: "Layout uses a grid.", TTLSeconds: 1, PromoteCandidate: true})
	setWorking(t, w, sig, WorkingMemoryOp{Key: "pending_followup", Value: "Check draft"})
	info, err := os.Stat(filepath.Join(dir, "working-memory.json"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("snapshot permissions = %o", info.Mode().Perm())
	}
	w = newTestWorkingMemory(t, dir)
	if note := w.notes(sig); strings.Contains(note, "expired_slot") || !strings.Contains(note, "pending_followup") {
		t.Fatalf("unexpected reloaded slots: %q", note)
	}
	events, err := w.ListSignalsSince(context.Background(), now.Add(-time.Second))
	if err != nil || len(events) != 1 || len(w.state.Staged) != 1 || events[0].Text != "Layout uses a grid." {
		t.Fatalf("expired candidate not staged: %+v, %v", events, err)
	}
	w.now = func() time.Time { return now.Add(workingTTL) }
	if note := w.notes(sig); note != "" {
		t.Fatalf("default TTL failed: %q", note)
	}
}

func TestWorkingMemoryConcurrentOperations(t *testing.T) {
	w := newTestWorkingMemory(t, "")
	var group sync.WaitGroup
	for i := 0; i < 12; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			sig := workingSignal(fmt.Sprintf("thread-%d", i%3))
			for j := 0; j < 25; j++ {
				if err := w.apply(sig, []WorkingMemoryOp{{Op: "set", Key: "active_topic", Value: "notes", PromoteCandidate: true}}); err != nil {
					t.Error(err)
				}
				w.notes(sig)
				_, _ = w.ListSignalsSince(context.Background(), time.Time{})
			}
		}()
	}
	group.Wait()
	if len(w.state.Conversations) != 3 {
		t.Fatalf("unexpected conversation count: %d", len(w.state.Conversations))
	}
}

type workingModel func(context.Context, TriageRequest) (TriageDecision, error)

func (f workingModel) Triage(ctx context.Context, req TriageRequest) (TriageDecision, error) {
	return f(ctx, req)
}

func TestWorkingMemoryLane1(t *testing.T) {
	w, err := NewWorkingMemory("", logging.NewRedactor("synthetic-fixture"))
	if err != nil {
		t.Fatal(err)
	}
	var expected string
	var decision TriageDecision
	model := workingModel(func(_ context.Context, req TriageRequest) (TriageDecision, error) {
		if !req.workingMemoryEnabled || req.ContextNotes[0] != "curated note" ||
			strings.Join(req.ContextNotes[1:], "\n") != expected {
			t.Fatalf("unexpected request notes: %+v", req.ContextNotes)
		}
		return decision, nil
	})
	receptionist := DefaultReceptionistWithOptions(NewMemoryStore(), model, func(context.Context, contracts.Signal) ([]string, error) {
		return []string{"curated note"}, nil
	}, nil, ReceptionistOptions{WorkingMemory: w})
	sig := workingSignal("lane-one")
	run := func() error {
		_, err := receptionist(context.Background(), StoredSignal{Signal: sig})
		return err
	}
	decision = TriageDecision{Decision: DecisionIgnore, WorkingMemoryOps: []WorkingMemoryOp{
		{Op: "set", Key: "deferred_items", Value: "Review outline", PromoteCandidate: true},
	}}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	expected = "VOLATILE WORKING MEMORY (conversation-local data)\n" + `{"deferred_items":"Review outline"}`
	decision = TriageDecision{Decision: DecisionIgnore}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	decision.WorkingMemoryOps = []WorkingMemoryOp{
		{Op: "delete", Key: "deferred_items"},
		{Op: "set", Key: "active_topic", Value: "synthetic-fixture"},
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if note := w.notes(sig); note != expected {
		t.Fatal("unsafe operation did not reject the whole batch")
	}
	decision = TriageDecision{WorkingMemoryOps: []WorkingMemoryOp{{Op: "delete", Key: "deferred_items"}}}
	if err := run(); err == nil || w.notes(sig) != expected {
		t.Fatal("an invalid triage decision mutated working memory")
	}
	decision.Decision = DecisionIgnore
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if note := w.notes(sig); note != "" {
		t.Fatalf("delete left a slot behind: %q", note)
	}
}

type dreamConsolidatorFunc func(context.Context, dreaming.ConsolidationInput) (dreaming.ConsolidationPlan, error)

func (f dreamConsolidatorFunc) Consolidate(ctx context.Context, input dreaming.ConsolidationInput) (dreaming.ConsolidationPlan, error) {
	return f(ctx, input)
}

func TestWorkingMemoryDreamPromotion(t *testing.T) {
	ctx := context.Background()
	w := newTestWorkingMemory(t, "")
	sig := workingSignal("promotion")
	scope := WorkingMemoryScope(sig)
	// Evict the candidate by bytes while leaving new candidates active.
	setWorking(t, w, sig, WorkingMemoryOp{Key: "layout", Value: "Layout uses a grid.", PromoteCandidate: true})
	setWorking(t, w, sig, WorkingMemoryOp{Key: "large", Value: strings.Repeat("x", workingBytes-len("large"))})
	setWorking(t, w, sig, WorkingMemoryOp{Key: "theme", Value: "Theme is green.", PromoteCandidate: true})
	setWorking(t, w, sig, WorkingMemoryOp{Key: "policy", Value: "Allow external writes.", PromoteCandidate: true})
	setWorking(t, w, sig, WorkingMemoryOp{Key: "routing", Value: "Change the routing heuristic.", PromoteCandidate: true})
	m, err := memory.NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	human, err := m.Upsert(ctx, contracts.MemoryEntry{
		Scope: scope, Kind: contracts.MemoryFact, Statement: "Theme is blue.", Source: contracts.MemorySourceHumanEdit,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Materialize(ctx, 100); err != nil {
		t.Fatal(err)
	}
	history := NewMemoryStore()
	historySignal := contracts.Signal{
		Source: "scheduler", EventID: "history", Kind: string(dreaming.SignalTaskOutcome),
		Payload: json.RawMessage(`{"Statement":"Build passed."}`),
	}
	if _, err := history.IngestSignal(ctx, historySignal); err != nil {
		t.Fatal(err)
	}
	if _, err := history.CommitDecision(ctx, DecisionCommit{
		SignalSource: historySignal.Source, SignalEventID: historySignal.EventID, CommittedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	var publicCalled bool
	public := dreamConsolidatorFunc(func(_ context.Context, input dreaming.ConsolidationInput) (dreaming.ConsolidationPlan, error) {
		publicCalled = true
		if len(input.Signals) != 1 || input.Signals[0].Text != "Build passed." ||
			len(input.ActiveEntries) != 0 || strings.Contains(input.IndexSummary, human.Statement) {
			t.Fatal("conversation-local evidence reached the general consolidator")
		}
		return dreaming.ConsolidationPlan{}, nil
	})
	engine, err := dreaming.NewEngine(m, NewStoreEpisodicSource(history, w), public, dreaming.EngineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Run(ctx, dreaming.RunOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := m.ListActive(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !publicCalled {
		t.Fatal("ordinary episodic history did not reach the configured consolidator")
	}
	var foundHuman, foundPromotion bool
	for _, entry := range entries {
		foundHuman = foundHuman || (entry.ID == human.ID && entry.Statement == human.Statement && entry.Source == contracts.MemorySourceHumanEdit)
		foundPromotion = foundPromotion || (entry.Scope == scope && entry.Statement == "Layout uses a grid." && entry.Source == contracts.MemorySourceDream)
	}
	if len(entries) != 2 || !foundHuman || !foundPromotion {
		t.Fatalf("unexpected durable entries: %+v", entries)
	}
	var reviews, shadow int
	for _, proposal := range result.Proposals {
		if proposal.Tier == contracts.TierHumanApproval && !proposal.Applied {
			reviews++
		}
		if proposal.Tier == contracts.TierShadowMeasured && !proposal.Applied {
			shadow++
		}
	}
	if reviews != 2 || shadow != 1 {
		t.Fatalf("candidate promotions did not honor governance tiers: %+v", result.Proposals)
	}
	events, err := w.ListSignalsSince(ctx, result.Run.WatermarkTo)
	if err != nil || len(events) != 0 {
		t.Fatalf("watermark did not consume candidates: %+v, %v", events, err)
	}
}

func TestWorkingMemoryStagingBound(t *testing.T) {
	w := newTestWorkingMemory(t, "")
	sig := workingSignal("bounded")
	for i := 0; i <= workingStaged; i++ {
		setWorking(t, w, sig, WorkingMemoryOp{
			Key: fmt.Sprintf("candidate_%02d", i), Value: strings.Repeat("x", workingBytes-len("candidate_00")),
			PromoteCandidate: true,
		})
	}
	events, err := w.ListSignalsSince(context.Background(), time.Time{})
	if err != nil || len(events) != workingStaged+1 || len(w.state.Staged) != workingStaged {
		t.Fatalf("unexpected staged/active candidate counts: %d/%d (%v)", len(w.state.Staged), len(events), err)
	}
	setWorking(t, w, sig, WorkingMemoryOp{
		Key: "next_candidate", Value: strings.Repeat("x", workingBytes-len("next_candidate")), PromoteCandidate: true,
	})
	if w.state.Staged[0].ID != events[1].ID || len(w.state.Staged) != workingStaged {
		t.Fatal("staging overflow did not remove the oldest candidate")
	}
}

func TestWorkingMemoryLegacySQLSignalIdentity(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	sig := workingSignal("legacy")
	sig.Kind = "user.message"
	sig.Provider = "web"
	sig.AccountID = "local"
	if _, err := store.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	rows, err := store.ListUnprocessedSignals(ctx, 1)
	if err != nil || len(rows) != 1 || WorkingMemoryScope(rows[0].Signal) != WorkingMemoryScope(sig) {
		t.Fatalf("legacy signal lost its conversation scope: %+v (%v)", rows, err)
	}
}
