package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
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
	store := NewMemoryStore()
	receptionist := DefaultReceptionistWithOptions(store, model, func(context.Context, contracts.Signal) ([]string, error) {
		return []string{"curated note"}, nil
	}, nil, ReceptionistOptions{WorkingMemory: w, AuthorizedOwnerID: "owner-1"})
	sig := workingSignal("lane-one")
	sig.Source = "web:cockpit"
	sig.Actor = "owner-1"
	sig.IsDirect = boolPointer(true)
	orchestrator, err := NewTwoLaneOrchestrator(store, TwoLaneConfig{}, receptionist, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	turn := 0
	run := func() error {
		turn++
		sig.EventID = fmt.Sprintf("turn-%d", turn)
		ctx := context.Background()
		if _, _, err := store.IngestPrioritySignal(ctx, sig); err != nil {
			t.Fatal(err)
		}
		claimed, err := orchestrator.StepLane(ctx, contracts.LaneInteractive, "worker")
		if !claimed {
			t.Fatalf("turn was not claimed: %v", err)
		}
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

func TestWorkingMemoryOnlyAppliesCommittedDecision(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w := newTestWorkingMemory(t, dir)
	store := &workingCommitStore{MemoryStore: NewMemoryStore(), commitErr: ErrLeaseLost}
	sig := workingSignal("retry")
	value := "Uncommitted follow-up"
	decision := TriageDecision{
		Decision: DecisionFastReply, TaskID: "missing-task",
		WorkingMemoryOps: []WorkingMemoryOp{{Op: "set", Key: "followup", Value: value, PromoteCandidate: true}},
	}
	checkingRetry := true
	model := workingModel(func(_ context.Context, req TriageRequest) (TriageDecision, error) {
		if checkingRetry && len(req.ContextNotes) != 0 {
			t.Fatalf("failed decision exposed to retry: %v", req.ContextNotes)
		}
		return decision, nil
	})
	receptionist := DefaultReceptionistWithOptions(store, model, nil, nil, ReceptionistOptions{WorkingMemory: w})
	o, err := NewTwoLaneOrchestrator(store, TwoLaneConfig{}, receptionist, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Minute)
	o.SetClock(func() time.Time { return now })
	seq, _, err := store.IngestPrioritySignal(ctx, sig)
	if err != nil {
		t.Fatal(err)
	}
	step := func(wantErr error) {
		t.Helper()
		claimed, err := o.StepLane(ctx, contracts.LaneInteractive, "worker")
		if !claimed || !errors.Is(err, wantErr) {
			t.Fatalf("step = %v, %v, want claimed with %v", claimed, err, wantErr)
		}
		now = now.Add(o.cfg.LeaseTTL + time.Minute)
	}
	assertEmpty := func(w *WorkingMemory) {
		t.Helper()
		events, err := w.ListSignalsSince(ctx, time.Time{})
		if note := w.notes(sig); note != "" || err != nil || len(events) != 0 {
			t.Fatalf("uncommitted memory = %q, events = %+v (%v)", note, events, err)
		}
	}
	step(ErrNotFound)
	assertEmpty(w)
	decision.Decision = DecisionIgnore
	step(ErrLeaseLost)
	assertEmpty(w)
	assertEmpty(newTestWorkingMemory(t, dir))

	store.commitErr = nil
	step(nil)
	events, err := w.ListSignalsSince(ctx, time.Time{})
	if err != nil || len(events) != 1 || events[0].Text != value {
		t.Fatalf("committed candidate = %+v (%v)", events, err)
	}

	// Re-executing an already processed signal must honor the store's
	// signal-ID deduplication even if the model returns different operations.
	checkingRetry = false
	decision.WorkingMemoryOps[0].Value = "Replay follow-up"
	if err := o.executeInteractive(ctx, "", StoredSignal{Seq: seq, Signal: sig}); err != nil {
		t.Fatal(err)
	}
	reloaded := newTestWorkingMemory(t, dir)
	for _, memory := range []*WorkingMemory{w, reloaded} {
		got, err := memory.ListSignalsSince(ctx, time.Time{})
		if err != nil || len(got) != 1 || got[0].ID != events[0].ID ||
			!got[0].EmittedAt.Equal(events[0].EmittedAt) || got[0].Text != value {
			t.Fatalf("replay changed candidate: %+v (%v)", got, err)
		}
	}
}

func TestWorkingMemoryLegacyCommitAndReplay(t *testing.T) {
	ctx := context.Background()
	w := newTestWorkingMemory(t, "")
	store := NewMemoryStore()
	sig := workingSignal("legacy-commit")
	if _, err := store.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	decision := TriageDecision{
		Decision: DecisionFastReply, TaskID: "missing",
		WorkingMemoryOps: []WorkingMemoryOp{{Op: "set", Key: "topic", Value: "Committed topic"}},
	}
	model := workingModel(func(context.Context, TriageRequest) (TriageDecision, error) {
		return decision, nil
	})
	engine := NewEngine(store, model, nil)
	engine.SetWorkingMemory(w)
	if committed, err := engine.handleTriageSignal(ctx, sig); committed || !errors.Is(err, ErrNotFound) || w.notes(sig) != "" {
		t.Fatalf("failed decision changed memory: committed=%v, err=%v, notes=%q", committed, err, w.notes(sig))
	}
	decision.Decision = DecisionIgnore
	if committed, err := engine.handleTriageSignal(ctx, sig); !committed || err != nil {
		t.Fatalf("commit = %v, %v", committed, err)
	}
	note := w.notes(sig)
	if !strings.Contains(note, "Committed topic") {
		t.Fatalf("commit did not apply working memory: %q", note)
	}
	decision.WorkingMemoryOps = []WorkingMemoryOp{{Op: "delete", Key: "topic"}}
	if committed, err := engine.handleTriageSignal(ctx, sig); committed || err != nil || w.notes(sig) != note {
		t.Fatalf("replay changed memory: committed=%v, err=%v, notes=%q", committed, err, w.notes(sig))
	}
}

type workingCommitStore struct {
	*MemoryStore
	commitErr error
}

func (s *workingCommitStore) CompleteLeasedSignal(ctx context.Context, seq int64, owner string, commit DecisionCommit, followUp *contracts.Signal) (bool, error) {
	if s.commitErr != nil {
		return false, s.commitErr
	}
	return s.MemoryStore.CompleteLeasedSignal(ctx, seq, owner, commit, followUp)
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
	sig.Lane = contracts.LaneBackend
	sig.EventKind = contracts.EventMessage
	if _, err := store.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	rows, err := store.ListUnprocessedSignals(ctx, 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("list legacy signals: %+v (%v)", rows, err)
	}
	got := rows[0].Signal
	if WorkingMemoryScope(got) != WorkingMemoryScope(sig) || got.Lane != sig.Lane || got.EventKind != sig.EventKind {
		t.Fatalf("legacy signal lost its conversation or routing metadata: %+v", got)
	}
	w := newTestWorkingMemory(t, "")
	setWorking(t, w, sig, WorkingMemoryOp{Key: "followup", Value: "Review the draft"})
	model := workingModel(func(_ context.Context, req TriageRequest) (TriageDecision, error) {
		if req.workingMemoryEnabled || len(req.ContextNotes) != 0 {
			t.Fatalf("backend signal accessed working memory: %+v", req)
		}
		return TriageDecision{Decision: DecisionIgnore, WorkingMemoryOps: []WorkingMemoryOp{
			{Op: "delete", Key: "followup"},
		}}, nil
	})
	decision, err := triageWithWorkingMemory(ctx, model, w, TriageRequest{Signal: got})
	if err != nil || len(decision.WorkingMemoryOps) != 0 {
		t.Fatalf("backend signal set working-memory operations: %+v (%v)", decision, err)
	}
}

type signalHistoryFunc func(context.Context, time.Time, int) ([]StoredSignal, error)

func (f signalHistoryFunc) ListProcessedSignalsSince(ctx context.Context, since time.Time, limit int) ([]StoredSignal, error) {
	return f(ctx, since, limit)
}

func TestWorkingMemoryDreamCutoff(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Now().UTC()
	now := cutoff
	w := newTestWorkingMemory(t, "")
	w.now = func() time.Time { return now }
	sig := workingSignal("dream-cutoff")
	history := NewMemoryStore()
	late := contracts.Signal{
		Source: "scheduler", EventID: "outcome", Kind: string(dreaming.SignalTaskOutcome),
		Payload: json.RawMessage(`{"statement":"Build passed."}`),
	}
	if _, err := history.IngestSignal(ctx, late); err != nil {
		t.Fatal(err)
	}
	firstRead := true
	interleaved := signalHistoryFunc(func(ctx context.Context, since time.Time, limit int) ([]StoredSignal, error) {
		rows, err := history.ListProcessedSignalsSince(ctx, since, limit)
		if firstRead {
			firstRead = false
			committed, err := history.CommitDecision(ctx, DecisionCommit{
				SignalSource: late.Source, SignalEventID: late.EventID, CommittedAt: cutoff.Add(time.Second),
			})
			if err != nil || !committed {
				t.Fatalf("commit interleaved outcome: %v, %v", committed, err)
			}
			now = cutoff.Add(2 * time.Second)
			setWorking(t, w, sig, WorkingMemoryOp{Key: "topic", Value: "Layout uses a grid.", PromoteCandidate: true})
		}
		return rows, err
	})
	store, err := memory.NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	engine, err := dreaming.NewEngine(store, NewStoreEpisodicSource(interleaved, w), dreaming.NewRuleConsolidator(), dreaming.EngineConfig{
		NowFunc: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := engine.Run(ctx, dreaming.RunOptions{Force: true, DreamRunID: "first"})
	if err != nil || first.Run.SignalsScanned != 0 || !first.Run.WatermarkTo.Equal(cutoff) {
		t.Fatalf("first dream crossed its cutoff: %+v (%v)", first, err)
	}
	second, err := engine.Run(ctx, dreaming.RunOptions{Force: true, DreamRunID: "second"})
	if err != nil || second.Run.SignalsScanned != 2 {
		t.Fatalf("second dream lost an interleaved event: %+v (%v)", second, err)
	}
	entries, err := store.ListActive(ctx, now)
	if err != nil || !slices.ContainsFunc(entries, func(entry contracts.MemoryEntry) bool {
		return entry.Kind == contracts.MemoryLesson && entry.Statement == "Build passed."
	}) {
		t.Fatalf("task outcome did not consolidate: %+v (%v)", entries, err)
	}
}

func TestWorkingMemoryDreamPrivateCorrection(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	scope := WorkingMemoryScope(workingSignal("private-correction"))
	store, err := memory.NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	entry, err := store.Upsert(ctx, contracts.MemoryEntry{
		Scope: scope, Kind: contracts.MemoryPreference, Statement: "Theme is blue.", Source: contracts.MemorySourceHumanEdit,
	})
	if err != nil {
		t.Fatal(err)
	}
	history := NewMemoryStore()
	sig := contracts.Signal{Source: "web", EventID: "correction", Kind: string(dreaming.SignalUserCorrection)}
	sig.Payload, err = json.Marshal(map[string]string{"scope": " \t" + scope + "\n", "statement": "Theme is green."})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := history.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	if committed, err := history.CommitDecision(ctx, DecisionCommit{
		SignalSource: sig.Source, SignalEventID: sig.EventID, CommittedAt: now,
	}); err != nil || !committed {
		t.Fatalf("commit private correction: %v, %v", committed, err)
	}

	publicEvent := dreaming.EpisodicEvent{
		ID: "public-outcome", Kind: dreaming.SignalTaskOutcome, Scope: "general",
		Text: "Build passed.", EmittedAt: now,
	}
	publicCalls := 0
	public := dreamConsolidatorFunc(func(_ context.Context, input dreaming.ConsolidationInput) (dreaming.ConsolidationPlan, error) {
		publicCalls++
		if len(input.Signals) != 1 || input.Signals[0].ID != publicEvent.ID || len(input.ActiveEntries) != 0 {
			t.Fatal("private correction reached the public consolidator")
		}
		return dreaming.ConsolidationPlan{}, nil
	})
	engine, err := dreaming.NewEngine(store, NewStoreEpisodicSource(history, dreaming.NewStaticEpisodicSource(publicEvent)), public, dreaming.EngineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Run(ctx, dreaming.RunOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if publicCalls != 1 {
		t.Fatalf("public consolidator called %d times", publicCalls)
	}
	if !slices.ContainsFunc(result.Proposals, func(p contracts.ImprovementProposal) bool {
		return p.Target == "memory:"+entry.ID && p.Tier == contracts.TierHumanApproval && !p.Applied &&
			slices.Contains(p.Evidence, "working-memory-private") && strings.Contains(p.Diff, "Theme is green.")
	}) {
		t.Fatalf("private correction did not reach governance: %+v", result.Proposals)
	}
	entries, err := store.ListActive(ctx, now)
	if err != nil || len(entries) != 1 || entries[0].ID != entry.ID || entries[0].Statement != entry.Statement {
		t.Fatalf("private human edit changed: %+v (%v)", entries, err)
	}
}

func TestSQLDreamPollIncludesTransactionCommittedAfterCutoff(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "queue.db")
	reader, _, err := OpenDatabase(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	writer, _, err := OpenDatabase(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	store, err := NewSQLStore(reader)
	if err != nil {
		t.Fatal(err)
	}
	signal := contracts.Signal{Source: "test", EventID: "late", Kind: "policy_request", Payload: json.RawMessage(`{"statement":"Require approval."}`)}
	if _, err := store.IngestSignal(ctx, signal); err != nil {
		t.Fatal(err)
	}
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	processedAt := time.Now().UTC()
	cutoff := processedAt.Add(time.Second)
	source := NewStoreEpisodicSource(store).(dreaming.BoundedEpisodicSource)
	poll := func(from, through time.Time, want int) {
		t.Helper()
		events, err := source.ListSignalsThrough(ctx, from, through)
		if err != nil || len(events) != want || (want > 0 && events[0].Kind != dreaming.SignalPolicyRequest) {
			t.Fatalf("poll returned %+v (%v), want %d policy requests", events, err, want)
		}
	}
	poll(time.Time{}, cutoff, 0)
	if _, err := tx.ExecContext(ctx, `UPDATE signals SET processed_at = $1 WHERE event_id = $2`, processedAt, signal.EventID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	next := cutoff.Add(time.Minute)
	poll(cutoff, next, 1)
	poll(cutoff, next, 1) // Retry before watermark commit.
	poll(next, next.Add(time.Minute), 0)
}
