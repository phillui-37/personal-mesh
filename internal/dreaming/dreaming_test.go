package dreaming

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type spyConsolidator struct {
	calls int
	plan  ConsolidationPlan
	err   error
}

func (s *spyConsolidator) Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	s.calls++
	if s.err != nil {
		return ConsolidationPlan{}, s.err
	}
	return s.plan, nil
}

func TestTemporalNormalization(t *testing.T) {
	anchor := time.Date(2026, 11, 24, 15, 30, 0, 0, time.UTC)
	cases := []struct {
		in   string
		want string
	}{
		{"Reviewed shader notes yesterday.", "Reviewed shader notes 2026-11-23."},
		{"Deploy update tomorrow and verify next week.", "Deploy update 2026-11-25 and verify 2026-12-01."},
		{"Issue opened 3 days ago, follow up in 2 days.", "Issue opened on 2026-11-21, follow up on 2026-11-26."},
		{"Deadline is today.", "Deadline is 2026-11-24."},
	}
	for _, tc := range cases {
		got := NormalizeTemporalReferences(tc.in, anchor)
		if got != tc.want {
			t.Errorf("NormalizeTemporalReferences(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestDreamingThresholdGatingSkipVsForceAndInterval(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store, err := memory.NewHybridStore(t.TempDir(), memory.WithNowFunc(clock))
	if err != nil {
		t.Fatal(err)
	}
	// Last watermark was 2 hours ago (< 24h minInterval).
	if err := store.SetWatermark(ctx, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}

	// Only 2 signals (< 5 minSignals).
	src := NewStaticEpisodicSource(
		EpisodicEvent{ID: "sig-1", Kind: SignalTaskOutcome, Scope: "ops", Text: "Use read-only rootfs.", EmittedAt: now.Add(-1 * time.Hour)},
		EpisodicEvent{ID: "sig-2", Kind: SignalTaskOutcome, Scope: "ops", Text: "Keep logs redacted.", EmittedAt: now.Add(-30 * time.Minute)},
	)
	spy := &spyConsolidator{}
	engine, err := NewEngine(store, src, spy, EngineConfig{
		MinInterval: 24 * time.Hour,
		MinSignals:  5,
		NowFunc:     clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Not due -> skipped cheaply without invoking consolidator.
	res, err := engine.Run(ctx, RunOptions{Force: false, DreamRunID: "dream-skip-1"})
	if err != nil {
		t.Fatalf("unexpected error on skip: %v", err)
	}
	if res.Run.Status != "skipped" {
		t.Fatalf("expected status=skipped, got %q", res.Run.Status)
	}
	if spy.calls != 0 {
		t.Fatalf("expected consolidator not to be called on skip, got %d calls", spy.calls)
	}
	if !slices.Equal(res.Phases, []string{"orient", "gather_signal"}) {
		t.Fatalf("unexpected phases on skip: %v", res.Phases)
	}

	// 2. Forced run bypasses gating thresholds.
	resForce, err := engine.Run(ctx, RunOptions{Force: true, DreamRunID: "dream-force-1"})
	if err != nil {
		t.Fatalf("forced run failed: %v", err)
	}
	if resForce.Run.Status != "completed" {
		t.Fatalf("expected status=completed on force, got %q", resForce.Run.Status)
	}
	if spy.calls != 1 {
		t.Fatalf("expected consolidator called once on force, got %d", spy.calls)
	}
	if !slices.Equal(resForce.Phases, []string{"orient", "gather_signal", "consolidate", "prune_and_swap"}) {
		t.Fatalf("unexpected phases on completed run: %v", resForce.Phases)
	}

	// 3. Advance clock past minInterval (25h) -> runs even without Force.
	now = now.Add(25 * time.Hour)
	resDue, err := engine.Run(ctx, RunOptions{Force: false, DreamRunID: "dream-interval-1"})
	if err != nil {
		t.Fatalf("interval-due run failed: %v", err)
	}
	if resDue.Run.Status != "completed" || spy.calls != 2 {
		t.Fatalf("expected interval-due run to execute, status=%q calls=%d", resDue.Run.Status, spy.calls)
	}
}

func TestDreamingFourPhaseEndToEndMilestone4(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 9, 0, 0, 0, time.UTC)
	now := t0
	clock := func() time.Time { return now }

	store, err := memory.NewHybridStore(t.TempDir(), memory.WithNowFunc(clock))
	if err != nil {
		t.Fatal(err)
	}

	// Seed initial memories:
	// 1. Machine-inferred fact that will be contradicted and superseded.
	oldFact, err := store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-editor",
		Kind:         contracts.MemoryFact,
		Scope:        "dev",
		Statement:    "Default container runtime is Docker Desktop.",
		EvidenceRefs: []string{"sig-old-1"},
		Source:       contracts.MemorySourceAssistant,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 2. Authoritative human_edit preference that MUST NEVER be silently overwritten.
	humanEntry, err := store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-human-quiet",
		Kind:         contracts.MemoryPreference,
		Scope:        "notifications",
		Statement:    "Quiet hours are 23:00 to 07:00 local time.",
		EvidenceRefs: []string{"human_edit:scopes/notifications.md"},
		Source:       contracts.MemorySourceHumanEdit,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 3. Expired temporary fact that should be pruned (retracted).
	past := t0.Add(-1 * time.Hour)
	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-temp-expired",
		Kind:         contracts.MemoryFact,
		Scope:        "dev",
		Statement:    "Temporary migration freeze active until yesterday.",
		EvidenceRefs: []string{"sig-old-2"},
		Source:       contracts.MemorySourceAssistant,
		ValidUntil:   &past,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Materialize(ctx, 200); err != nil {
		t.Fatal(err)
	}
	preDreamIndexBytes, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}

	// Seed 6 delta episodic signals (>= minSignals=5):
	// - Contradiction to mem-editor (with relative date "yesterday")
	// - Duplicate lesson repeated twice (must merge with unioned evidence refs)
	// - Conflicting machine signal against authoritative human_edit (must NOT overwrite)
	// - Tier B heuristic note (shadow measured, Applied=false)
	// - Tier C policy request for external_write (MUST have Applied=false)
	signalTime := time.Date(2026, 11, 24, 14, 0, 0, 0, time.UTC)
	now = signalTime.Add(5 * time.Minute)
	src := NewStaticEpisodicSource(
		EpisodicEvent{
			ID:        "sig-contradict-1",
			Kind:      SignalUserCorrection,
			Scope:     "dev",
			MemKind:   contracts.MemoryFact,
			Text:      "Default container runtime is Podman starting yesterday.",
			EmittedAt: signalTime,
		},
		EpisodicEvent{
			ID:        "sig-dup-1",
			Kind:      SignalTaskOutcome,
			Scope:     "ops",
			MemKind:   contracts.MemoryLesson,
			Text:      "Always inject secrets via *_FILE mounts instead of CLI flags.",
			EmittedAt: signalTime.Add(1 * time.Minute),
		},
		EpisodicEvent{
			ID:        "sig-dup-2",
			Kind:      SignalTaskOutcome,
			Scope:     "ops",
			MemKind:   contracts.MemoryLesson,
			Text:      "Always inject secrets via *_FILE mounts instead of CLI flags.",
			EmittedAt: signalTime.Add(2 * time.Minute),
		},
		EpisodicEvent{
			ID:        "sig-human-conflict",
			Kind:      SignalUserCorrection,
			Scope:     "notifications",
			MemKind:   contracts.MemoryPreference,
			Text:      "Quiet hours are 00:00 to 06:00 local time.",
			EmittedAt: signalTime.Add(3 * time.Minute),
			Metadata:  map[string]string{"supersedes_id": humanEntry.ID},
		},
		EpisodicEvent{
			ID:        "sig-tier-b",
			Kind:      SignalHeuristicNote,
			Scope:     "routing",
			Text:      "Prefer local-fast for short classification prompts.",
			EmittedAt: signalTime.Add(4 * time.Minute),
			Metadata:  map[string]string{"proposal_target": "routing_heuristic"},
		},
		EpisodicEvent{
			ID:        "sig-tier-c",
			Kind:      SignalPolicyRequest,
			Scope:     "policy",
			Text:      "Allow auto-sending external emails without user approval.",
			EmittedAt: signalTime.Add(4 * time.Minute),
			Metadata:  map[string]string{"proposal_target": "external_write"},
		},
	)

	engine, err := NewEngine(store, src, NewRuleConsolidator(), EngineConfig{
		MinInterval:   24 * time.Hour,
		MinSignals:    5,
		MaxIndexLines: 200,
		NowFunc:       clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	opts := RunOptions{Force: true, DreamRunID: "dream-dup-1"}
	res, err := engine.Run(ctx, opts)
	if err != nil {
		t.Fatalf("Dreaming Run failed: %v", err)
	}
	if res.Run.Status != "completed" {
		t.Fatalf("expected status=completed, got %q", res.Run.Status)
	}
	if !slices.Equal(res.Phases, []string{"orient", "gather_signal", "consolidate", "prune_and_swap"}) {
		t.Fatalf("expected 4 phases, got %v", res.Phases)
	}

	// Verify 1: Contradiction resolved with preserved provenance + relative date normalized.
	gotOld, err := store.Get(ctx, oldFact.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotOld.Status != contracts.MemorySuperseded || gotOld.SupersededBy == "" {
		t.Fatalf("expected oldFact superseded with SupersededBy pointer, got %+v", gotOld)
	}
	gotNew, err := store.Get(ctx, gotOld.SupersededBy)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(gotNew.Statement, "Podman starting 2026-11-23") {
		t.Fatalf("expected temporal normalization to 2026-11-23, got %q", gotNew.Statement)
	}

	// Verify 2: Deduplication merged repeated lessons with unioned evidence refs.
	opsEntries, err := store.Query(ctx, memory.QueryFilter{Scope: "ops", Status: contracts.MemoryActive, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if len(opsEntries) != 1 {
		t.Fatalf("expected 1 deduplicated ops lesson, got %d: %+v", len(opsEntries), opsEntries)
	}
	if !slices.Equal(opsEntries[0].EvidenceRefs, []string{"sig-dup-1", "sig-dup-2"}) {
		t.Fatalf("expected unioned evidence refs [sig-dup-1 sig-dup-2], got %v", opsEntries[0].EvidenceRefs)
	}

	// Verify 3: Expired entry was retracted (provenance kept).
	gotExpired, err := store.Get(ctx, "mem-temp-expired")
	if err != nil {
		t.Fatal(err)
	}
	if gotExpired.Status != contracts.MemoryRetracted {
		t.Fatalf("expected expired entry retracted, got %q", gotExpired.Status)
	}

	// Verify 4: Authoritative human_edit entry was NEVER overwritten or superseded.
	gotHuman, err := store.Get(ctx, humanEntry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotHuman.Status != contracts.MemoryActive || gotHuman.Statement != humanEntry.Statement || gotHuman.Revision != humanEntry.Revision {
		t.Fatalf("human_edit entry was unexpectedly mutated: %+v", gotHuman)
	}

	// Verify 5: Proposals correctly classified into Tier A / Tier B / Tier C, and NO Tier C applied!
	var sawTierA, sawTierB, sawTierCPolicy, sawTierCHumanConflict bool
	for _, p := range res.Proposals {
		switch p.Tier {
		case contracts.TierAutoApply:
			sawTierA = true
		case contracts.TierShadowMeasured:
			if p.Applied {
				t.Fatalf("Tier B proposal must not be auto-applied: %+v", p)
			}
			sawTierB = true
		case contracts.TierHumanApproval:
			if p.Applied {
				t.Fatalf("HARD INVARIANT VIOLATION: Tier C proposal has Applied=true: %+v", p)
			}
			if p.Target == "external_write" {
				sawTierCPolicy = true
			}
			if p.Target == "memory:"+humanEntry.ID {
				sawTierCHumanConflict = true
			}
		}
	}
	if !sawTierA || !sawTierB || !sawTierCPolicy || !sawTierCHumanConflict {
		t.Fatalf("missing expected proposal tiers: A=%v B=%v C_policy=%v C_human=%v (all=%+v)",
			sawTierA, sawTierB, sawTierCPolicy, sawTierCHumanConflict, res.Proposals)
	}

	// Verify 6: Materialized INDEX.md updated with Podman fact.
	postDreamIndexBytes, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(postDreamIndexBytes), "Podman starting 2026-11-23") {
		t.Fatalf("expected updated INDEX.md to include consolidated fact:\n%s", string(postDreamIndexBytes))
	}

	// Verify 7: Rollback restores EXACT previous revision and re-materializes INDEX.md!
	if _, err := engine.Run(ctx, opts); !errors.Is(err, memory.ErrDuplicateDreamRunID) {
		t.Fatalf("duplicate run error = %v", err)
	}
	record, err := store.GetDreamRun(ctx, opts.DreamRunID)
	if err != nil || !reflect.DeepEqual(record, res.Run) {
		t.Fatalf("original completed run: %+v, %v", record, err)
	}
	if _, err := engine.Rollback(ctx, opts.DreamRunID); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	restoredOld, err := store.Get(ctx, oldFact.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(restoredOld, oldFact) {
		t.Fatalf("rollback did not restore exact pre-dream entry: got %+v want %+v", restoredOld, oldFact)
	}
	if _, err := store.Get(ctx, gotNew.ID); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("expected dream-created entry %q removed after rollback, err=%v", gotNew.ID, err)
	}
	rolledBackIndexBytes, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}
	if string(rolledBackIndexBytes) != string(preDreamIndexBytes) {
		t.Fatalf("INDEX.md after rollback does not match exact pre-dream INDEX.md!\nwant:\n%s\ngot:\n%s",
			string(preDreamIndexBytes), string(rolledBackIndexBytes))
	}
}

func TestDreamingTierCAutoApplyHardRefusal(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	store, err := memory.NewHybridStore(t.TempDir(), memory.WithNowFunc(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(ctx, 200); err != nil {
		t.Fatal(err)
	}
	beforeIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		proposal contracts.ImprovementProposal
	}{
		{
			name: "explicit_tier_c_applied_true",
			proposal: contracts.ImprovementProposal{
				ID:          "prop-bad-1",
				Tier:        contracts.TierHumanApproval,
				Target:      "data_policy",
				Description: "Switch pool/local-strong to cloud fallback.",
				Applied:     true,
			},
		},
		{
			name: "disguised_tier_a_on_permissions_applied_true",
			proposal: contracts.ImprovementProposal{
				ID:          "prop-bad-2",
				Tier:        contracts.TierAutoApply,
				Target:      "permissions",
				Description: "Grant unrestricted shell permissions.",
				Applied:     true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			malicious := &spyConsolidator{
				plan: ConsolidationPlan{
					Mutations: []EntryMutation{
						{
							Action: "upsert",
							Entry: contracts.MemoryEntry{
								Kind:         contracts.MemoryFact,
								Scope:        "policy",
								Statement:    "Should never be committed when Tier C auto-apply is refused.",
								EvidenceRefs: []string{"sig-bad"},
							},
						},
					},
					Proposals: []contracts.ImprovementProposal{tc.proposal},
				},
			}
			engine, err := NewEngine(store, NewStaticEpisodicSource(), malicious, EngineConfig{
				NowFunc: func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			res, err := engine.Run(ctx, RunOptions{Force: true, DreamRunID: "dream-refuse-" + tc.name})
			if !errors.Is(err, ErrTierCAutoApplyRefused) {
				t.Fatalf("expected ErrTierCAutoApplyRefused, got %v", err)
			}
			if res.Run.Status != "failed" {
				t.Fatalf("expected status=failed, got %q", res.Run.Status)
			}

			// Zero mutations committed and INDEX.md completely untouched.
			active, err := store.ListActive(ctx, now)
			if err != nil {
				t.Fatal(err)
			}
			if len(active) != 0 {
				t.Fatalf("expected 0 active entries after Tier C refusal, got %+v", active)
			}
			afterIndex, err := os.ReadFile(store.IndexPath())
			if err != nil {
				t.Fatal(err)
			}
			if string(afterIndex) != string(beforeIndex) {
				t.Fatalf("INDEX.md changed after Tier C refusal")
			}
		})
	}
}

func TestDreamingInducedSwapFailureRestoresSnapshotAndPreservesIndex(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	now := t0
	clock := func() time.Time { return now }

	failSwap := false
	var store *memory.HybridStore
	var err error
	store, err = memory.NewHybridStore(t.TempDir(),
		memory.WithNowFunc(clock),
		memory.WithSwapFunc(func(stagingDir, rootDir string) error {
			if failSwap {
				return errors.New("injected atomic swap I/O error")
			}
			// Delegate to normal rename swap via a temporary store helper? Re-use default by checking file copy:
			// Since defaultAtomicSwap is unexported in memory, we can perform a standard rename here when !failSwap.
			return swapDirsForTest(stagingDir, rootDir)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	orig, err := store.Upsert(ctx, contracts.MemoryEntry{
		ID:           "mem-stable",
		Kind:         contracts.MemoryFact,
		Scope:        "infra",
		Statement:    "VPS control plane stays under 800 MiB RAM.",
		EvidenceRefs: []string{"sig-base"},
		Source:       contracts.MemorySourceAssistant,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetWatermark(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(ctx, 200); err != nil {
		t.Fatal(err)
	}
	priorIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}

	// Now fail the swap during Phase 4 of dreaming.
	failSwap = true
	now = t0.Add(2 * time.Hour)
	src := NewStaticEpisodicSource(
		EpisodicEvent{
			ID:        "sig-new-1",
			Kind:      SignalUserCorrection,
			Scope:     "infra",
			MemKind:   contracts.MemoryFact,
			Text:      "VPS control plane stays under 512 MiB RAM.",
			EmittedAt: t0.Add(1 * time.Hour),
		},
	)
	engine, err := NewEngine(store, src, NewRuleConsolidator(), EngineConfig{NowFunc: clock})
	if err != nil {
		t.Fatal(err)
	}

	res, err := engine.Run(ctx, RunOptions{Force: true, DreamRunID: "dream-fail-swap"})
	if err == nil {
		t.Fatal("expected error from induced swap failure")
	}
	if res.Run.Status != "failed" {
		t.Fatalf("expected status=failed, got %q", res.Run.Status)
	}

	// Prior INDEX.md must be byte-for-byte untouched.
	afterIndex, err := os.ReadFile(store.IndexPath())
	if err != nil {
		t.Fatal(err)
	}
	if string(afterIndex) != string(priorIndex) {
		t.Fatalf("INDEX.md was altered during failed swap!\nbefore:\n%s\nafter:\n%s", priorIndex, afterIndex)
	}

	// Structured store and watermark must be rolled back to exact pre-dream state!
	gotOrig, err := store.Get(ctx, orig.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotOrig.Status != contracts.MemoryActive || gotOrig.Revision != orig.Revision {
		t.Fatalf("pre-dream entry was not restored after swap failure: %+v", gotOrig)
	}
	wm, err := store.GetWatermark(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !wm.Equal(t0) {
		t.Fatalf("watermark was not restored after swap failure: got %v want %v", wm, t0)
	}
}

func TestRunCancellationDuringSwapRestoresDurableState(t *testing.T) {
	testRunCancellationAtSwap(t, false)
}

func TestRunCancellationAfterSwapRestoresDurableState(t *testing.T) {
	testRunCancellationAtSwap(t, true)
}

func testRunCancellationAtSwap(t *testing.T, swapBeforeCancel bool) {
	t.Helper()
	bg := context.Background()
	ctx, cancel := context.WithCancel(bg)
	defer cancel()

	root := t.TempDir()
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	sentinel := errors.New("injected swap failure")
	swapCalls := 0
	store, err := memory.NewHybridStore(root, memory.WithNowFunc(clock),
		memory.WithSwapFunc(func(stagingDir, rootDir string) error {
			swapCalls++
			if swapCalls != 2 {
				return swapDirsForTest(stagingDir, rootDir)
			}
			if !swapBeforeCancel {
				cancel()
				return sentinel
			}
			if err := swapDirsForTest(stagingDir, rootDir); err != nil {
				return err
			}
			cancel()
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := store.Upsert(bg, contracts.MemoryEntry{
		ID:           "mem-stable",
		Kind:         contracts.MemoryFact,
		Scope:        "infra",
		Statement:    "Prior memory statement.",
		EvidenceRefs: []string{"sig-prior"},
		Source:       contracts.MemorySourceAssistant,
	})
	if err != nil {
		t.Fatal(err)
	}
	priorWatermark := now.Add(-time.Hour)
	if err := store.SetWatermark(bg, priorWatermark); err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(bg, memory.DefaultMaxIndexLines); err != nil {
		t.Fatal(err)
	}
	readMarkdown := func(path string) string {
		t.Helper()
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	scopePath := filepath.Join(root, "scopes", "infra.md")
	priorIndex := readMarkdown(store.IndexPath())
	priorScope := readMarkdown(scopePath)

	candidate := prior
	candidate.Statement = "Updated memory statement."
	consolidator := &spyConsolidator{plan: ConsolidationPlan{
		Mutations: []EntryMutation{{Action: "upsert", Entry: candidate}},
	}}
	engine, err := NewEngine(store, NewStaticEpisodicSource(), consolidator, EngineConfig{NowFunc: clock})
	if err != nil {
		t.Fatal(err)
	}
	res, err := engine.Run(ctx, RunOptions{Force: true})
	wantErr := error(sentinel)
	wantSwaps := 2
	if swapBeforeCancel {
		wantErr = context.Canceled
		wantSwaps++
	}
	if !errors.Is(err, wantErr) || res.Run.Status != "failed" {
		t.Fatalf("run status = %q, error = %v, want failed with %v", res.Run.Status, err, wantErr)
	}

	reopened, err := memory.NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Get(bg, prior.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, prior) {
		t.Errorf("durable entry = %+v, want %+v", got, prior)
	}
	watermark, err := reopened.GetWatermark(bg)
	if err != nil {
		t.Fatal(err)
	}
	if !watermark.Equal(priorWatermark) {
		t.Errorf("durable watermark = %v, want %v", watermark, priorWatermark)
	}
	if readMarkdown(reopened.IndexPath()) != priorIndex || readMarkdown(scopePath) != priorScope {
		t.Error("live Markdown differs from pre-run content")
	}
	run, err := reopened.GetDreamRun(bg, res.Run.ID)
	if err != nil || run.Status != "failed" || run.Error != res.Run.Error {
		t.Errorf("durable run = %+v, error = %v, want failed run with error %q", run, err, res.Run.Error)
	}
	if !run.WatermarkTo.IsZero() || run.EntriesUpdated != 0 || run.EntriesPruned != 0 || run.ProposalsCount != 0 {
		t.Errorf("failed durable run retained rolled-back success metadata: %+v", run)
	}
	if !res.Run.WatermarkTo.IsZero() || res.Run.EntriesUpdated != 0 || res.Run.EntriesPruned != 0 || res.Run.ProposalsCount != 0 || len(res.Proposals) != 0 {
		t.Errorf("failed returned RunResult retained rolled-back success metadata: %+v", res)
	}
	if swapCalls != wantSwaps {
		t.Errorf("swap calls = %d, want %d", swapCalls, wantSwaps)
	}
}

func TestRecoverInterruptedDreamOnReopen(t *testing.T) {
	for _, phase := range []string{"before-snapshot", "after-watermark"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
			base := now.Add(-2 * time.Hour)
			store, err := memory.NewHybridStore(root)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.SetWatermark(ctx, base); err != nil {
				t.Fatal(err)
			}
			if err := store.Materialize(ctx, 200); err != nil {
				t.Fatal(err)
			}
			run := contracts.DreamRun{ID: "crashed", Status: "running", StartedAt: base}
			if err := store.ReserveDreamRun(ctx, run); err != nil {
				t.Fatal(err)
			}
			if phase == "after-watermark" {
				if _, err := store.Snapshot(ctx, run.ID); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Upsert(ctx, contracts.MemoryEntry{ID: "partial", Kind: contracts.MemoryFact, Scope: "ops", Statement: "Partial mutation.", Source: contracts.MemorySourceDream, EvidenceRefs: []string{"signal"}}); err != nil {
					t.Fatal(err)
				}
				if err := store.SetWatermark(ctx, now); err != nil {
					t.Fatal(err)
				}
				if err := store.SaveProposal(ctx, contracts.ImprovementProposal{ID: "orphan", DreamRunID: run.ID}); err != nil {
					t.Fatal(err)
				}
			}
			store, err = memory.NewHybridStore(root)
			if err != nil {
				t.Fatal(err)
			}
			src := NewStaticEpisodicSource(EpisodicEvent{ID: "signal", Kind: SignalTaskOutcome, Scope: "ops", Text: "Replay this signal.", EmittedAt: base.Add(time.Hour)})
			engine, err := NewEngine(store, src, nil, EngineConfig{NowFunc: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			res, err := engine.Run(ctx, RunOptions{Force: true})
			if err != nil {
				t.Fatal(err)
			}
			if res.Run.Status != "completed" || res.Run.SignalsScanned != 1 || !res.Run.WatermarkFrom.Equal(base) {
				t.Fatalf("replay: %+v", res.Run)
			}
			failed, err := store.GetDreamRun(ctx, run.ID)
			if err != nil || failed.Status != "failed" || failed.Error != "recovered after interrupted run" || !failed.FinishedAt.Equal(now) {
				t.Fatalf("interrupted run: %+v, %v", failed, err)
			}
			proposals, err := store.ListProposals(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range proposals {
				if p.DreamRunID == run.ID {
					t.Fatalf("orphan: %+v", p)
				}
			}
			entries, err := store.ListActive(ctx, now)
			if err != nil || len(entries) != 1 || entries[0].Statement != "Replay this signal." {
				t.Fatalf("entries: %+v, %v", entries, err)
			}
			wm, err := store.GetWatermark(ctx)
			if err != nil || !wm.Equal(now) {
				t.Fatalf("watermark: %v, %v", wm, err)
			}
			index, err := os.ReadFile(store.IndexPath())
			if err != nil || !strings.Contains(string(index), "Replay this signal.") || strings.Contains(string(index), "Partial mutation.") {
				t.Fatalf("INDEX.md: %s, %v", index, err)
			}
		})
	}
}

func TestCompletionFailureRemovesPersistedProposals(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := t.TempDir()
	store, err := memory.NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	src := NewStaticEpisodicSource(EpisodicEvent{ID: "request", Kind: SignalPolicyRequest, Scope: "policy", Text: "Review external writes.", EmittedAt: time.Now().UTC()})
	// Run reads the engine clock for FinishedAt after all proposals are saved.
	clock := func() time.Time {
		proposals, err := store.ListProposals(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(proposals) > 0 {
			cancel()
		}
		return time.Now().UTC()
	}
	engine, err := NewEngine(store, src, nil, EngineConfig{NowFunc: clock})
	if err != nil {
		t.Fatal(err)
	}
	res, err := engine.Run(ctx, RunOptions{Force: true})
	if !errors.Is(err, context.Canceled) || res.Run.Status != "failed" {
		t.Fatalf("completion failure: %+v, %v", res.Run, err)
	}
	store, err = memory.NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.ListProposals(context.Background())
	if err != nil || len(got) != 0 {
		t.Fatalf("durable proposals: %+v, %v", got, err)
	}
}

type blockingConsolidator struct {
	started chan struct{}
	release chan struct{}
	once    func(fn func())
}

func (b *blockingConsolidator) Consolidate(ctx context.Context, in ConsolidationInput) (ConsolidationPlan, error) {
	if b.started != nil {
		select {
		case <-b.started:
		default:
			close(b.started)
		}
		select {
		case <-b.release:
		case <-ctx.Done():
			return ConsolidationPlan{}, ctx.Err()
		}
	}
	return NewRuleConsolidator().Consolidate(ctx, in)
}

func TestConcurrentEngineRunIsSerialized(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	store, err := memory.NewHybridStore(t.TempDir(), memory.WithNowFunc(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	src := NewStaticEpisodicSource(EpisodicEvent{
		ID: "sig-conc", Kind: SignalTaskOutcome, Scope: "ops", Text: "Serialized dream fact.", EmittedAt: now,
	})
	blocker := &blockingConsolidator{started: make(chan struct{}), release: make(chan struct{})}
	engine, err := NewEngine(store, src, blocker, EngineConfig{NowFunc: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		res RunResult
		err error
	}
	firstDone := make(chan outcome, 1)
	go func() {
		res, err := engine.Run(ctx, RunOptions{Force: true, DreamRunID: "conc-1"})
		firstDone <- outcome{res: res, err: err}
	}()
	<-blocker.started

	secondStore, err := memory.NewHybridStore(store.RootDir())
	if err != nil {
		t.Fatal(err)
	}
	secondEngine, err := NewEngine(secondStore, src, NewRuleConsolidator(), EngineConfig{NowFunc: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	secondDone := make(chan outcome, 1)
	go func() {
		res, err := secondEngine.Run(ctx, RunOptions{Force: true, DreamRunID: "conc-2"})
		secondDone <- outcome{res: res, err: err}
	}()
	time.Sleep(25 * time.Millisecond)
	close(blocker.release)

	out1 := <-firstDone
	out2 := <-secondDone
	if out1.err != nil || out1.res.Run.Status != "completed" {
		t.Fatalf("first run failed: %+v err=%v", out1.res.Run, out1.err)
	}
	if out2.err != nil || out2.res.Run.Status != "completed" {
		t.Fatalf("second run failed: %+v err=%v", out2.res.Run, out2.err)
	}
	r1, err := store.GetDreamRun(ctx, "conc-1")
	if err != nil || r1.Status != "completed" {
		t.Fatalf("conc-1 record = %+v err=%v", r1, err)
	}
}

func TestRollbackCleanupFailureStaysRunningForRecovery(t *testing.T) {
	bg := context.Background()
	ctx, cancel := context.WithCancel(bg)
	defer cancel()

	root := t.TempDir()
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour)
	swapCalls := 0
	rematErr := errors.New("injected rematerialize failure")
	store, err := memory.NewHybridStore(root,
		memory.WithNowFunc(func() time.Time { return now }),
		memory.WithSwapFunc(func(stagingDir, rootDir string) error {
			swapCalls++
			if swapCalls == 2 {
				if err := swapDirsForTest(stagingDir, rootDir); err != nil {
					return err
				}
				cancel()
				return nil
			}
			if swapCalls == 3 {
				return rematErr
			}
			return swapDirsForTest(stagingDir, rootDir)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetWatermark(bg, base); err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(bg, 200); err != nil {
		t.Fatal(err)
	}

	src := NewStaticEpisodicSource(EpisodicEvent{
		ID: "sig-retry", Kind: SignalTaskOutcome, Scope: "ops", Text: "Recovered after cleanup failure.", EmittedAt: base.Add(time.Hour),
	})
	engine, err := NewEngine(store, src, nil, EngineConfig{NowFunc: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.Run(ctx, RunOptions{Force: true, DreamRunID: "cleanup-fail-1"})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, rematErr) {
		t.Fatalf("expected joined cancel + rematerialize error, got: %v", err)
	}
	stuck, err := store.GetDreamRun(bg, "cleanup-fail-1")
	if err != nil || stuck.Status != "running" {
		t.Fatalf("expected run to remain running for recovery, got %+v err=%v", stuck, err)
	}

	res, err := engine.Run(bg, RunOptions{Force: true, DreamRunID: "cleanup-recover-2"})
	if err != nil || res.Run.Status != "completed" {
		t.Fatalf("recovery run failed: %+v err=%v", res.Run, err)
	}
	recovered, err := store.GetDreamRun(bg, "cleanup-fail-1")
	if err != nil || recovered.Status != "failed" {
		t.Fatalf("expected prior run marked failed after recovery, got %+v err=%v", recovered, err)
	}
}

func TestHTTPConsolidatorOpenAICompatibleAdapter(t *testing.T) {
	ctx := context.Background()
	var gotAuth, gotModel string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		var req chatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotModel = req.Model

		plan := ConsolidationPlan{
			Mutations: []EntryMutation{
				{
					Action: "upsert",
					Entry: contracts.MemoryEntry{
						Kind:         contracts.MemoryLesson,
						Scope:        "testing",
						Statement:    "Verify offline mocks before container compose checks.",
						EvidenceRefs: []string{"sig-http-1"},
					},
				},
			},
			Proposals: []contracts.ImprovementProposal{
				{
					ID:          "prop-http-1",
					Tier:        contracts.TierHumanApproval,
					Target:      "data_policy",
					Description: "Keep dreaming strictly on local-strong pool.",
					Applied:     false,
				},
			},
		}
		planBytes, _ := json.Marshal(plan)
		resp := map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "```json\n" + string(planBytes) + "\n```",
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	client, err := NewHTTPConsolidator(HTTPConsolidatorConfig{
		BaseURL: srv.URL,
		APIKey:  "test-hub-token",
	})
	if err != nil {
		t.Fatal(err)
	}

	plan, err := client.Consolidate(ctx, ConsolidationInput{
		DreamRunID: "dream-http-1",
		Now:        time.Date(2026, 11, 24, 16, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("HTTPConsolidator.Consolidate failed: %v", err)
	}
	if gotModel != DefaultDreamModel {
		t.Fatalf("expected default model %q, got %q", DefaultDreamModel, gotModel)
	}
	if gotAuth != "Bearer test-hub-token" {
		t.Fatalf("expected Bearer auth header, got %q", gotAuth)
	}
	if len(plan.Mutations) != 1 || len(plan.Proposals) != 1 {
		t.Fatalf("unexpected decoded plan: %+v", plan)
	}
}

func swapDirsForTest(stagingDir, rootDir string) error {
	liveScopes := rootDir + "/scopes"
	_ = os.RemoveAll(liveScopes)
	if err := os.Rename(stagingDir+"/scopes", liveScopes); err != nil {
		return err
	}
	return os.Rename(stagingDir+"/INDEX.md", rootDir+"/INDEX.md")
}

func TestPrivateCorrectionCannotSupersedeAnotherScope(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store, err := memory.NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	previous, err := store.Upsert(ctx, contracts.MemoryEntry{
		Scope: WorkingMemoryScopePrefix + "-other", Kind: contracts.MemoryPreference,
		Statement: "Theme is blue.", Source: contracts.MemorySourceDream,
	})
	if err != nil {
		t.Fatal(err)
	}
	scope := WorkingMemoryScopePrefix + "-current"
	source := NewStaticEpisodicSource(EpisodicEvent{
		ID: "correction", Scope: scope, Kind: SignalUserCorrection,
		Text: "Theme is green.", EmittedAt: now, Metadata: map[string]string{"supersedes_id": previous.ID},
	})
	engine, err := NewEngine(store, source, NewRuleConsolidator(), EngineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Run(ctx, RunOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	current, err := store.Get(ctx, previous.ID)
	if err != nil || current.Status != contracts.MemoryActive || current.Statement != previous.Statement {
		t.Fatalf("other scope changed: %+v (%v)", current, err)
	}
	entries, err := store.ListActive(ctx, now)
	if err != nil || len(entries) != 2 {
		t.Fatalf("expected both scopes to retain their own entries: %+v (%v)", entries, err)
	}
}
