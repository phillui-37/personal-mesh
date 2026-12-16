package dreaming

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestHTTPConsolidatorToolAssistedGroundTruthVerification(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	gt := NewStaticGroundTruthSource(
		[]GroundTruthRecord{
			{Ref: "turn:seq-101", Kind: "conversation_turn", Timestamp: now.Add(-2 * time.Hour), Scope: "telegram", Summary: "User: We migrated from Docker Desktop to Podman rootless. | Assistant: Noted."},
		},
		[]GroundTruthRecord{
			{Ref: "task_event:ev-9", Kind: "task_event", Timestamp: now.Add(-1 * time.Hour), Scope: "task:t1", Summary: "[active->failed] Build image: docker daemon unavailable; podman socket active"},
		},
	)

	turn := 0
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		turn++
		var req chatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode req turn %d: %v", turn, err)
		}
		w.Header().Set("Content-Type", "application/json")
		switch turn {
		case 1:
			if len(req.Tools) != 2 {
				t.Fatalf("expected 2 read-only tools on turn 1, got %d", len(req.Tools))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{map[string]any{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []any{
							map[string]any{
								"id": "call_1", "type": "function",
								"function": map[string]any{"name": "search_raw_transcripts", "arguments": `{"query":"Podman","limit":4}`},
							},
							map[string]any{
								"id": "call_2", "type": "function",
								"function": map[string]any{"name": "search_task_events", "arguments": `{"query":"docker","limit":4}`},
							},
						},
					},
				}},
			})
		case 2:
			// Verify tool outputs were injected into the follow-up prompt.
			joined, _ := json.Marshal(req.Messages)
			if !strings.Contains(string(joined), "turn:seq-101") || !strings.Contains(string(joined), "task_event:ev-9") {
				t.Fatalf("expected ground truth refs in turn 2 messages, got %s", string(joined))
			}
			plan := ConsolidationPlan{
				Mutations: []EntryMutation{{
					Action:   "supersede",
					TargetID: "mem-runtime",
					Entry: contracts.MemoryEntry{
						Kind:         contracts.MemoryFact,
						Scope:        "infra",
						Statement:    "Container runtime is Podman rootless (migrated from Docker Desktop).",
						EvidenceRefs: []string{"turn:seq-101", "task_event:ev-9"},
					},
				}},
			}
			rawPlan, _ := json.Marshal(plan)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{map[string]any{
					"message": map[string]any{"role": "assistant", "content": string(rawPlan)},
				}},
			})
		default:
			t.Fatalf("unexpected extra turn %d", turn)
		}
	}))
	defer hub.Close()

	c, err := NewHTTPConsolidator(HTTPConsolidatorConfig{
		BaseURL:      hub.URL,
		Client:       hub.Client(),
		GroundTruth:  gt,
		MaxToolSteps: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := c.Consolidate(ctx, ConsolidationInput{
		DreamRunID: "dream-v2-gt",
		Now:        now,
	})
	if err != nil {
		t.Fatalf("Consolidate: %v", err)
	}
	if turn != 2 || len(plan.Mutations) != 1 || plan.Mutations[0].TargetID != "mem-runtime" {
		t.Fatalf("unexpected plan (turns=%d): %+v", turn, plan)
	}
}

func TestHTTPConsolidatorEnforcesMaxToolStepsCap(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	gt := NewStaticGroundTruthSource(nil, nil)

	calls := 0
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req chatCompletionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if len(req.Tools) > 0 {
			// Simulate runaway model that always asks for more tools.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{map[string]any{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []any{map[string]any{
							"id": "call_loop", "type": "function",
							"function": map[string]any{"name": "search_raw_transcripts", "arguments": `{"query":"loop"}`},
						}},
					},
				}},
			})
			return
		}
		// Final synthesis turn has Tools omitted and ResponseFormat=json_object.
		if req.ResponseFormat == nil || req.ResponseFormat.Type != "json_object" {
			t.Fatalf("expected final turn to force json_object response format")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{
				"message": map[string]any{"role": "assistant", "content": `{"mutations":[],"proposals":[]}`},
			}},
		})
	}))
	defer hub.Close()

	c, err := NewHTTPConsolidator(HTTPConsolidatorConfig{
		BaseURL:      hub.URL,
		Client:       hub.Client(),
		GroundTruth:  gt,
		MaxToolSteps: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Consolidate(ctx, ConsolidationInput{DreamRunID: "dream-cap", Now: now}); err != nil {
		t.Fatalf("Consolidate cap: %v", err)
	}
	if calls != 3 { // 2 tool turns + 1 forced JSON synthesis turn
		t.Fatalf("expected 3 total turns (2 tool + 1 final), got %d", calls)
	}
}

func TestDreamingSmartTriggersBrokenLinkAuditAndBloatGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	// 1. Smart triggers: correction, failure streak, volatile scope.
	for _, tc := range []struct {
		name    string
		signals []EpisodicEvent
		cfg     EngineConfig
		wantRun bool
		wantWhy string
	}{
		{
			name: "user_correction_triggers_immediately",
			signals: []EpisodicEvent{
				{ID: "s1", Kind: SignalUserCorrection, Scope: "ops", Text: "Use Podman not Docker", EmittedAt: now},
			},
			cfg:     EngineConfig{MinInterval: 24 * time.Hour, MinSignals: 5},
			wantRun: true, wantWhy: "correction",
		},
		{
			name: "failure_streak_triggers_early",
			signals: []EpisodicEvent{
				{ID: "s1", Kind: SignalTaskOutcome, Scope: "ops", Text: "Task outcome: failed", EmittedAt: now},
				{ID: "s2", Kind: SignalTaskOutcome, Scope: "ops", Text: "Task outcome: failed", EmittedAt: now},
			},
			cfg:     EngineConfig{MinInterval: 24 * time.Hour, MinSignals: 5},
			wantRun: true, wantWhy: "failure_streak",
		},
		{
			name: "volatile_scope_triggers_immediately",
			signals: []EpisodicEvent{
				{ID: "s1", Kind: SignalHeuristicNote, Scope: "routing", Text: "Pool switched to XPS", EmittedAt: now},
			},
			cfg:     EngineConfig{MinInterval: 24 * time.Hour, MinSignals: 5, VolatileScopes: []string{"routing"}},
			wantRun: true, wantWhy: "volatile_scope",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRun, gotWhy := EvaluateDreamTrigger(false, now.Add(-1*time.Hour), now, tc.signals, nil, tc.cfg)
			if gotRun != tc.wantRun || gotWhy != tc.wantWhy {
				t.Fatalf("EvaluateDreamTrigger = (%v, %q), want (%v, %q)", gotRun, gotWhy, tc.wantRun, tc.wantWhy)
			}
		})
	}

	// 2. Broken-link audit + bloat guard end-to-end.
	store, err := memory.NewHybridStore(t.TempDir(), memory.WithNowFunc(clock))
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Upsert(ctx, contracts.MemoryEntry{
		ID:        "mem-1",
		Kind:      contracts.MemoryFact,
		Scope:     "infra",
		Statement: "See [[missing-scope]] and [old](scopes/retired.md) for details.",
		Source:    contracts.MemorySourceAssistant,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetWatermark(ctx, now.Add(-1*time.Hour)); err != nil {
		t.Fatal(err)
	}

	var observedBroken []BrokenWikiLink
	repairConsolidator := ConsolidatorFunc(func(_ context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
		observedBroken = append([]BrokenWikiLink(nil), input.BrokenLinks...)
		return ConsolidationPlan{
			Mutations: []EntryMutation{{
				Action:   "supersede",
				TargetID: "mem-1",
				Entry: contracts.MemoryEntry{
					ID:        "mem-1-fixed",
					Kind:      contracts.MemoryFact,
					Scope:     "infra",
					Statement: "See [[infra]] for active details.",
				},
			}},
		}, nil
	})

	src := NewStaticEpisodicSource(
		EpisodicEvent{ID: "c1", Kind: SignalUserCorrection, Scope: "infra", Text: "Fix broken wiki links", EmittedAt: now},
	)
	eng, err := NewEngine(store, src, repairConsolidator, EngineConfig{
		MinInterval:        24 * time.Hour,
		MinSignals:         5,
		MaxActiveWikiBytes: 200,
		NowFunc:            clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := eng.Run(ctx, RunOptions{DreamRunID: "dream-links"})
	if err != nil {
		t.Fatalf("Run repair: %v", err)
	}
	if res.Audit.TriggerReason != "correction" {
		t.Fatalf("expected trigger_reason=correction, got %q", res.Audit.TriggerReason)
	}
	if len(observedBroken) != 2 {
		t.Fatalf("expected 2 broken links passed to consolidator, got %+v", observedBroken)
	}
	if len(res.Audit.BrokenLinks) != 0 {
		t.Fatalf("expected 0 broken links after repair, got %+v", res.Audit.BrokenLinks)
	}

	// 3. Bloat guard rejects a plan that grows active bytes above MaxActiveWikiBytes.
	bloatConsolidator := ConsolidatorFunc(func(_ context.Context, _ ConsolidationInput) (ConsolidationPlan, error) {
		return ConsolidationPlan{
			Mutations: []EntryMutation{{
				Action: "upsert",
				Entry: contracts.MemoryEntry{
					ID:        "mem-huge",
					Kind:      contracts.MemoryFact,
					Scope:     "infra",
					Statement: strings.Repeat("bloated context ", 25),
				},
			}},
		}, nil
	})
	engBloat, err := NewEngine(store, src, bloatConsolidator, EngineConfig{
		MinInterval:        24 * time.Hour,
		MinSignals:         5,
		MaxActiveWikiBytes: 120,
		NowFunc:            clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engBloat.Run(ctx, RunOptions{Force: true, DreamRunID: "dream-bloat"}); !errors.Is(err, ErrWikiBloatLimitExceeded) {
		t.Fatalf("expected ErrWikiBloatLimitExceeded, got %v", err)
	}
}

type ConsolidatorFunc func(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error)

func (f ConsolidatorFunc) Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	return f(ctx, input)
}
