package tests

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/dreaming"
	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/internal/memory"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func TestEndToEndHubEdgeAssistantAndDreaming(t *testing.T) {
	ctx := context.Background()
	const clusterToken = "integration-cluster-token-999"
	logger := logging.NewJSONLogger(io.Discard, slog.LevelInfo, clusterToken)

	var cloudHits atomic.Int32
	cloudMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cloudHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer cloudMock.Close()

	// Local model mock answering both assistant fast-path decisions and dreaming consolidation.
	var localHits atomic.Int32
	localLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		body, _ := io.ReadAll(r.Body)
		var content string
		if strings.Contains(string(body), "ConsolidationPlan") {
			content = `{"mutations":[{"action":"upsert","entry":{"id":"mem-e2e-1","kind":"preference","scope":"general","statement":"Prefer concise status updates after 2026-11-24.","evidence_refs":["sig-corr-1"],"source":"dream_consolidated","status":"active"}}],"proposals":[{"id":"prop-e2e-1","tier":"tier_c","target":"permissions","description":"Attempt auto-write","diff":"+auto","evidence_refs":["sig-corr-1"],"applied":false}]}`
		} else {
			content = `{"decision":"fast_reply","task_title":"Quick status check","task_summary":"Verified node health.","reply_text":"All local nodes are healthy.","rationale":"answered via local-fast","complete_task":true}`
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-e2e",
			"model": "qwen2.5-coder:7b",
			"choices": []map[string]any{
				{"index": 0, "message": map[string]any{"role": "assistant", "content": content}},
			},
			"usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 12},
		})
	}))
	defer localLLM.Close()

	// 1. Start VPS Model Hub with a cloud provider configured (must never be hit by pool/local-*).
	hubCfg := hub.Config{
		ListenAddr:       "127.0.0.1:14100",
		NodeTTLSeconds:   60,
		ConnectTimeoutMs: 1000,
		TTFTTimeoutMs:    5000,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast":   {Nodes: []hub.PoolTarget{{NodeID: "node-mac", Model: "qwen2.5-coder:7b"}}},
			"pool/local-strong": {Nodes: []hub.PoolTarget{{NodeID: "node-mac", Model: "qwen2.5-coder:7b"}}},
		},
		CloudProviders: map[string]hub.CloudProvider{
			"cloud-a": {BaseURL: cloudMock.URL},
		},
	}
	hubSrv, err := hub.NewServer(hubCfg, hub.ResolvedSecrets{ClusterToken: clusterToken, ClientToken: clusterToken}, logger)
	if err != nil {
		t.Fatalf("hub.NewServer: %v", err)
	}
	var hubRelayHits atomic.Int32
	hubHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			hubRelayHits.Add(1)
		}
		hubSrv.Handler().ServeHTTP(w, r)
	}))
	defer hubHTTP.Close()

	// 2. Start Target LAN Edge Node (node-mac) exposing guarded LAN ingress.
	var macHandler http.Handler
	macIngress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		macHandler.ServeHTTP(w, r)
	}))
	defer macIngress.Close()

	macEdge, err := edge.NewNode(edge.Config{
		NodeID:          "node-mac",
		LANGroup:        "home-lan",
		LANEndpoint:     macIngress.URL,
		RelayEndpoint:   macIngress.URL,
		HubURL:          hubHTTP.URL,
		LocalBackendURL: localLLM.URL,
		MaxInflight:     2,
		TTLSeconds:      60,
		Models:          []contracts.ModelInfo{{ID: "qwen2.5-coder:7b", HotLoaded: true}},
	}, edge.ResolvedSecrets{ClusterToken: clusterToken}, logger, edge.WithGuard(guards.NewStaticGuard(contracts.GuardReady, "")))
	if err != nil {
		t.Fatalf("mac edge.NewNode: %v", err)
	}
	macHandler = macEdge.IngressHandler()
	if err := macEdge.SyncOnce(ctx); err != nil {
		t.Fatalf("macEdge.SyncOnce: %v", err)
	}

	// 3. Start Caller LAN Edge Node (node-xps) in same lan_group -> calls node-mac directly over LAN!
	callerEdge, err := edge.NewNode(edge.Config{
		NodeID:     "node-xps",
		LANGroup:   "home-lan",
		HubURL:     hubHTTP.URL,
		TTLSeconds: 60,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast":   {Nodes: []hub.PoolTarget{{NodeID: "node-mac", Model: "qwen2.5-coder:7b"}}},
			"pool/local-strong": {Nodes: []hub.PoolTarget{{NodeID: "node-mac", Model: "qwen2.5-coder:7b"}}},
		},
	}, edge.ResolvedSecrets{ClusterToken: clusterToken}, logger, edge.WithGuard(guards.NewStaticGuard(contracts.GuardReady, "")))
	if err != nil {
		t.Fatalf("caller edge.NewNode: %v", err)
	}
	if err := callerEdge.SyncOnce(ctx); err != nil {
		t.Fatalf("callerEdge.SyncOnce: %v", err)
	}
	callerRouter := httptest.NewServer(callerEdge.RouterHandler())
	defer callerRouter.Close()

	// 4. Wire Assistant Core to callerEdge router (same-LAN direct call, zero VPS relay hop).
	store := assistant.NewMemoryStore()
	modelClient := assistant.NewOpenAIModelClient(callerRouter.URL, clusterToken, "pool/local-fast")
	engine := assistant.NewEngine(store, modelClient, logger)

	sig := contracts.Signal{
		SchemaVersion: "1",
		Source:        "telegram",
		EventID:       "tg-e2e-1",
		EmittedAt:     time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC),
		Actor:         "user-1",
		ReplyTarget:   &contracts.ReplyTarget{Channel: "telegram", Address: "chat:42"},
		Kind:          "message",
		Payload:       json.RawMessage(`{"text":"Are the local nodes healthy?"}`),
	}
	inserted, err := store.IngestSignal(ctx, sig)
	if err != nil || !inserted {
		t.Fatalf("IngestSignal: inserted=%v err=%v", inserted, err)
	}
	nProcessed, err := engine.ProcessBatch(ctx, 10)
	if err != nil || nProcessed != 1 {
		t.Fatalf("engine.ProcessBatch: n=%d err=%v", nProcessed, err)
	}
	tasks, err := store.ListTasks(ctx, assistant.TaskFilter{})
	if err != nil || len(tasks) != 1 || tasks[0].Status != contracts.TaskCompleted {
		t.Fatalf("expected 1 completed fast-path task, got %+v (err=%v)", tasks, err)
	}

	// 5. Wire Dreaming Engine to callerEdge (pool/local-strong) and verify Tier C refusal + atomic Markdown swap.
	memStore, err := memory.NewHybridStore(t.TempDir())
	if err != nil {
		t.Fatalf("memory.NewHybridStore: %v", err)
	}
	httpConsolidator, err := dreaming.NewHTTPConsolidator(dreaming.HTTPConsolidatorConfig{
		BaseURL: callerRouter.URL,
		Model:   "pool/local-strong",
		APIKey:  clusterToken,
	})
	if err != nil {
		t.Fatalf("dreaming.NewHTTPConsolidator: %v", err)
	}
	episodic := dreaming.NewStaticEpisodicSource(dreaming.EpisodicEvent{
		ID:        "sig-corr-1",
		Kind:      dreaming.SignalUserCorrection,
		Scope:     "general",
		MemKind:   contracts.MemoryPreference,
		Text:      "Prefer concise status updates.",
		EmittedAt: time.Date(2026, 11, 24, 16, 0, 0, 0, time.UTC),
	})
	dreamEngine, err := dreaming.NewEngine(memStore, episodic, httpConsolidator, dreaming.EngineConfig{
		MinInterval:   24 * time.Hour,
		MinSignals:    5,
		MaxIndexLines: 100,
	})
	if err != nil {
		t.Fatalf("dreaming.NewEngine: %v", err)
	}
	runRes, err := dreamEngine.Run(ctx, dreaming.RunOptions{Force: true, DreamRunID: "dream-e2e-1"})
	if err != nil {
		t.Fatalf("dreamEngine.Run: %v", err)
	}
	if runRes.Run.Status != "completed" || runRes.Run.EntriesUpdated != 1 {
		t.Fatalf("unexpected dream run result: %+v", runRes.Run)
	}
	if len(runRes.Proposals) != 1 || runRes.Proposals[0].Tier != contracts.TierHumanApproval || runRes.Proposals[0].Applied {
		t.Fatalf("Tier C proposal must remain unapplied: %+v", runRes.Proposals)
	}

	// Verify invariants across the entire integrated stack:
	if cloudHits.Load() != 0 {
		t.Fatalf("pool/local-* leaked %d requests to cloud", cloudHits.Load())
	}
	if hubRelayHits.Load() != 0 {
		t.Fatalf("expected same-LAN direct routing with 0 VPS relay hits, got %d", hubRelayHits.Load())
	}
	if localHits.Load() < 2 {
		t.Fatalf("expected both assistant and dreaming to hit local LLM mock, got %d", localHits.Load())
	}
}
