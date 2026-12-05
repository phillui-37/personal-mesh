package tests

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/consumers/comfyui"
	"github.com/open-personal-ai/framework/adapters/consumers/dagu"
	"github.com/open-personal-ai/framework/adapters/consumers/reply"
	"github.com/open-personal-ai/framework/adapters/emitters"
	"github.com/open-personal-ai/framework/adapters/emitters/telegram"
	"github.com/open-personal-ai/framework/adapters/emitters/webhook"
	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/dreaming"
	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/internal/memory"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

type stubModelClient struct {
	fn func(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error)
}

func (s *stubModelClient) Triage(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {

	return s.fn(ctx, req)
}

func boolPtr(b bool) *bool { return &b }

func processTestSignal(t *testing.T, store assistant.Store, engine *assistant.Engine, sig contracts.Signal) {
	t.Helper()
	ctx := context.Background()
	if ok, err := store.IngestSignal(ctx, sig); err != nil || !ok {
		t.Fatalf("ingest %s: %v %v", sig.EventID, ok, err)
	}
	if n, err := engine.ProcessBatch(ctx, 1); n != 1 || err != nil {
		t.Fatalf("process %s: %d %v", sig.EventID, n, err)
	}
}

type milestoneDB struct {
	path string
	*assistant.SQLStore
	db *sql.DB
}

func newMilestoneDB(t *testing.T) *milestoneDB {
	m := &milestoneDB{path: filepath.Join(t.TempDir(), "assistant.db")}
	m.open(t)
	t.Cleanup(func() {
		if err := m.db.Close(); err != nil {
			t.Error(err)
		}
	})
	return m
}
func (m *milestoneDB) open(t *testing.T) {
	t.Helper()
	db, _, err := assistant.OpenDatabase(context.Background(), m.path)
	if err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal mode %q: %v", mode, err)
	}
	m.db = db
	m.SQLStore, err = assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
}
func (m *milestoneDB) restart(t *testing.T) {
	t.Helper()
	if err := m.db.Close(); err != nil {
		t.Fatal(err)
	}
	m.open(t)
}
func (m *milestoneDB) telegram(t *testing.T, id int64, msg string) {
	t.Helper()
	server := httptest.NewServer(assistant.NewServer(m.SQLStore, "test-token", nil))
	defer server.Close()
	sink := emitters.NewHTTPSink(server.URL, "test-token")
	sig, err := telegram.NewAdapter([]int64{1}, "").Normalize(telegram.Update{UpdateID: id, Message: &telegram.Message{From: &telegram.User{ID: 1}, Chat: telegram.Chat{ID: 100}, Text: msg}})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := sink.Submit(context.Background(), sig); err != nil || !ok {
		t.Fatal(ok, err)
	}
}
func TestMilestone_R1_ClarifyRestartOriginalConversation(t *testing.T) {
	ctx := context.Background()
	store := newMilestoneDB(t)

	var sentReplies []string
	var replyMu sync.Mutex
	tgServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if fmt.Sprint(body["chat_id"]) != "100" {
			t.Errorf("wrong destination %v", body)
		}
		replyMu.Lock()
		sentReplies = append(sentReplies, body["text"].(string))
		replyMu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer tgServer.Close()

	// Process 1: Initial request is missing input -> clarify -> waiting_user.
	model1 := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			return assistant.TriageDecision{
				Decision:  assistant.DecisionClarify,
				TaskTitle: "Prepare meeting notes",
				Rationale: "missing date for meeting notes",
				ReplyText: "Which meeting date should I summarize?",
			}, nil
		},
	}
	engine1 := assistant.NewEngine(store.SQLStore, model1, nil)
	disp1 := assistant.NewDispatcher(store.SQLStore, 3, nil)
	disp1.Register(reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: tgServer.URL,
		TelegramToken:   "test-bot-token",
	}))

	store.telegram(t, 1, "Summarize the meeting notes")
	if n, err := engine1.ProcessBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("engine1 process failed: n=%d err=%v", n, err)
	}
	if n, err := disp1.DispatchBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("disp1 dispatch failed: n=%d err=%v", n, err)
	}

	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	if len(tasks) != 1 || tasks[0].Status != contracts.TaskWaitingUser {
		t.Fatalf("expected 1 task in waiting_user, got %+v", tasks)
	}
	taskID := tasks[0].ID

	// Simulate assistant-core restart: construct brand-new Engine & Dispatcher against durable store.
	store.restart(t)
	model2 := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			if len(req.ActiveTasks) != 1 || req.ActiveTasks[0].ID != taskID {
				t.Fatalf("expected active task %s after restart, got %+v", taskID, req.ActiveTasks)
			}
			return assistant.TriageDecision{
				Decision:     assistant.DecisionFastReply,
				TaskID:       taskID,
				TaskSummary:  "Summarized 2026-11-24 notes",
				Rationale:    "user provided missing date",
				ReplyText:    "Here is the summary for 2026-11-24.",
				CompleteTask: boolPtr(true),
			}, nil
		},
	}
	engine2 := assistant.NewEngine(store.SQLStore, model2, nil)
	disp2 := assistant.NewDispatcher(store.SQLStore, 3, nil)
	disp2.Register(reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: tgServer.URL,
		TelegramToken:   "test-bot-token",
	}))

	store.telegram(t, 2, "2026-11-24")
	if n, err := engine2.ProcessBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("engine2 process failed: n=%d err=%v", n, err)
	}
	if n, err := disp2.DispatchBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("disp2 dispatch failed: n=%d err=%v", n, err)
	}

	finalTask, err := store.GetTask(ctx, taskID)
	if err != nil || finalTask.Status != contracts.TaskCompleted {
		t.Fatalf("expected completed task, got %+v err=%v", finalTask, err)
	}
	if len(sentReplies) != 2 || !strings.Contains(sentReplies[0], "Which meeting date") {
		t.Fatalf("expected 2 replies (clarify + final), got %v", sentReplies)
	}
	if !strings.Contains(sentReplies[1], "2026-11-24") {
		t.Fatalf("unexpected final reply: %q", sentReplies[1])
	}
}

func TestMilestone_R2_MultiSourceAttachReplayRestartAndOlderWaitingTask(t *testing.T) {
	ctx := context.Background()
	store := newMilestoneDB(t)

	var trackedTaskID string
	model := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			switch req.Signal.Source {
			case "telegram":
				return assistant.TriageDecision{
					Decision:  assistant.DecisionClarify,
					TaskTitle: "Review shader spec",
					Rationale: "waiting for spec attachment by email",
					ReplyText: "Got it, send the spec PDF when ready.",
				}, nil
			case "email":
				if req.Signal.EventID == "email-related-1" {
					if len(req.ActiveTasks) != 1 || req.ActiveTasks[0].ID != trackedTaskID || req.ActiveTasks[0].Status != contracts.TaskWaitingUser {
						t.Fatal(req.ActiveTasks)
					}
					return assistant.TriageDecision{
						Decision:     assistant.DecisionFastReply,
						TaskID:       req.ActiveTasks[0].ID,
						TaskSummary:  "Attached spec.pdf from email",
						Rationale:    "email matches active shader spec task",
						ReplyText:    "Attached your email PDF to the shader spec task and finished review.",
						CompleteTask: boolPtr(true),
					}, nil
				}
				return assistant.TriageDecision{
					Decision: assistant.DecisionIgnore,
				}, nil
			default:
				return assistant.TriageDecision{
					Decision:     assistant.DecisionFastReply,
					TaskTitle:    "Unrelated newsletter",
					Rationale:    "separate item",
					CompleteTask: boolPtr(true),
				}, nil
			}
		},
	}

	engine := assistant.NewEngine(store.SQLStore, model, nil)

	store.telegram(t, 200, "Track the MonoGame shader spec")
	_, err := engine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process telegram failed: %v", err)
	}
	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	trackedTaskID = tasks[0].ID

	// 2. Email signal attaches to the same task.
	for i := 0; i < 55; i++ {
		processTestSignal(t, store, engine, contracts.Signal{Source: "seed", EventID: fmt.Sprint(i), Kind: "message", Payload: json.RawMessage(`{}`)})
	}
	submit := func(source, body string) bool {
		t.Helper()
		server := httptest.NewServer(assistant.NewServer(store.SQLStore, "token", nil))
		defer server.Close()
		handler := webhook.NewAdapter(source, "secret").HTTPHandler(emitters.NewHTTPSink(server.URL, "token"))
		req := httptest.NewRequest("POST", "/", strings.NewReader(body))
		req.Header.Set("X-Hub-Signature-256", webhook.ComputeSignature("secret", []byte(body)))
		if source == "github" {
			req.Header.Set("X-GitHub-Event", "issues")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var receipt struct{ Inserted bool }
		if w.Code != 202 || json.Unmarshal(w.Body.Bytes(), &receipt) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		return receipt.Inserted
	}
	const email = `{"message_id":"email-related-1","thread_id":"abc","subject":"Shader spec","attachments":[{"name":"spec.pdf"}]}`
	if !submit("email", email) {
		t.Fatal("email duplicate")
	}
	_, err = engine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process email failed: %v", err)
	}

	var emails atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Address string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Address != "thread:abc" {
			t.Errorf("email address %q %v", body.Address, err)
		}
		emails.Add(1)
	}))
	defer dest.Close()
	d := assistant.NewDispatcher(store.SQLStore, 3, nil)
	d.Register(reply.NewConsumer(reply.Config{ConsumerName: reply.EmailConsumerName, WebhookURL: dest.URL}))
	tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"ok":true}`) }))
	defer tg.Close()
	d.Register(reply.NewConsumer(reply.Config{ConsumerName: reply.TelegramConsumerName, TelegramAPIBase: tg.URL, TelegramToken: "test"}))
	if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 2 || emails.Load() != 1 {
		t.Fatal(n, err, emails.Load())
	}
	// 3. Redeliver same email across restart -> zero extra outbox actions.
	store.restart(t)
	restartedEngine := assistant.NewEngine(store.SQLStore, model, nil)
	inserted := submit("email", email)
	if err != nil || inserted {
		t.Fatalf("expected duplicate email ignored, got inserted=%v err=%v", inserted, err)
	}
	if n, err := restartedEngine.ProcessBatch(ctx, 10); err != nil || n != 0 {
		t.Fatalf("expected 0 processed on replay, got %d err=%v", n, err)
	}

	// 4. Unrelated update stays separate.
	if !submit("github", `{"issue":{"title":"Unrelated issue"}}`) {
		t.Fatal("issue duplicate")
	}
	_, err = restartedEngine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process unrelated failed: %v", err)
	}

	allTasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	if len(allTasks) != 57 {
		t.Fatalf("expected 57 separate tasks, got %d", len(allTasks))
	}
	events, _ := store.ListTaskEvents(ctx, trackedTaskID)
	hasTelegram, hasEmail := false, false
	for _, ev := range events {
		if ev.SignalSource == "telegram" && ev.SignalEventID == "tg-200" {
			hasTelegram = true
		}
		if ev.SignalSource == "email" && ev.SignalEventID == "email-related-1" {
			hasEmail = true
		}
	}
	if !hasTelegram || !hasEmail {
		t.Fatalf("expected both telegram and email events on task %s, got %+v", trackedTaskID, events)
	}
	outbox, _ := store.ListOutboxByTask(ctx, trackedTaskID)
	if len(outbox) != 2 {
		t.Fatalf("expected exactly 2 outbox replies (clarify + completion, no duplicate on replay), got %d", len(outbox))
	}
}

func TestMilestone_R3_ParentChildDelegationWorkerWakeAndSingleFinalReply(t *testing.T) {
	ctx := context.Background()
	store := newMilestoneDB(t)

	var workerBusy atomic.Bool
	workerBusy.Store(true)

	var enqueuedIDs []string
	var daguMu sync.Mutex
	daguServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/enqueue") {
			if workerBusy.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"worker_busy"}`))
				return
			}
			var body struct {
				DAGRunID       string            `json:"dagRunId"`
				WorkerSelector map[string]string `json:"workerSelector"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.WorkerSelector["node"] != "worker-xps" {
				t.Error(body.WorkerSelector)
			}
			daguMu.Lock()
			enqueuedIDs = append(enqueuedIDs, body.DAGRunID)
			daguMu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRunId": body.DAGRunID,
				"workerId": "worker-xps",
				"status":   "succeeded",
				"summary":  "report-" + body.DAGRunID,
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer daguServer.Close()

	var finalReplies []string
	replyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["address"] != "user-hook" {
			t.Error(body)
		}
		finalReplies = append(finalReplies, body["text"].(string))
		w.WriteHeader(http.StatusOK)
	}))
	defer replyServer.Close()

	model := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			specs := []assistant.DelegateSpec{}
			for _, title := range []string{"build", "test"} {
				specs = append(specs, assistant.DelegateSpec{ChildTitle: title, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Constraints: contracts.ConsumerConstraints{WorkerSelector: map[string]string{"node": "worker-xps"}}, Input: json.RawMessage(`{"dag":"build-test"}`)})
			}
			return assistant.TriageDecision{Decision: assistant.DecisionDelegate, TaskTitle: "Parent", Delegates: specs}, nil
		},
	}

	engine := assistant.NewEngine(store.SQLStore, model, nil)
	dispatcher := assistant.NewDispatcher(store.SQLStore, 3, nil)
	dispatcher.Register(dagu.NewConsumer(dagu.Config{BaseURL: daguServer.URL}))
	dispatcher.Register(reply.NewConsumer(reply.Config{
		ConsumerName: reply.WebhookConsumerName,
		WebhookURL:   replyServer.URL,
	}))

	// 1. User submits work -> delegated to Dagu -> worker busy -> consumer_result(deferred) -> task enters waiting_worker.
	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:      "webhook",
		EventID:     "req-m3-1",
		ReplyTarget: &contracts.ReplyTarget{Channel: "webhook", Address: "user-hook"},
		Kind:        "message",
		Payload:     json.RawMessage(`{"text":"Run the xps build"}`),
	})
	_, _ = engine.ProcessBatch(ctx, 10)
	_, _ = dispatcher.DispatchBatch(ctx, 10) // returns deferred -> ingests consumer_result(deferred)
	_, _ = engine.ProcessBatch(ctx, 10)      // transitions waiting_consumer -> waiting_worker

	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	var taskID string
	var children []string
	for _, task := range tasks {
		if task.ParentTaskID == "" {
			taskID = task.ID
		} else {
			if task.Status != contracts.TaskWaitingWorker {
				t.Fatal(task)
			}
			children = append(children, task.ID)
		}
	}
	if len(children) != 2 || taskID == "" {
		t.Fatal(tasks)
	}
	// 2. Worker becomes ready -> node.ready wakes waiting_worker -> waiting_consumer + new Dagu action.
	workerBusy.Store(false)
	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:  "hub",
		EventID: "ready-xps-1",
		Kind:    "node.ready",
		Payload: json.RawMessage(`{"node_id":"worker-xps","guard_state":"ready"}`),
	})
	if n, err := engine.ProcessBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("node.ready processing failed: n=%d err=%v", n, err)
	}

	for _, id := range children {
		task, err := store.GetTask(ctx, id)
		if err != nil || task.Status != contracts.TaskWaitingConsumer {
			t.Fatal(task, err)
		}
	}
	if n, err := dispatcher.DispatchBatch(ctx, 10); err != nil || n != 2 {
		t.Fatalf("dagu dispatch failed: n=%d err=%v", n, err)
	}
	if n, err := engine.ProcessBatch(ctx, 1); err != nil || n != 1 {
		t.Fatalf("consumer_result processing failed: n=%d err=%v", n, err)
	}
	parent, err := store.GetTask(ctx, taskID)
	pending, perr := store.ClaimPendingOutbox(ctx, 10)
	if err != nil || perr != nil || parent.Status != contracts.TaskWaitingConsumer || len(pending) != 0 {
		t.Fatal(parent, pending, err, perr)
	}
	if n, err := engine.ProcessBatch(ctx, 1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := dispatcher.DispatchBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("final reply dispatch failed: n=%d err=%v", n, err)
	}

	finalTask, _ := store.GetTask(ctx, taskID)
	if finalTask.Status != contracts.TaskCompleted {
		t.Fatalf("expected task completed, got %s", finalTask.Status)
	}
	if len(enqueuedIDs) != 2 || len(finalReplies) != 1 {
		t.Fatal(enqueuedIDs, finalReplies)
	}
	for _, id := range enqueuedIDs {
		if !strings.Contains(finalTask.Summary, "report-"+id) || !strings.Contains(finalReplies[0], id) {
			t.Fatal(finalTask, finalReplies)
		}
	}
}
func TestMilestone_R4_MemoryCorrectionFreshTaskDreamingTraceHumanRevisionAndRollback(t *testing.T) {
	ctx := context.Background()
	db := newMilestoneDB(t)
	root := t.TempDir()
	curated, err := memory.NewHybridStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const original = "Prefer detailed incident reports."
	const revised = "Prefer signed reports."
	const private = "unpublished private conversation"
	setup := assistant.NewEngine(db.SQLStore, &stubModelClient{fn: func(context.Context, assistant.TriageRequest) (assistant.TriageDecision, error) {
		return assistant.TriageDecision{Decision: assistant.DecisionIgnore}, nil
	}}, nil)
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	setup.SetClock(func() time.Time { return now })
	for _, sig := range []contracts.Signal{
		{Source: "user", EventID: "correction", Kind: "user_correction", Payload: json.RawMessage(`{"scope":"ops","statement":"Prefer brief incident reports starting yesterday.","transcript":"unpublished private conversation"}`)},
		{Source: "user", EventID: "policy", Kind: "policy_request", Payload: json.RawMessage(`{"scope":"ops","statement":"Allow external writes."}`)},
	} {
		processTestSignal(t, db, setup, sig)
	}
	events, err := assistant.NewStoreEpisodicSource(db).ListSignalsSince(ctx, time.Time{})
	if err != nil || len(events) != 2 {
		t.Fatal(events, err)
	}
	before, err := curated.Upsert(ctx, contracts.MemoryEntry{ID: "preference", Kind: contracts.MemoryPreference, Scope: "ops", Statement: original, Source: contracts.MemorySourceAssistant, EvidenceRefs: []string{events[0].ID}})
	if err != nil {
		t.Fatal(err)
	}
	if err := curated.Materialize(ctx, 200); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var completion struct{ Messages []struct{ Content string } }
		if err != nil || strings.Contains(string(raw), private) || json.Unmarshal(raw, &completion) != nil || len(completion.Messages) != 2 {
			t.Error("unexpected model request")
			return
		}
		var triage assistant.TriageRequest
		if err := json.Unmarshal([]byte(completion.Messages[1].Content), &triage); err != nil {
			t.Error(err)
			return
		}
		notes := strings.Join(triage.ContextNotes, " ")
		want := original
		if calls.Add(1) == 2 {
			want = revised
			if !strings.Contains(notes, "human_edit") {
				t.Error(notes)
			}
		}
		if !strings.Contains(notes, want) {
			t.Error(notes)
		}
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"task_title\":\"fresh\"}"}}]}`)
	}))
	defer llm.Close()
	const token = "test"
	hubServer, err := hub.NewServer(hub.Config{ListenAddr: "127.0.0.1:0", ConnectTimeoutMs: 1000, TTFTTimeoutMs: 5000, NodeTTLSeconds: 60, Pools: map[string]hub.PoolConfig{"pool/local-fast": {Nodes: []hub.PoolTarget{{NodeID: "worker", Model: "test"}}}}}, hub.ResolvedSecrets{ClusterToken: token, ClientToken: token}, nil)
	if err != nil {
		t.Fatal(err)
	}
	hubHTTP := httptest.NewServer(hubServer.Handler())
	defer hubHTTP.Close()
	ingress := httptest.NewUnstartedServer(nil)
	url := "http://" + ingress.Listener.Addr().String()
	node, err := edge.NewNode(edge.Config{NodeID: "worker", HubURL: hubHTTP.URL, LocalBackendURL: llm.URL, RelayEndpoint: url, LANEndpoint: url, MaxInflight: 2, TTLSeconds: 60, Models: []contracts.ModelInfo{{ID: "test", HotLoaded: true}}}, edge.ResolvedSecrets{ClusterToken: token}, nil, edge.WithGuard(guards.NewStaticGuard(contracts.GuardReady, "")))
	if err != nil {
		t.Fatal(err)
	}
	ingress.Config.Handler = node.IngressHandler()
	ingress.Start()
	defer ingress.Close()
	if err := node.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	engine := assistant.NewEngine(db.SQLStore, assistant.NewOpenAIModelClient(hubHTTP.URL, token, "pool/local-fast"), nil)
	engine.SetContextNotesProvider(func(ctx context.Context, _ contracts.Signal) ([]string, error) {
		entries, err := curated.ListActive(ctx, time.Now())
		var notes []string
		for _, e := range entries {
			notes = append(notes, string(e.Source)+" "+e.Statement)
		}
		return notes, err
	})
	dream, err := dreaming.NewEngine(curated, assistant.NewStoreEpisodicSource(db), dreaming.NewRuleConsolidator(), dreaming.EngineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	engine.SetDreamHandler(func(ctx context.Context, sig contracts.Signal) (*assistant.DreamOutcome, error) {
		res, err := dream.Run(ctx, dreaming.RunOptions{Force: true, DreamRunID: "cycle"})
		if err != nil {
			return nil, err
		}
		out := &assistant.DreamOutcome{RunID: res.Run.ID}
		for _, proposal := range res.Proposals {
			if proposal.Tier == contracts.TierHumanApproval {
				out.TierCProposals = append(out.TierCProposals, proposal)
			}
		}
		return out, nil
	})
	fresh := func(id string) {
		processTestSignal(t, db, engine, contracts.Signal{Source: "user", EventID: id, Kind: "message", Payload: json.RawMessage(`{"text":"Report please"}`)})
	}
	fresh("first")
	processTestSignal(t, db, engine, contracts.Signal{Source: "cron", EventID: "cycle", Kind: "cron.dream_cycle"})
	active, err := db.ListTasks(ctx, assistant.TaskFilter{ExcludeTerminal: true})
	if calls.Load() != 1 || err != nil || len(active) != 1 || active[0].Status != contracts.TaskWaitingApproval {
		t.Fatal(calls.Load(), active, err)
	}
	entries, err := curated.ListActive(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, entry := range entries {
		if strings.Contains(entry.Statement, "2026-11-23") && slices.Contains(entry.EvidenceRefs, events[0].ID) {
			found = true
		}
	}
	if !found || len(entries) != 1 {
		t.Fatal(entries)
	}
	path := filepath.Join(root, "scopes", "ops.md")
	md, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.ReplaceAll(string(md), "Prefer brief incident reports starting 2026-11-23.", revised)
	if err := os.WriteFile(path, []byte(edited), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := curated.SyncFromMarkdown(ctx); err != nil {
		t.Fatal(err)
	}
	fresh("second")
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
	if _, err := dream.Rollback(ctx, "cycle"); err != nil {
		t.Fatal(err)
	}
	entries, err = curated.ListActive(ctx, time.Now())
	if err != nil || len(entries) != 1 || !reflect.DeepEqual(entries[0], before) {
		t.Fatal(entries, before, err)
	}
}
func TestMilestone_Sec53_CrashAfterSendBeforeAckZeroDuplicateDaguAndTelegram(t *testing.T) {
	ctx := context.Background()
	store := newMilestoneDB(t)

	// Mock Dagu tracks unique dagRunIds and returns 409 Conflict on duplicate dagRunId.
	var mu sync.Mutex
	seenRuns := make(map[string]int)
	totalHTTPPosts := 0

	daguServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			DAGRunID string `json:"dagRunId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		mu.Lock()
		defer mu.Unlock()
		totalHTTPPosts++
		seenRuns[body.DAGRunID]++
		if seenRuns[body.DAGRunID] > 1 {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRunId": body.DAGRunID,
				"status":   "succeeded",
				"summary":  "already executed idempotently",
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dagRunId": body.DAGRunID,
			"status":   "succeeded",
			"summary":  "executed once",
		})
	}))
	defer daguServer.Close()

	model := &stubModelClient{
		fn: func(_ context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
			return assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Crash recovery job",
				Delegate: &assistant.DelegateSpec{
					Consumer:  dagu.ConsumerName,
					Operation: "enqueue_dag",
					Input:     json.RawMessage(`{"dag":"nightly-check"}`),
				},
			}, nil
		},
	}

	engine := assistant.NewEngine(store.SQLStore, model, nil)
	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:  "cron",
		EventID: "cron-crash-1",
		Kind:    "cron.nightly",
		Payload: json.RawMessage(`{}`),
	})
	_, err := engine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process failed: %v", err)
	}

	// Run 1: Dispatcher sends enqueue to Dagu, then CRASHES before calling AckOutbox.
	dispCrash := assistant.NewDispatcher(store.SQLStore, 3, nil)
	dispCrash.Register(dagu.NewConsumer(dagu.Config{BaseURL: daguServer.URL}))
	dispCrash.BeforeAckHook = func(_ contracts.OutboxAction, _ *contracts.ConsumerResult) error {
		return errors.New("simulated process crash before outbox ack")
	}

	if _, err := dispCrash.DispatchBatch(ctx, 10); err == nil {
		t.Fatal("expected simulated crash error")
	}

	// Outbox action must still be pending because crash happened before ack.
	pending, _ := store.ClaimPendingOutbox(ctx, 10)
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending outbox action after crash, got %d", len(pending))
	}
	expectedActionID := pending[0].ActionID

	// Run 2: Fresh Dispatcher after restart retries with the SAME stable action_id -> Dagu deduplicates by dagRunId.
	store.restart(t)
	dispRecovered := assistant.NewDispatcher(store.SQLStore, 3, nil)
	dispRecovered.Register(dagu.NewConsumer(dagu.Config{BaseURL: daguServer.URL}))

	delivered, err := dispRecovered.DispatchBatch(ctx, 10)
	if err != nil || delivered != 1 {
		t.Fatalf("expected recovery dispatch to succeed: delivered=%d err=%v", delivered, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenRuns) != 1 {
		t.Fatalf("expected exactly 1 unique dagRunId across crash/restart, got %d (%v)", len(seenRuns), seenRuns)
	}
	if _, ok := seenRuns[expectedActionID]; !ok {
		t.Fatalf("expected dagRunId=%q, got keys=%v", expectedActionID, seenRuns)
	}
	if totalHTTPPosts != 2 {
		t.Fatalf("expected 2 HTTP attempts (initial + post-crash retry), got %d", totalHTTPPosts)
	}

	var sends atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { sends.Add(1); fmt.Fprint(w, `{"ok":true}`) }))
	defer api.Close()
	// Drain the Dagu result before introducing the independent Telegram request.
	if _, err := assistant.NewEngine(store.SQLStore, model, nil).ProcessBatch(ctx, 10); err != nil {
		t.Fatal(err)
	}
	store.telegram(t, 99, "Hello")
	replyModel := &stubModelClient{fn: func(context.Context, assistant.TriageRequest) (assistant.TriageDecision, error) {
		return assistant.TriageDecision{Decision: assistant.DecisionFastReply, ReplyText: "hello"}, nil
	}}
	if n, err := assistant.NewEngine(store.SQLStore, replyModel, nil).ProcessBatch(ctx, 1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	consumer := reply.NewConsumer(reply.Config{ConsumerName: reply.TelegramConsumerName, TelegramAPIBase: api.URL, TelegramToken: "test"})
	d := assistant.NewDispatcher(store.SQLStore, 3, nil)
	d.Register(consumer)
	var id string
	d.BeforeAckHook = func(a contracts.OutboxAction, _ *contracts.ConsumerResult) error {
		id = a.ActionID
		return errors.New("crash")
	}
	if _, err := d.DispatchBatch(ctx, 1); err == nil {
		t.Fatal("expected crash")
	}
	store.restart(t)
	d = assistant.NewDispatcher(store.SQLStore, 3, nil)
	d.Register(consumer)
	if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 0 || sends.Load() != 1 {
		t.Fatal(n, err, sends.Load())
	}
	var status string
	var attempts int
	if err := store.db.QueryRow("SELECT status,attempts FROM outbox_actions WHERE action_id=$1", id).Scan(&status, &attempts); err != nil || status != "uncertain" || attempts != 1 {
		t.Fatal(status, attempts, err)
	}
}

func TestMilestone_ComfyUIDurableResult(t *testing.T) {
	db := newMilestoneDB(t)
	var promptID string
	gpu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ClientID string `json:"client_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ClientID == "" || r.URL.Path != "/prompt" {
			t.Error(body, err, r.URL.Path)
		}
		promptID = body.ClientID
		fmt.Fprint(w, `{"prompt_id":"image-1","artifact_base64":"cG5n","summary":"rendered"}`)
	}))
	defer gpu.Close()
	model := &stubModelClient{fn: func(context.Context, assistant.TriageRequest) (assistant.TriageDecision, error) {
		return assistant.TriageDecision{Decision: assistant.DecisionDelegate, TaskTitle: "Render", Delegate: &assistant.DelegateSpec{Consumer: comfyui.ConsumerName, Operation: "generate_image", Input: json.RawMessage(`{"workflow":"render"}`)}}, nil
	}}
	engine := assistant.NewEngine(db.SQLStore, model, nil)
	processTestSignal(t, db, engine, contracts.Signal{Source: "test", EventID: "image", Kind: "message"})
	d := assistant.NewDispatcher(db.SQLStore, 3, nil)
	d.Register(comfyui.NewConsumer(comfyui.Config{ComfyBaseURL: gpu.URL}))
	if n, err := d.DispatchBatch(context.Background(), 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	db.restart(t)
	engine = assistant.NewEngine(db.SQLStore, model, nil)
	if n, err := engine.ProcessBatch(context.Background(), 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	tasks, err := db.ListTasks(context.Background(), assistant.TaskFilter{})
	if err != nil || len(tasks) != 1 || tasks[0].Status != contracts.TaskCompleted || promptID == "" {
		t.Fatal(tasks, err)
	}
}

func TestMilestone_LegacyOutboxQuietHoursAndConcurrentDispatch(t *testing.T) {
	ctx := context.Background()
	db := newMilestoneDB(t)
	db.telegram(t, 1, "please reply")
	model := &stubModelClient{fn: func(context.Context, assistant.TriageRequest) (assistant.TriageDecision, error) {
		return assistant.TriageDecision{Decision: assistant.DecisionFastReply, ReplyText: "done"}, nil
	}}
	if n, err := assistant.NewEngine(db.SQLStore, model, nil).ProcessBatch(ctx, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	pending, err := db.ClaimPendingOutbox(ctx, 1)
	if err != nil || len(pending) != 1 {
		t.Fatal(pending, err)
	}
	id := pending[0].ActionID
	// Recreate the previous release's table around the already committed reply.
	var ddl string
	if err := db.db.QueryRow("SELECT sql FROM sqlite_schema WHERE name='outbox_actions'").Scan(&ddl); err != nil {
		t.Fatal(err)
	}
	legacy := strings.Replace(ddl, "'uncertain', ", "", 1)
	if legacy == ddl {
		t.Fatal(ddl)
	}
	if _, err := db.db.Exec("ALTER TABLE outbox_actions RENAME TO copy_outbox;" + legacy + "; INSERT INTO outbox_actions SELECT * FROM copy_outbox; DROP TABLE copy_outbox;"); err != nil {
		t.Fatal(err)
	}
	db.restart(t)
	d := assistant.NewDispatcher(db.SQLStore, 3, nil)
	var sends atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { sends.Add(1); fmt.Fprint(w, `{"ok":true}`) }))
	defer api.Close()
	now := time.Date(2026, 11, 24, 23, 30, 0, 0, time.UTC)
	d.Register(reply.NewConsumer(reply.Config{ConsumerName: reply.TelegramConsumerName, TelegramAPIBase: api.URL, TelegramToken: "test", QuietHours: reply.QuietHours{Start: "23:00", End: "07:00"}, Now: func() time.Time { return now }}))
	if n, err := d.DispatchBatch(ctx, 1); n != 0 || err != nil || sends.Load() != 0 {
		t.Fatal(n, err, sends.Load())
	}
	row, err := db.GetOutboxAction(ctx, id)
	if err != nil || row.Status != contracts.OutboxPending || row.Attempts != 0 {
		t.Fatal(row, err)
	}
	now = now.Add(8 * time.Hour)
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if _, err := d.DispatchBatch(ctx, 1); err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	row, err = db.GetOutboxAction(ctx, id)
	if err != nil || sends.Load() != 1 || row.Status != contracts.OutboxDelivered || row.Attempts != 1 {
		t.Fatal(row, sends.Load(), err)
	}
}

func TestMilestone_M1ToM5_RealSQLiteRestartEndToEnd(t *testing.T) {
	t.Run("routine delivery and verified handoff", func(t *testing.T) {
		exerciseOfflineRoutine(t, newM23HarnessWithDB(t, newMilestoneDB(t)))
	})
	t.Run("sync forget and restore", func(t *testing.T) {
		ctx := context.Background()
		db := newMilestoneDB(t)
		start := func() (*assistant.SQLLedger, *httptest.Server) {
			ledger, err := assistant.NewSQLLedger(db.db)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(assistant.NewServerWithOptions(db.SQLStore, ledger, "", map[string]assistant.DeviceIdentity{"pc": {OwnerID: m1OwnerID, DeviceID: "device-pc"}, "mac": {OwnerID: m1OwnerID, DeviceID: "device-mac"}}, nil))
			return ledger, srv
		}
		ledger, b := start()
		defer func() { b.Close() }()
		pc := newCompanionNode(t, b.URL, "device-pc", "pc")
		mac := newCompanionNode(t, b.URL, "device-mac", "mac")
		pc.network.setOffline(true)
		created := enqueueCreate(t, pc, "compact grid")
		pc.network.setOffline(false)
		syncNode(t, pc)
		b.Close()
		db.restart(t)
		ledger, b = start()
		pc = recreateCompanionNode(t, b.URL, pc)
		mac = recreateCompanionNode(t, b.URL, mac)
		syncNode(t, mac)
		if got := memoriesFromNode(t, mac); len(got) != 1 || got[0].ContentBody != "compact grid" {
			t.Fatal(got)
		}
		req := contracts.MemoryRetrieveRequest{OwnerID: m1OwnerID, RequestID: "lexical-miss", Scope: "personal", Keyword: "space-saving tiles", Purpose: "assist", ModelRoute: "local"}
		if res, err := ledger.Retrieve(ctx, req); err != nil || len(res.Items) != 0 {
			t.Fatal(res, err)
		}
		bundle, err := ledger.ExportLedger(ctx, m1OwnerID)
		if err != nil {
			t.Fatal(err)
		}
		if err := ledger.VerifyRestore(ctx, bundle, nil); err != nil {
			t.Fatal(err)
		}
		second := enqueueCreate(t, mac, "compact grid")
		syncNode(t, mac)
		sources := []contracts.SnapshotSource{}
		for _, id := range []string{created.Request.MemoryID, second.Request.MemoryID} {
			claim, err := ledger.GetClaim(ctx, m1OwnerID, id)
			if err != nil {
				t.Fatal(err)
			}
			sources = append(sources, contracts.SnapshotSource{MemoryID: id, ServerRevision: claim.CurrentRevision})
		}
		snapshot, err := ledger.Compile(ctx, contracts.CompileRequest{OwnerID: m1OwnerID, DeviceID: "worker", ExpectedLedgerEpoch: bundle.LedgerEpoch, CommandID: "layout", CompiledByModel: "local", ThroughRevision: sources[1].ServerRevision, Patches: []contracts.SnapshotPatch{m5CompilePatch("layout", "compact", "personal", "session", contracts.AspectWork, contracts.Tier1, sources...)}})
		if err != nil || snapshot.SnapshotVersion != 1 {
			t.Fatal(snapshot, err)
		}
		read := func(node *companionNode, tags string) contracts.UserSnapshot {
			t.Helper()
			code, raw := localCall(t, node, http.MethodGet, "/local/snapshot?task_tags="+tags+"&purpose=assist&model_route=local-fast", nil)
			if code != 200 {
				t.Fatal(code, string(raw))
			}
			return decodeLocal[contracts.UserSnapshot](t, raw)
		}
		if got := read(pc, "work"); len(got.Slots) != 1 || got.Slots[0].ValueCode != "compact" {
			t.Fatal(got)
		}
		if got := read(pc, "work,personal_dev"); len(got.Slots) != 0 {
			t.Fatal(got)
		}
		digest, err := ledger.PublishSnapshotDigest(ctx, m1OwnerID)
		if err != nil || digest == nil || len(digest.Changes) == 0 {
			t.Fatal(digest, err)
		}
		manifest := contracts.TurnContextManifest{OwnerID: m1OwnerID, DeviceID: "dispatcher", LedgerEpoch: bundle.LedgerEpoch, TurnID: "turn", RequestID: "req", Purpose: "assist", ModelRoute: "local-fast", SnapshotVersion: 1, LoadedAspects: []contracts.AspectID{contracts.AspectWork}, Materials: []contracts.TurnMaterial{{MaterialID: "material", Kind: "revision", RefID: sources[0].MemoryID, SHA256: strings.Repeat("a", 64), Scope: "personal", Aspect: contracts.AspectWork, Sources: sources[:1]}}}
		if _, err := ledger.RecordManifest(ctx, manifest); err != nil {
			t.Fatal(err)
		}
		query := contracts.TurnTraceQuery{Identity: contracts.Identity{OwnerID: m1OwnerID, DeviceID: "device-pc"}, LedgerEpoch: bundle.LedgerEpoch, TurnID: "turn"}
		if trace, err := ledger.Trace(ctx, query); err != nil || len(trace.SuppliedContext) != 1 || trace.SuppliedContext[0].Material == nil {
			t.Fatal(trace, err)
		}
		if _, err := pc.daemon.EnqueueMutation(contracts.MemoryMutationRequest{Operation: contracts.MutationForget, MemoryID: created.Request.MemoryID}); err != nil {
			t.Fatal(err)
		}
		syncNode(t, pc)
		b.Close()
		db.restart(t)
		ledger, b = start()
		mac = recreateCompanionNode(t, b.URL, mac)
		syncNode(t, mac)
		for _, item := range memoriesFromNode(t, mac) {
			if item.MemoryID == created.Request.MemoryID {
				t.Fatal(item)
			}
		}
		if got := read(mac, "work"); len(got.Slots) != 0 {
			t.Fatal(got)
		}
		if trace, err := ledger.Trace(ctx, query); err != nil || len(trace.SuppliedContext) != 1 || trace.SuppliedContext[0].Display != "[forgotten]" {
			t.Fatal(trace, err)
		}
	})
}
