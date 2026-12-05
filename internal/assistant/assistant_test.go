package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/consumers/dagu"
	"github.com/open-personal-ai/framework/adapters/consumers/reply"
	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

type stubModelClient struct {
	fn    func(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error)
	calls atomic.Int32
}

func (s *stubModelClient) Triage(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	s.calls.Add(1)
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

func TestR2OlderWaitingTaskNotHiddenByCompletedTasks(t *testing.T) {
	store := assistant.NewMemoryStore()
	model := &stubModelClient{fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
		switch req.Signal.Kind {
		case "setup":
			return assistant.TriageDecision{Decision: assistant.DecisionClarify, TaskTitle: "older"}, nil
		case "finish":
			return assistant.TriageDecision{Decision: assistant.DecisionFastReply}, nil
		}
		if len(req.ActiveTasks) != 1 || req.ActiveTasks[0].Title != "older" || req.ActiveTasks[0].Status != contracts.TaskWaitingUser {
			t.Fatalf("active tasks: %+v", req.ActiveTasks)
		}
		return assistant.TriageDecision{Decision: assistant.DecisionIgnore}, nil
	}}
	engine := assistant.NewEngine(store, model, nil)
	now := time.Unix(0, 0)
	engine.SetClock(func() time.Time { now = now.Add(time.Second); return now })
	processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: "older", Kind: "setup"})
	for i := 0; i < 55; i++ {
		processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: fmt.Sprint(i), Kind: "finish"})
	}
	processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: "inspect", Kind: "inspect"})
}

func TestR3NodeReadyWakesAllMatchingWaitingTasks(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	model := &stubModelClient{fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
		return assistant.TriageDecision{Decision: assistant.DecisionDelegate, TaskTitle: req.Signal.Kind, Delegate: &assistant.DelegateSpec{Consumer: "dagu", Constraints: contracts.ConsumerConstraints{WorkerSelector: map[string]string{"node": req.Signal.Kind}}}}, nil
	}}
	engine := assistant.NewEngine(store, model, nil)
	for i, node := range []string{"worker-xps", "worker-mac", "worker-xps"} {
		processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: fmt.Sprint(i), Kind: node})
	}
	actions, _ := store.ClaimPendingOutbox(ctx, 0)
	for _, a := range actions {
		raw, _ := json.Marshal(contracts.ConsumerResult{TaskID: a.TaskID, ActionID: a.ActionID, Status: "deferred"})
		processTestSignal(t, store, engine, contracts.Signal{Source: "dagu", EventID: a.ActionID, Kind: "consumer_result", Payload: raw})
	}
	processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: "ready", Kind: "node.ready", Payload: json.RawMessage(`{"node_id":"worker-xps"}`)})
	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	if len(tasks) != 3 {
		t.Fatalf("tasks: %v", tasks)
	}
	for _, task := range tasks {
		status, count := contracts.TaskWaitingConsumer, 2
		if task.Title == "worker-mac" {
			status, count = contracts.TaskWaitingWorker, 1
		}
		out, _ := store.ListOutboxByTask(ctx, task.ID)
		if task.Status != status || len(out) != count {
			t.Fatalf("%s: %s, %d actions", task.Title, task.Status, len(out))
		}
	}
}

func TestR3ParentTwoChildrenConcurrentCompletionSingleFinalReply(t *testing.T) {
	for _, children := range []bool{true, false} {
		t.Run(fmt.Sprintf("linked=%v", children), func(t *testing.T) {
			ctx := context.Background()
			store := assistant.NewMemoryStore()
			specs := []assistant.DelegateSpec{}
			for _, node := range []string{"xps", "mac"} {
				spec := assistant.DelegateSpec{Consumer: "consumer.dagu", Constraints: contracts.ConsumerConstraints{WorkerSelector: map[string]string{"node": node}}}
				if children {
					spec.ChildTitle = node
				}
				specs = append(specs, spec)
			}
			model := &stubModelClient{fn: func(context.Context, assistant.TriageRequest) (assistant.TriageDecision, error) {
				return assistant.TriageDecision{Decision: assistant.DecisionDelegate, TaskTitle: "parent", Delegates: specs}, nil
			}}
			engine := assistant.NewEngine(store, model, nil)
			processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: "delegate", Kind: "message", ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "chat"}})
			actions, _ := store.ClaimPendingOutbox(ctx, 0)
			if len(actions) != 2 {
				t.Fatalf("delegates: %v", actions)
			}
			parentID := actions[0].TaskID
			for i, a := range actions {
				if children {
					child, err := store.GetTask(ctx, a.TaskID)
					if err != nil || child.ParentTaskID == "" {
						t.Fatalf("child: %+v %v", child, err)
					}
					parentID = child.ParentTaskID
				}
				raw, _ := json.Marshal(contracts.ConsumerResult{TaskID: a.TaskID, ActionID: a.ActionID, Status: "succeeded", WorkerID: specs[i].Constraints.WorkerSelector["node"], ExternalRunID: fmt.Sprintf("dagu-%d", i), Summary: fmt.Sprintf("report-%d", i)})
				sig := contracts.Signal{Source: "dagu", EventID: a.ActionID, Kind: "consumer_result", Payload: raw}
				if ok, err := store.AckOutboxWithResult(ctx, a.ActionID, time.Now(), &sig); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			for i := 0; i < 2; i++ {
				if n, err := engine.ProcessBatch(ctx, 1); n != 1 || err != nil {
					t.Fatal(n, err)
				}
				parent, err := store.GetTask(ctx, parentID)
				if err != nil {
					t.Fatal(err)
				}
				replies, _ := store.ClaimPendingOutbox(ctx, 0)
				if i == 0 {
					if parent.Status != contracts.TaskWaitingConsumer || len(replies) != 0 {
						t.Fatal(parent, replies)
					}
					continue
				}
				if parent.Status != contracts.TaskCompleted || len(replies) != 1 || replies[0].Consumer != "reply.telegram" || replies[0].TaskID != parentID {
					t.Fatal(parent, replies)
				}
				for _, want := range []string{"dagu-0", "dagu-1", "report-0", "report-1"} {
					if !strings.Contains(parent.Summary, want) || !strings.Contains(string(replies[0].Payload), want) {
						t.Fatalf("missing %s in parent/reply", want)
					}
				}
			}
		})
	}
}

func TestR4EngineInjectsMemoryContextAndHandlesDreamCycleWithTierCApproval(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	note := "Prefer concise reports"
	model := &stubModelClient{fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
		if len(req.ContextNotes) != 1 || req.ContextNotes[0] != note {
			t.Fatal(req.ContextNotes)
		}
		return assistant.TriageDecision{Decision: assistant.DecisionFastReply}, nil
	}}
	engine := assistant.NewEngine(store, model, nil)
	engine.SetContextNotesProvider(func(context.Context, contracts.Signal) ([]string, error) { return []string{note}, nil })
	for i, revision := range []string{note, "Include supporting evidence"} {
		note = revision
		processTestSignal(t, store, engine, contracts.Signal{Source: "test", EventID: fmt.Sprint(i), Kind: "message"})
	}
	engine.SetDreamHandler(func(_ context.Context, sig contracts.Signal) (*assistant.DreamOutcome, error) {
		out := &assistant.DreamOutcome{RunID: "dream-1"}
		if sig.EventID == "approval" {
			out.TierCProposals = []contracts.ImprovementProposal{{ID: "proposal-1", Target: "preferences", Diff: "+evidence"}}
		}
		return out, nil
	})
	for _, id := range []string{"empty", "approval"} {
		processTestSignal(t, store, engine, contracts.Signal{Source: "cron", EventID: id, Kind: "cron.dream_cycle", ReplyTarget: &contracts.ReplyTarget{Channel: "telegram"}})
	}
	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{ExcludeTerminal: true})
	if model.calls.Load() != 2 || len(tasks) != 1 || tasks[0].Status != contracts.TaskWaitingApproval || tasks[0].Title != "Approve Tier C dreaming proposals" {
		t.Fatal(model.calls.Load(), tasks)
	}
	for _, want := range []string{"proposal-1", "preferences", "+evidence"} {
		if !strings.Contains(tasks[0].Summary, want) {
			t.Fatal(tasks[0].Summary)
		}
	}
	replies, _ := store.ListOutboxByTask(ctx, tasks[0].ID)
	if len(replies) != 1 || replies[0].Consumer != "reply.telegram" {
		t.Fatal(replies)
	}
}

func TestSignalReplayIdempotency(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

	model := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			return assistant.TriageDecision{
				Decision:     assistant.DecisionFastReply,
				TaskTitle:    "Quick question",
				Rationale:    "direct answer",
				ReplyText:    "Hello back",
				CompleteTask: boolPtr(true),
			}, nil
		},
	}
	engine := assistant.NewEngine(store, model, nil)

	sig := contracts.Signal{
		SchemaVersion: "1",
		Source:        "telegram",
		EventID:       "tg-1001",
		EmittedAt:     time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC),
		Actor:         "telegram:42",
		ReplyTarget:   &contracts.ReplyTarget{Channel: "telegram", Address: "42"},
		Kind:          "message",
		Payload:       json.RawMessage(`{"text":"status?"}`),
	}

	inserted, err := store.IngestSignal(ctx, sig)
	if err != nil || !inserted {
		t.Fatalf("first ingest failed: inserted=%v err=%v", inserted, err)
	}
	// Replay identical (source, event_id)
	inserted2, err := store.IngestSignal(ctx, sig)
	if err != nil || inserted2 {
		t.Fatalf("expected duplicate replay inserted=false err=nil, got inserted=%v err=%v", inserted2, err)
	}

	processed, err := engine.ProcessBatch(ctx, 10)
	if err != nil || processed != 1 {
		t.Fatalf("expected 1 processed signal, got %d err=%v", processed, err)
	}

	// Replay again after commit
	inserted3, err := store.IngestSignal(ctx, sig)
	if err != nil || inserted3 {
		t.Fatalf("expected post-commit replay inserted=false, got %v err=%v", inserted3, err)
	}
	processed2, err := engine.ProcessBatch(ctx, 10)
	if err != nil || processed2 != 0 {
		t.Fatalf("expected 0 processed on replay, got %d err=%v", processed2, err)
	}

	tasks, err := store.ListTasks(ctx, assistant.TaskFilter{})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("expected exactly 1 task, got %d err=%v", len(tasks), err)
	}
	outbox, err := store.ListOutboxByTask(ctx, tasks[0].ID)
	if err != nil || len(outbox) != 1 {
		t.Fatalf("expected exactly 1 outbox action, got %d err=%v", len(outbox), err)
	}
	if got := model.calls.Load(); got != 1 {
		t.Fatalf("expected model called once, got %d", got)
	}
}

func TestTaskFSMRejectsInvalidTransitions(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	engine := assistant.NewEngine(store, nil, nil)

	invalidPairs := [][2]contracts.TaskStatus{
		{contracts.TaskNew, contracts.TaskCompleted},
		{contracts.TaskNew, contracts.TaskWaitingUser},
		{contracts.TaskWaitingUser, contracts.TaskWaitingConsumer},
		{contracts.TaskCompleted, contracts.TaskActive},
		{contracts.TaskFailed, contracts.TaskActive},
		{contracts.TaskActive, contracts.TaskActive},
	}
	for _, pair := range invalidPairs {
		if err := engine.ValidateTransition(pair[0], pair[1]); !errors.Is(err, assistant.ErrInvalidTransition) {
			t.Fatalf("expected ErrInvalidTransition for %s -> %s, got %v", pair[0], pair[1], err)
		}
	}

	// Verify CommitDecision itself rejects invalid transition chain atomically.
	_, err := store.IngestSignal(ctx, contracts.Signal{
		Source:  "test",
		EventID: "ev-bad-fsm",
		Kind:    "message",
		Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("ingest failed: %v", err)
	}
	committed, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  "test",
		SignalEventID: "ev-bad-fsm",
		Task: &contracts.Task{
			ID:     "task-bad",
			Title:  "Bad jump",
			Status: contracts.TaskCompleted,
		},
		IsNewTask: true,
		Events: []contracts.TaskEvent{
			{
				ID:            "evt-1",
				TaskID:        "task-bad",
				SignalSource:  "test",
				SignalEventID: "ev-bad-fsm",
				FromStatus:    contracts.TaskNew,
				ToStatus:      contracts.TaskCompleted,
				Rationale:     "illegal direct jump",
			},
		},
	})
	if committed || !errors.Is(err, assistant.ErrInvalidTransition) {
		t.Fatalf("expected rejected invalid transition commit, got committed=%v err=%v", committed, err)
	}
	// Ensure store remains untouched after failed atomic commit.
	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	if len(tasks) != 0 {
		t.Fatalf("expected 0 tasks after rejected commit, got %d", len(tasks))
	}
}

func TestMilestone1_ClarifyRestartAndComplete(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

	var sentReplies []string
	var replyMu sync.Mutex
	tgServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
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
	engine1 := assistant.NewEngine(store, model1, nil)
	disp1 := assistant.NewDispatcher(store, 3, nil)
	disp1.Register(reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: tgServer.URL,
		TelegramToken:   "test-bot-token",
	}))

	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:      "telegram",
		EventID:     "tg-m1-1",
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100"},
		Kind:        "message",
		Payload:     json.RawMessage(`{"text":"Summarize the meeting notes"}`),
	})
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
	engine2 := assistant.NewEngine(store, model2, nil)
	disp2 := assistant.NewDispatcher(store, 3, nil)
	disp2.Register(reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: tgServer.URL,
		TelegramToken:   "test-bot-token",
	}))

	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:      "telegram",
		EventID:     "tg-m1-2",
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100"},
		Kind:        "message",
		Payload:     json.RawMessage(`{"text":"2026-11-24"}`),
	})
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
	if len(sentReplies) != 2 {
		t.Fatalf("expected 2 replies (clarify + final), got %v", sentReplies)
	}
	if !strings.Contains(sentReplies[1], "2026-11-24") {
		t.Fatalf("unexpected final reply: %q", sentReplies[1])
	}
}

func TestMilestone2_MultiSourceAttachAndReplay(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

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

	engine := assistant.NewEngine(store, model, nil)

	// 1. Telegram signal opens the task.
	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:      "telegram",
		EventID:     "tg-200",
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "555"},
		Kind:        "message",
		Payload:     json.RawMessage(`{"text":"Track the MonoGame shader spec"}`),
	})
	_, err := engine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process telegram failed: %v", err)
	}
	tasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	trackedTaskID = tasks[0].ID

	// 2. Email signal attaches to the same task.
	emailSig := contracts.Signal{
		Source:      "email",
		EventID:     "email-related-1",
		ReplyTarget: &contracts.ReplyTarget{Channel: "email", Address: "thread:abc"},
		Kind:        "message",
		Payload:     json.RawMessage(`{"subject":"Re: MonoGame shader note","text":"Attached spec.pdf"}`),
	}
	_, _ = store.IngestSignal(ctx, emailSig)
	_, err = engine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process email failed: %v", err)
	}

	// 3. Redeliver same email across restart -> zero extra outbox actions.
	restartedEngine := assistant.NewEngine(store, model, nil)
	inserted, err := store.IngestSignal(ctx, emailSig)
	if err != nil || inserted {
		t.Fatalf("expected duplicate email ignored, got inserted=%v err=%v", inserted, err)
	}
	if n, err := restartedEngine.ProcessBatch(ctx, 10); err != nil || n != 0 {
		t.Fatalf("expected 0 processed on replay, got %d err=%v", n, err)
	}

	// 4. Unrelated update stays separate.
	_, _ = store.IngestSignal(ctx, contracts.Signal{
		Source:  "github",
		EventID: "gh-unrelated-9",
		Kind:    "github.issues",
		Payload: json.RawMessage(`{"title":"unrelated issue"}`),
	})
	_, err = restartedEngine.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("process unrelated failed: %v", err)
	}

	allTasks, _ := store.ListTasks(ctx, assistant.TaskFilter{})
	if len(allTasks) != 2 {
		t.Fatalf("expected 2 separate tasks, got %d", len(allTasks))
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

func TestMilestone3_DaguDelegationWorkerWakeAndFinalReply(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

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
				DAGRunID string `json:"dagRunId"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			daguMu.Lock()
			enqueuedIDs = append(enqueuedIDs, body.DAGRunID)
			daguMu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRunId": body.DAGRunID,
				"workerId": "worker-xps",
				"status":   "succeeded",
				"summary":  "Build and tests passed on worker-xps",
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
		finalReplies = append(finalReplies, body["text"].(string))
		w.WriteHeader(http.StatusOK)
	}))
	defer replyServer.Close()

	model := &stubModelClient{
		fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
			return assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Run build on worker-xps",
				Rationale: "requires xps build environment",
				Delegate: &assistant.DelegateSpec{
					Consumer:  dagu.ConsumerName,
					Operation: "enqueue_dag",
					Constraints: contracts.ConsumerConstraints{
						DataPolicy:     "local_only",
						WorkerSelector: map[string]string{"node": "worker-xps"},
					},
					Input: json.RawMessage(`{"dag":"xps-build","params":{"branch":"main"}}`),
				},
			}, nil
		},
	}

	engine := assistant.NewEngine(store, model, nil)
	dispatcher := assistant.NewDispatcher(store, 3, nil)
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
	if len(tasks) != 1 || tasks[0].Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected task in waiting_worker, got %+v", tasks)
	}
	taskID := tasks[0].ID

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

	taskAfterWake, _ := store.GetTask(ctx, taskID)
	if taskAfterWake.Status != contracts.TaskWaitingConsumer {
		t.Fatalf("expected task waiting_consumer after node.ready, got %s", taskAfterWake.Status)
	}

	// 3. Dispatcher executes Dagu -> ingests consumer_result(succeeded) -> Engine completes task + emits reply -> Dispatcher sends final reply.
	if n, err := dispatcher.DispatchBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("dagu dispatch failed: n=%d err=%v", n, err)
	}
	if n, err := engine.ProcessBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("consumer_result processing failed: n=%d err=%v", n, err)
	}
	if n, err := dispatcher.DispatchBatch(ctx, 10); err != nil || n != 1 {
		t.Fatalf("final reply dispatch failed: n=%d err=%v", n, err)
	}

	finalTask, _ := store.GetTask(ctx, taskID)
	if finalTask.Status != contracts.TaskCompleted {
		t.Fatalf("expected task completed, got %s", finalTask.Status)
	}
	if len(enqueuedIDs) != 1 {
		t.Fatalf("expected 1 Dagu enqueue, got %d", len(enqueuedIDs))
	}
	if len(finalReplies) != 1 || !strings.Contains(finalReplies[0], "worker-xps") {
		t.Fatalf("expected 1 final reply referencing worker-xps, got %v", finalReplies)
	}
}

func TestCrashAfterDispatchBeforeAck_ZeroDuplicateDaguEnqueues(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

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

	engine := assistant.NewEngine(store, model, nil)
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
	dispCrash := assistant.NewDispatcher(store, 3, nil)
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
	dispRecovered := assistant.NewDispatcher(store, 3, nil)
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
}

func TestOpenAIModelClientContract(t *testing.T) {
	var gotAuth string
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"choices": [{
				"message": {
					"role": "assistant",
					"content": "` + "```json\\n{\\\"decision\\\":\\\"fast_reply\\\",\\\"task_title\\\":\\\"Ping\\\",\\\"reply_text\\\":\\\"Pong\\\"}\\n```" + `"
				}
			}]
		}`))
	}))
	defer hub.Close()

	client := assistant.NewOpenAIModelClient(hub.URL, "hub-secret-token", "pool/local-fast")
	dec, err := client.Triage(context.Background(), assistant.TriageRequest{
		Signal: contracts.Signal{Source: "test", EventID: "1", Kind: "message", Payload: json.RawMessage(`{"text":"ping"}`)},
	})
	if err != nil {
		t.Fatalf("triage failed: %v", err)
	}
	if gotAuth != "Bearer hub-secret-token" {
		t.Fatalf("unexpected auth header: %q", gotAuth)
	}
	if dec.Decision != assistant.DecisionFastReply || dec.ReplyText != "Pong" {
		t.Fatalf("unexpected decision: %+v", dec)
	}
}

func TestHTTPServerAuthSignalsTasksAndLogRedaction(t *testing.T) {
	store := assistant.NewMemoryStore()
	secret := "super-secret-bearer-token-98765"
	var logBuf bytes.Buffer
	logger := logging.NewJSONLogger(&logBuf, 0, secret)

	srv := assistant.NewServer(store, secret, logger)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. /healthz works without auth.
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz failed: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// 2. Unauthorized request is rejected and does NOT leak secret in logs.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/tasks", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	// 3. POST /v1/signals accepts new signal (202) and deduplicates replay (200).
	sigBody := `{"source":"telegram","event_id":"tg-http-1","kind":"message","payload":{"text":"hi"}}`
	postSignal := func() int {
		r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/signals", strings.NewReader(sigBody))
		r.Header.Set("Authorization", "Bearer "+secret)
		r.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatalf("post signal failed: %v", err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}
	if code := postSignal(); code != http.StatusAccepted {
		t.Fatalf("expected 202 on first signal, got %d", code)
	}
	if code := postSignal(); code != http.StatusOK {
		t.Fatalf("expected 200 on duplicate signal, got %d", code)
	}

	// Process signal so task exists, then query GET /v1/tasks and GET /v1/tasks/{id}.
	engine := assistant.NewEngine(store, &stubModelClient{
		fn: func(_ context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
			return assistant.TriageDecision{
				Decision:  assistant.DecisionFastReply,
				TaskTitle: "Greeting",
				ReplyText: "Hello!",
			}, nil
		},
	}, logger)
	_, _ = engine.ProcessBatch(context.Background(), 10)

	listReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/tasks", nil)
	listReq.Header.Set("Authorization", "Bearer "+secret)
	listResp, err := http.DefaultClient.Do(listReq)
	if err != nil || listResp.StatusCode != http.StatusOK {
		t.Fatalf("list tasks failed: %v err=%v", listResp, err)
	}
	var listPayload struct {
		Tasks []contracts.Task `json:"tasks"`
	}
	_ = json.NewDecoder(listResp.Body).Decode(&listPayload)
	listResp.Body.Close()
	if len(listPayload.Tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(listPayload.Tasks))
	}

	getReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/tasks/"+listPayload.Tasks[0].ID, nil)
	getReq.Header.Set("Authorization", "Bearer "+secret)
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil || getResp.StatusCode != http.StatusOK {
		t.Fatalf("get task detail failed: %v err=%v", getResp, err)
	}
	var detail assistant.TaskDetail
	_ = json.NewDecoder(getResp.Body).Decode(&detail)
	getResp.Body.Close()
	if detail.Task.ID != listPayload.Tasks[0].ID || len(detail.Events) == 0 {
		t.Fatalf("unexpected task detail: %+v", detail)
	}

	if strings.Contains(logBuf.String(), secret) {
		t.Fatalf("auth secret leaked into JSON logs: %s", logBuf.String())
	}
}

func TestStrictConfigValidation(t *testing.T) {
	// Rejects unknown JSON fields.
	_, err := config.DecodeStrictJSON[assistant.Config]([]byte(`{"model_hub_url":"http://127.0.0.1:14000","unknown_key":true}`))
	if err == nil {
		t.Fatal("expected unknown field error")
	}

	// Rejects non-loopback listen_addr without allow_non_loopback.
	cfg := assistant.Config{
		ListenAddr:  "0.0.0.0:18080",
		ModelHubURL: "http://127.0.0.1:14000",
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected non-loopback bind rejection")
	}
}
