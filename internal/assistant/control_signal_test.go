package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestMalformedControlSignalIngress(t *testing.T) {
	for _, tc := range []struct{ name, kind, payload string }{
		{"consumer syntax", "consumer_result", `{"status":`},
		{"consumer null", "consumer_result", `null`},
		{"consumer field type", "consumer_result", `{"status":42}`},
		{"consumer missing ids", "consumer_result", `{"status":"failed"}`},
		{"consumer missing action_id", "consumer_result", `{"task_id":"task-1","status":"failed"}`},
		{"consumer blank task_id", "consumer_result", `{"task_id":"   ","action_id":"act-1","status":"failed"}`},
		{"consumer status", "consumer_result", `{"task_id":"task-1","action_id":"act-1","status":"bogus"}`},
		{"consumer invalid artifact", "consumer_result", `{"task_id":"task-1","action_id":"act-1","status":"succeeded","artifacts":[{}]}`},
		{"consumer null artifacts", "consumer_result", `{"task_id":"task-1","action_id":"act-1","status":"succeeded","artifacts":null}`},
		{"consumer invalid artifact sha", "consumer_result", `{"task_id":"task-1","action_id":"act-1","status":"succeeded","artifacts":[{"path":"out.png","sha256":"not-a-sha"}]}`},
		{"node syntax", "node.ready", `{"node_id":`},
		{"node null", "node.ready", `null`},
		{"node field type", "node.ready", `{"node_id":42}`},
		{"node missing ID", "node.ready", `{"guard_state":"ready"}`},
		{"node busy guard_state", "node.ready", `{"node_id":"worker-1","guard_state":"busy"}`},
		{"node blank guard_state", "node.ready", `{"node_id":"worker-1","guard_state":"   "}`},
		{"node null guard_state", "node.ready", `{"node_id":"worker-1","guard_state":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := assistant.NewMemoryStore()
			server := assistant.NewServer(store, "test-token", nil)
			body := `{"source":"test","event_id":"ingress","kind":"` + tc.kind + `","payload":` + tc.payload + `}`
			req := httptest.NewRequest(http.MethodPost, "/v1/signals", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer test-token")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body)
			}
			pending, err := store.ListUnprocessedSignals(req.Context(), 10)
			if err != nil || len(pending) != 0 {
				t.Fatalf("pending = %v, err = %v", pending, err)
			}
		})
	}
}

func TestRawDeviceSignalCannotClaimOwnerOrCronSource(t *testing.T) {
	server := assistant.NewServerWithOptions(assistant.NewMemoryStore(), assistant.NewMemoryLedger(), "", map[string]assistant.DeviceIdentity{
		"device": {OwnerID: "owner", DeviceID: "device"},
	}, nil)
	for _, source := range []string{"web:device", "telegram:bot", "cron"} {
		body, err := json.Marshal(contracts.Signal{Source: source, EventID: "event", Kind: "message"})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/signals", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer device")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s: got %d", source, rec.Code)
		}
	}
}

func TestOversizedControlSignalIngress(t *testing.T) {
	store := assistant.NewMemoryStore()
	server := assistant.NewServer(store, "test-token", nil)
	body := `{"source":"test","event_id":"oversized","kind":"node.ready","payload":{"node_id":"worker"}}`
	body += strings.Repeat(" ", (1<<20)-len(body)) + "garbage"
	req := httptest.NewRequest(http.MethodPost, "/v1/signals", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-token")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body)
	}
	pending, err := store.ListUnprocessedSignals(req.Context(), 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending = %v, err = %v", pending, err)
	}
}

func TestMalformedControlSignalDrainsBatch(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	model := &stubModelClient{fn: func(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
		if req.Signal.EventID == "setup" {
			return assistant.TriageDecision{Decision: assistant.DecisionDelegate, Delegate: &assistant.DelegateSpec{Consumer: "test-worker"}}, nil
		}
		if req.Signal.EventID != "valid" {
			t.Fatalf("unexpected triage signal: %s", req.Signal.EventID)
		}
		return assistant.TriageDecision{Decision: assistant.DecisionIgnore}, nil
	}}
	var logs bytes.Buffer
	engine := assistant.NewEngine(store, model, slog.New(slog.NewJSONHandler(&logs, nil)))
	seed := func(id, kind, payload string) {
		t.Helper()
		inserted, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: id, Kind: kind, Payload: json.RawMessage(payload)})
		if err != nil || !inserted {
			t.Fatalf("seed %s: inserted=%v err=%v", id, inserted, err)
		}
	}
	seed("setup", "message", `{}`)
	if n, err := engine.ProcessBatch(ctx, 10); n != 1 || err != nil {
		t.Fatalf("setup batch: n=%d err=%v", n, err)
	}
	tasks, err := store.ListTasks(ctx, assistant.TaskFilter{})
	if err != nil || len(tasks) != 1 || tasks[0].Status != contracts.TaskWaitingConsumer {
		t.Fatalf("setup tasks = %+v, err = %v", tasks, err)
	}
	before := tasks[0]
	beforeEvents, err := store.ListTaskEvents(ctx, before.ID)
	if err != nil {
		t.Fatal(err)
	}

	seed("bad-json", "consumer_result", `{"summary":"private-consumer-json"`)
	seed("bad-ids", "consumer_result", `{"task_id":"`+before.ID+`","status":"failed","summary":"private-missing-action"}`)
	seed("bad-artifact", "consumer_result", `{"task_id":"`+before.ID+`","action_id":"act-art","status":"succeeded","artifacts":[{}]}`)
	seed("null-artifacts", "consumer_result", `{"task_id":"`+before.ID+`","action_id":"act-null-art","status":"succeeded","artifacts":null}`)
	seed("act-1:bogus-private-status", "consumer_result", `{"task_id":"`+before.ID+`","action_id":"act-1","status":"bogus-private-status"}`)
	seed("bad-node", "node.ready", `{"node_id":"private-node-json"`)
	seed("busy-node", "node.ready", `{"node_id":"worker-1","guard_state":"busy"}`)
	seed("blank-guard-node", "node.ready", `{"node_id":"worker-1","guard_state":"   "}`)
	seed("null-guard-node", "node.ready", `{"node_id":"worker-1","guard_state":null}`)
	seed("valid", "cron", `{}`)
	if n, err := engine.ProcessBatch(ctx, 10); n != 10 || err != nil {
		t.Fatalf("batch: n=%d err=%v, want 10 commits", n, err)
	}
	pending, err := store.ListUnprocessedSignals(ctx, 10)
	if err != nil || len(pending) != 0 || model.calls.Load() != 2 {
		t.Fatalf("pending = %v, err = %v, total triage calls = %d", pending, err, model.calls.Load())
	}
	after, err := store.GetTask(ctx, before.ID)
	if err != nil || !reflect.DeepEqual(after, &before) {
		t.Fatalf("task changed: before=%+v after=%+v err=%v", before, after, err)
	}
	afterEvents, err := store.ListTaskEvents(ctx, before.ID)
	if err != nil || !reflect.DeepEqual(afterEvents, beforeEvents) {
		t.Fatalf("task events changed: before=%+v after=%+v err=%v", beforeEvents, afterEvents, err)
	}

	for _, sentinel := range []string{"private-consumer-json", "private-missing-action", "bogus-private-status", "private-node-json"} {
		if strings.Contains(logs.String(), sentinel) {
			t.Fatalf("logs leaked payload sentinel %q", sentinel)
		}
	}
	kindCounts := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var record map[string]string
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("invalid structured log: %v", err)
		}
		if record["level"] != "ERROR" || record["source"] != "test" || record["event_id_hash"] == "" || record["event_id"] != "" || record["reason"] == "" {
			t.Fatalf("unexpected log record: %v", record)
		}
		kindCounts[record["kind"]]++
	}
	if kindCounts["consumer_result"] != 5 || kindCounts["node.ready"] != 4 {
		t.Fatalf("unexpected logged kind counts: %v", kindCounts)
	}
}

func TestMalformedControlSignalInvalidTransition(t *testing.T) {
	for _, status := range []string{"failed", "deferred"} {
		t.Run(status, func(t *testing.T) {
			testInvalidControlSignalTransition(t, status)
		})
	}
}

func testInvalidControlSignalTransition(t *testing.T, status string) {
	t.Helper()
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	for _, sig := range []contracts.Signal{
		{Source: "test", EventID: "setup", Kind: "message"},
		{Source: "test", EventID: "invalid-transition", Kind: "consumer_result", Payload: json.RawMessage(`{"task_id":"new-task","action_id":"act-transition","status":"` + status + `","error":"private-transition-detail","summary":"private-transition-detail"}`)},
	} {
		if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
			t.Fatalf("seed %s: inserted=%v err=%v", sig.EventID, inserted, err)
		}
	}
	task := &contracts.Task{ID: "new-task", Title: "New task", Status: contracts.TaskNew, Summary: "Original summary"}
	if committed, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "test", SignalEventID: "setup", Task: task, IsNewTask: true,
		CommittedAt: time.Unix(1, 0).UTC(),
	}); err != nil || !committed {
		t.Fatalf("setup: committed=%v err=%v", committed, err)
	}
	before, err := store.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	beforeEvents, err := store.ListTaskEvents(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	engine := assistant.NewEngine(store, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	if n, err := engine.ProcessBatch(ctx, 10); n != 1 || err != nil {
		t.Fatalf("batch: n=%d err=%v, want 1 commit", n, err)
	}
	after, err := store.GetTask(ctx, task.ID)
	if err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("task changed: before=%+v after=%+v err=%v", before, after, err)
	}
	afterEvents, err := store.ListTaskEvents(ctx, task.ID)
	if err != nil || !reflect.DeepEqual(afterEvents, beforeEvents) {
		t.Fatalf("task events changed: before=%+v after=%+v err=%v", beforeEvents, afterEvents, err)
	}
	pending, err := store.ListUnprocessedSignals(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending = %v, err = %v", pending, err)
	}
	if !strings.Contains(logs.String(), `"reason":"invalid task transition"`) || strings.Contains(logs.String(), "private-transition-detail") {
		t.Fatalf("unexpected transition log: %s", &logs)
	}
}

func TestNodeReadyPreservesRetryOnCorruptOutboxIntent(t *testing.T) {
	for _, tc := range []struct{ name, payload string }{
		{"malformed", `{"consumer":`},
		{"null", " \nnull\t"},
		{"array", "[]"},
		{"empty object", "{}"},
		{"non-object input", `{"input":42}`},
		{"null input", `{"consumer":"test-worker","operation":"run","input":null}`},
		{"missing input", `{"consumer":"test-worker","operation":"run"}`},
		{"mismatched task_id", `{"task_id":"other-task","consumer":"test-worker","operation":"run","input":{}}`},
		{"mismatched consumer", `{"task_id":"waiting-task","consumer":"other-worker","operation":"run","input":{}}`},
		{"mismatched operation", `{"task_id":"waiting-task","consumer":"test-worker","operation":"other-op","input":{}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := assistant.NewMemoryStore()
			for _, sig := range []contracts.Signal{
				{Source: "test", EventID: "setup", Kind: "message"},
				{Source: "test", EventID: "ready", Kind: "node.ready", Payload: json.RawMessage(`{"node_id":"worker"}`)},
			} {
				if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
					t.Fatalf("seed %s: inserted=%v err=%v", sig.EventID, inserted, err)
				}
			}
			task := &contracts.Task{ID: "waiting-task", Title: "Waiting task", Status: contracts.TaskWaitingWorker}
			action := contracts.OutboxAction{
				ActionID: "stored", TaskID: task.ID, Consumer: "test-worker", Operation: "run",
				Payload: json.RawMessage(tc.payload),
			}
			if committed, err := store.CommitDecision(ctx, assistant.DecisionCommit{
				SignalSource: "test", SignalEventID: "setup", Task: task, IsNewTask: true,
				OutboxActions: []contracts.OutboxAction{action},
			}); err != nil || !committed {
				t.Fatalf("setup: committed=%v err=%v", committed, err)
			}
			engine := assistant.NewEngine(store, nil, nil)
			if n, err := engine.ProcessBatch(ctx, 10); n != 0 || err == nil || !strings.HasSuffix(err.Error(), ": corrupt outbox work intent payload") {
				t.Fatalf("batch: n=%d err=%v, want corrupt outbox work intent payload", n, err)
			}
			pending, err := store.ListUnprocessedSignals(ctx, 10)
			if err != nil || len(pending) != 1 || pending[0].Signal.EventID != "ready" {
				t.Fatalf("pending = %v, err = %v", pending, err)
			}
			actions, err := store.ListOutboxByTask(ctx, task.ID)
			if err != nil || len(actions) != 1 || actions[0].ActionID != action.ActionID {
				t.Fatalf("outbox = %v, err = %v", actions, err)
			}
			gotTask, err := store.GetTask(ctx, task.ID)
			if err != nil || gotTask.Status != contracts.TaskWaitingWorker {
				t.Fatalf("task = %+v, err = %v, want waiting_worker", gotTask, err)
			}
		})
	}
}

type controlSignalGetTaskErrorStore struct {
	assistant.Store
	err error
}

func (s controlSignalGetTaskErrorStore) GetTask(context.Context, string) (*contracts.Task, error) {
	return nil, s.err
}

type controlSignalCommitErrorStore struct {
	assistant.Store
	err error
}

func (s controlSignalCommitErrorStore) CommitDecision(context.Context, assistant.DecisionCommit) (bool, error) {
	return false, s.err
}

func TestMalformedControlSignalDiscardCommitErrorOmitsRawEventID(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	const sentinel = "private-discard-status-sentinel"
	sig := contracts.Signal{
		Source:  "test",
		EventID: "act-1:" + sentinel,
		Kind:    "consumer_result",
		Payload: json.RawMessage(`{"task_id":"task","action_id":"act-1","status":"` + sentinel + `"}`),
	}
	if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
		t.Fatalf("seed: inserted=%v err=%v", inserted, err)
	}
	commitErr := errors.New("temporary commit failure")
	var logs bytes.Buffer
	engine := assistant.NewEngine(controlSignalCommitErrorStore{Store: store, err: commitErr}, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	n, err := engine.ProcessBatch(ctx, 10)
	if n != 0 || !errors.Is(err, commitErr) {
		t.Fatalf("batch: n=%d err=%v, want %v", n, err, commitErr)
	}
	if strings.Contains(err.Error(), sentinel) || strings.Contains(logs.String(), sentinel) {
		t.Fatalf("discard error or logs leaked sentinel: err=%v logs=%s", err, logs.String())
	}
}

func TestMalformedControlSignalPreservesRetryOnStoreError(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	sig := contracts.Signal{
		Source: "test", EventID: "retry", Kind: "consumer_result",
		Payload: json.RawMessage(`{"task_id":"task","action_id":"action","status":"succeeded"}`),
	}
	if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
		t.Fatalf("seed: inserted=%v err=%v", inserted, err)
	}
	dbErr := errors.New("temporary database error")
	engine := assistant.NewEngine(controlSignalGetTaskErrorStore{Store: store, err: dbErr}, nil, nil)
	if n, err := engine.ProcessBatch(ctx, 10); n != 0 || !errors.Is(err, dbErr) {
		t.Fatalf("batch: n=%d err=%v, want %v", n, err, dbErr)
	}
	pending, err := store.ListUnprocessedSignals(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].Signal.EventID != sig.EventID {
		t.Fatalf("pending = %v, err = %v", pending, err)
	}
}
