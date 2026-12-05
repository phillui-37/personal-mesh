package assistant_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestDevicesCommandIdleBusyOfflineAndTaskCounts(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	store := assistant.NewMemoryStore()

	// Seed 2 non-terminal tasks:
	// 1) task-run-1 waiting_consumer with an outbox action matching a live running Dagu run on edge-node1
	// 2) task-pend-1 waiting_approval (pending)
	_, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:workstation-a", EventID: "seed-1", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	l1, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now)
	if err != nil || l1 == nil {
		t.Fatalf("claim seed-1: %v %v", l1, err)
	}
	t1 := &contracts.Task{
		ID: "task-run-1", Title: "Build job", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	t2 := &contracts.Task{
		ID: "task-pend-1", Title: "Pending approval", Status: contracts.TaskWaitingApproval,
		OriginChannel: &contracts.ReplyTarget{Channel: "web", Address: "workstation-a"},
		Revision:      1, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, l1.Seq, "w1", assistant.DecisionCommit{
		SignalSource:    l1.Signal.Source,
		SignalEventID:   l1.Signal.EventID,
		Task:            t1,
		IsNewTask:       true,
		AdditionalTasks: []assistant.TaskCommitUpdate{{Task: t2, IsNewTask: true}},
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-run-1", TaskID: t1.ID, Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
		},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Mock edge health probe + Dagu runs endpoint (1 linked running run + 1 unlinked queued run).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/edge/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/v1/dag-runs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRuns": []map[string]any{
					{"dagRunId": "act-run-1", "statusLabel": "running", "workerId": "edge-node1"},
					{"dagRunId": "cron-queued-1", "statusLabel": "queued", "workerId": ""},
					{"dagRunId": "old-done-1", "statusLabel": "succeeded", "workerId": "edge-node1"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tracker := assistant.NewDeviceActivityTracker(map[string]assistant.DeviceIdentity{
		"tok-a":   {OwnerID: "owner-1", DeviceID: "workstation-a", Role: "user"},
		"tok-b":   {OwnerID: "owner-1", DeviceID: "laptop-b", Role: "user"},
		"tok-w":   {OwnerID: "owner-1", DeviceID: "edge-worker", Role: "worker"},
		"tok-ver": {OwnerID: "owner-1", DeviceID: "test-verifier", Role: "verifier"},
	})
	tracker.RecordSeen("workstation-a", now.Add(-15*time.Second))
	tracker.RecordSeen("laptop-b", now.Add(-10*time.Minute)) // stale -> offline

	provider := func(dctx context.Context) (assistant.DeviceFleetSnapshot, error) {
		return assistant.BuildDeviceFleetSnapshot(dctx, store, assistant.DeviceFleetConfig{
			Tracker:        tracker,
			RouteProbeURLs: map[string]string{"edge": srv.URL + "/edge/healthz"},
			DaguBaseURL:    srv.URL,
			StaleAfter:     3 * time.Minute,
			HTTPClient:     srv.Client(),
		}, now)
	}

	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{PollInterval: 5 * time.Millisecond},
		assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			DeviceStatus: provider,
		}),
		assistant.RuleFirstClassifier{},
		nil,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1",
		Source:        "telegram:bot",
		EventID:       "cmd-devices-1",
		Provider:      "telegram",
		Lane:          contracts.LaneInteractive,
		ReplyTarget:   &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
		Kind:          "user.message",
		Payload:       json.RawMessage(`{"text":"/devices"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "l1"); err != nil || !claimed {
		t.Fatalf("StepLane(/devices) claimed=%v err=%v", claimed, err)
	}

	outbox, err := store.ClaimPendingOutbox(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	var replyText string
	for _, act := range outbox {
		if act.Consumer != "reply.telegram" {
			continue
		}
		var intent contracts.WorkIntent
		if err := json.Unmarshal(act.Payload, &intent); err != nil {
			t.Fatal(err)
		}
		var rp assistant.ReplyPayload
		if err := json.Unmarshal(intent.Input, &rp); err != nil {
			t.Fatal(err)
		}
		replyText = rp.Text
	}
	if replyText == "" {
		t.Fatal("expected telegram reply for /devices")
	}
	for _, want := range []string{
		"Devices: 3 (1 busy, 1 idle, 1 offline) | Tasks: 1 working, 2 pending",
		"edge-worker [worker]: busy | working: 1, pending: 0",
		"workstation-a [user]: idle | working: 0, pending: 1",
		"laptop-b [user]: offline | working: 0, pending: 0",
	} {
		if !strings.Contains(replyText, want) {
			t.Fatalf("/devices reply missing %q\ngot:\n%s", want, replyText)
		}
	}
	if strings.Contains(replyText, "test-verifier") {
		t.Fatalf("synthetic verifier role should be excluded from /devices:\n%s", replyText)
	}
}
