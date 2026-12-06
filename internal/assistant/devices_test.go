package assistant_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestDevicesCommandIdleBusyOfflineAndTaskCounts(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	store := assistant.NewMemoryStore()

	// Seed 4 non-terminal tasks:
	// 1) task-run-1 waiting_consumer with an outbox action matching a live running Dagu run on edge-node1
	// 2) task-pend-1 waiting_approval on the control plane
	// 3) task-assigned-1 waiting_consumer on a worker identified by its hostname
	// 4) a pooled task linked to a queued run without a worker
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
		SignalSource:  l1.Signal.Source,
		SignalEventID: l1.Signal.EventID,
		Task:          t1,
		IsNewTask:     true,
		AdditionalTasks: []assistant.TaskCommitUpdate{
			{Task: t2, IsNewTask: true},
			{Task: &contracts.Task{
				ID: "task-assigned-1", Title: "Assigned job", Status: contracts.TaskWaitingConsumer,
				Summary: "worker=edge-node1", OriginChannel: t2.OriginChannel,
				Revision: 1, CreatedAt: now, UpdatedAt: now,
			}, IsNewTask: true},
			{Task: &contracts.Task{
				ID: "task-queued", Title: "Queued job", Status: contracts.TaskWaitingConsumer,
				Pool: contracts.PoolCodingStandard, OriginChannel: t2.OriginChannel,
				Revision: 1, CreatedAt: now, UpdatedAt: now,
			}, IsNewTask: true},
		},
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-run-1", TaskID: t1.ID, Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
			{ActionID: "act-queued", TaskID: "task-queued", Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
		},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Mock edge health probe and Dagu runs endpoint.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/edge/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/v1/dag-runs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRuns": []map[string]any{
					{"dagRunId": "act-run-1", "statusLabel": "running", "workerId": "edge-node1"},
					{"dagRunId": "act-queued", "statusLabel": "queued", "workerId": "none"},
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
		"tok-c":   {OwnerID: "owner-1", DeviceID: "control-plane", Role: "server"},
		"tok-ver": {OwnerID: "owner-1", DeviceID: "test-verifier", Role: "verifier"},
	})
	tracker.RecordSeen("control-plane", now)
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
		"Devices: 4 (1 busy, 2 idle, 1 offline) | Tasks: 1 working, 4 pending",
		"edge-worker [worker]: busy | working: 1, pending: 1",
		"control-plane [server]: idle | working: 0, pending: 2",
		"workstation-a [user]: idle | working: 0, pending: 0",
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

func TestDevicesOwnerIsolationMultiActionRedirectAndPartial(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	store := assistant.NewMemoryStore()

	// 1. Two-owner denial: web signal from another owner must be rejected before invoking provider.
	providerCalled := false
	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{PollInterval: 5 * time.Millisecond},
		assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			AuthorizedOwnerID: "owner-1",
			DeviceStatus: func(_ context.Context) (assistant.DeviceFleetSnapshot, error) {
				providerCalled = true
				return assistant.DeviceFleetSnapshot{}, nil
			},
		}),
		assistant.RuleFirstClassifier{},
		nil,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1",
		Source:        "web:intruder-dev",
		EventID:       "cmd-devices-denied",
		Provider:      "web",
		Actor:         "owner-2",
		Lane:          contracts.LaneInteractive,
		ReplyTarget:   &contracts.ReplyTarget{Channel: "web", Address: "intruder-dev"},
		Kind:          "user.message",
		Payload:       json.RawMessage(`{"text":"/devices"}`),
	})
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "l1"); err != nil || !claimed {
		t.Fatalf("StepLane(denied) claimed=%v err=%v", claimed, err)
	}
	if providerCalled {
		t.Fatal("device status provider must not be invoked for unauthorized owner")
	}

	// 2. Multi-action task with 2 linked Dagu runs (1 running + 1 queued) must NOT double-count,
	//    injected HTTPClient must refuse 302 redirects, and 50 Dagu runs must set Partial=true.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev-a", EventID: "seed-multi-dev", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	l1, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now)
	tm := &contracts.Task{ID: "task-multi-dev", Title: "Two runs", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := store.CompleteLeasedSignal(ctx, l1.Seq, "w1", assistant.DecisionCommit{
		SignalSource: l1.Signal.Source, SignalEventID: l1.Signal.EventID, Task: tm, IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-m-1", TaskID: tm.ID, Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
			{ActionID: "act-m-2", TaskID: tm.ID, Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
		},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	redirectFollowed := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/secret-target", http.StatusFound)
		case "/secret-target":
			redirectFollowed = true
			w.WriteHeader(http.StatusOK)
		case "/api/v1/dag-runs":
			runs := make([]map[string]any, 0, 50)
			runs = append(runs,
				map[string]any{"dagRunId": "act-m-1", "statusLabel": "running", "workerId": "edge-1"},
				map[string]any{"dagRunId": "act-m-2", "statusLabel": "queued", "workerId": "edge-1"},
			)
			for len(runs) < 50 {
				runs = append(runs, map[string]any{"dagRunId": "done-old", "statusLabel": "succeeded", "workerId": "edge-1"})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"dagRuns": runs})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tracker := assistant.NewDeviceActivityTracker(map[string]assistant.DeviceIdentity{
		"t1": {OwnerID: "owner-1", DeviceID: "edge-worker", Role: "worker"},
		"t2": {OwnerID: "owner-2", DeviceID: "other-owner-dev", Role: "user"},
	})
	snap, err := assistant.BuildDeviceFleetSnapshot(ctx, store, assistant.DeviceFleetConfig{
		Tracker:        tracker,
		OwnerID:        "owner-1",
		RouteProbeURLs: map[string]string{"redir": srv.URL + "/redirect"},
		DaguBaseURL:    srv.URL,
		HTTPClient:     srv.Client(),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if redirectFollowed {
		t.Fatal("probe must not follow redirects even with injected HTTPClient")
	}
	if got := snap.TaskNodes[tm.ID]; got != "edge-worker" {
		t.Fatalf("linked task node = %q, want edge-worker", got)
	}
	if snap.TotalWorking != 1 || snap.TotalPending != 1 {
		t.Fatalf("totals = (%d working, %d pending), want (1, 1) with no double counting", snap.TotalWorking, snap.TotalPending)
	}
	if !snap.Partial || !strings.Contains(assistant.FormatDevicesSummary(snap), "(partial)") {
		t.Fatalf("expected Partial=true when Dagu hits page cap, snap=%+v", snap)
	}
	for _, d := range snap.Devices {
		if d.ID == "other-owner-dev" {
			t.Fatalf("owner-2 device leaked into owner-1 snapshot: %+v", snap.Devices)
		}
	}
}

func TestConfiguredCodeWorkerAlwaysPersistsWithoutRecentRuns(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	tracker := assistant.NewDeviceActivityTracker(map[string]assistant.DeviceIdentity{
		"t-win": {OwnerID: "owner-1", DeviceID: "workstation-a", Role: "user", CodeWorker: true},
		"t-mac": {OwnerID: "owner-1", DeviceID: "laptop-b", Role: "user", CodeWorker: true},
		"t-xps": {OwnerID: "owner-1", DeviceID: "edge-worker", Role: "worker"},
		"t-ph":  {OwnerID: "owner-1", DeviceID: "phone-c", Role: "user"},
	})
	tracker.RecordSeen("workstation-a", now.Add(-10*time.Second))

	snap, err := assistant.BuildDeviceFleetSnapshot(ctx, assistant.NewMemoryStore(), assistant.DeviceFleetConfig{
		Tracker: tracker,
		OwnerID: "owner-1",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool, len(snap.Devices))
	for _, d := range snap.Devices {
		got[d.ID] = d.CodeWorker
	}
	if !got["workstation-a"] || !got["laptop-b"] || !got["edge-worker"] {
		t.Fatalf("expected all configured workers to persist CodeWorker=true without recent Dagu runs, got=%+v", got)
	}
	if got["phone-c"] {
		t.Fatalf("expected non-worker device phone-c to have CodeWorker=false, got=%+v", got)
	}
}
