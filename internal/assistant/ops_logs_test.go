package assistant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestOpsLogsSkillCorrelatedFailureAndRedaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	// Seed a failed task with an outbox Dagu dispatch and a DLQ signal.
	rawIntent, _ := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      "act-dagu-fail-1",
		TaskID:        "task-fail-1",
		Consumer:      "consumer.dagu",
		Operation:     "enqueue_dag",
		Input:         json.RawMessage(`{"dag":"github-issue-fix","params":{"ISSUE":"42"}}`),
	})
	if _, err := store.IngestSignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "github:webhook", EventID: "ev-seed-1", EmittedAt: now, Kind: "github.webhook",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource:  "github:webhook",
		SignalEventID: "ev-seed-1",
		Task: &contracts.Task{
			ID:             "task-fail-1",
			Title:          "Fix issue #42",
			Status:         contracts.TaskFailed,
			Summary:        "consumer=consumer.dagu status=failed | worker=xps-9520 | step=run-tests | run=act-dagu-fail-1",
			ConversationID: "github:example/repo#42",
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		},
		IsNewTask: true,
		Events: []contracts.TaskEvent{
			{ID: "ev-1", TaskID: "task-fail-1", SignalSource: "github:webhook", SignalEventID: "ev-seed-1", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, Rationale: "accepted", CreatedAt: now},
			{ID: "ev-2", TaskID: "task-fail-1", SignalSource: "consumer.dagu", SignalEventID: "act-dagu-fail-1:failed", FromStatus: contracts.TaskActive, ToStatus: contracts.TaskFailed, Rationale: "worker execution failed", CreatedAt: now},
		},
		OutboxActions: []contracts.OutboxAction{
			{
				ActionID:  "act-dagu-fail-1",
				TaskID:    "task-fail-1",
				Consumer:  "consumer.dagu",
				Operation: "enqueue_dag",
				Payload:   rawIntent,
				Status:    contracts.OutboxDelivered,
				Attempts:  1,
				CreatedAt: now,
			},
		},
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Seed a DLQ signal to verify DLQ inspection.
	dlqSeq, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "webhook:test", EventID: "dlq-1", EmittedAt: now, Kind: "backend.job",
		Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now)
	if err != nil || claimed == nil || claimed.Seq != dlqSeq {
		t.Fatalf("claim dlq signal failed: %+v %v", claimed, err)
	}
	for i := 0; i < 6; i++ {
		dead, rerr := store.ReleaseSignalRetry(ctx, dlqSeq, "w1", now, "dispatch error with token=supersecret123456")
		if rerr != nil {
			t.Fatal(rerr)
		}
		if dead {
			break
		}
		_, _ = store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now)
	}

	var nonGetCalls atomic.Int32
	daguSecret := "dagu_" + "live_secret_token_999"
	synthGHToken := "ghp_" + "1234567890abcdef1234567890"
	daguSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			nonGetCalls.Add(1)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+daguSecret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/dag-runs":
			_, _ = w.Write([]byte(`{"dagRuns":[{"name":"github-issue-fix","dagRunId":"act-dagu-fail-1","statusLabel":"failed","workerId":"xps-9520","finishedAt":"2026-12-08T12:00:00Z"}]}`))
		case "/api/v1/dag-runs/github-issue-fix/act-dagu-fail-1":
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"github-issue-fix","dagRunId":"act-dagu-fail-1","statusLabel":"failed","workerId":"xps-9520","nodes":[{"step":{"name":"checkout"},"statusLabel":"succeeded"},{"step":{"name":"run-tests"},"statusLabel":"failed","error":"exit status 1"}]}}`))
		case "/api/v1/dag-runs/github-issue-fix/act-dagu-fail-1/steps/run-tests/log":
			if r.URL.Query().Get("stream") == "stderr" {
				payload, _ := json.Marshal(map[string]any{
					"content":   "\x1b[31mFAIL\x1b[0m TestAuth: Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.secretpayload\nPAT=" + synthGHToken + "\ncustom=my-runtime-secret-xyz",
					"lineCount": 3,
				})
				_, _ = w.Write(payload)
				return
			}
			_, _ = w.Write([]byte(`{"content":"running go test ./...","lineCount":1}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer daguSrv.Close()

	// Create an allowlisted service log file.
	logDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(logDir, "assistant-core.log"), []byte("info started\nwarn auth failed token=my-runtime-secret-xyz\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	skill := NewOpsLogsSkill(OpsLogsConfig{
		Store:       store,
		DaguBaseURL: daguSrv.URL,
		DaguToken:   daguSecret,
		CockpitConfig: func() CockpitConfig {
			return CockpitConfig{
				Enabled:  true,
				LogDir:   logDir,
				LogFiles: map[string]string{"assistant-core": "assistant-core.log"},
			}
		},
		RedactionSecrets: func() []string { return []string{"my-runtime-secret-xyz"} },
	})

	// 1. Auto mode correlates latest failed task -> outbox -> Dagu failed step stderr & redacts secrets + ANSI.
	autoOut, err := skill.Execute(ctx, json.RawMessage(`{"source":"auto"}`))
	if err != nil {
		t.Fatalf("auto execute failed: %v", err)
	}
	for _, want := range []string{"task-fail-1", "act-dagu-fail-1", "github-issue-fix", "run-tests", "FAIL TestAuth", "running go test ./...", "Dead-letter signals"} {
		if !strings.Contains(autoOut, want) {
			t.Fatalf("auto output missing %q:\n%s", want, autoOut)
		}
	}
	for _, leaked := range []string{"eyJhbGciOiJIUzI1NiJ9", synthGHToken, "my-runtime-secret-xyz", "supersecret123456", daguSecret, "\x1b[31m"} {
		if strings.Contains(autoOut, leaked) {
			t.Fatalf("secret or ANSI leaked %q in output:\n%s", leaked, autoOut)
		}
	}
	if nonGetCalls.Load() != 0 {
		t.Fatalf("expected strictly GET requests to Dagu, got %d non-GET", nonGetCalls.Load())
	}

	// 2. Service log mode respects allowlist and rejects unallowlisted names.
	svcOut, err := skill.FormatOwnerCommand(ctx, "service assistant-core 20")
	if err != nil || !strings.Contains(svcOut, "info started") || strings.Contains(svcOut, "my-runtime-secret-xyz") {
		t.Fatalf("unexpected service log output: %q err=%v", svcOut, err)
	}
	badSvc, err := skill.FormatOwnerCommand(ctx, "service ../../etc/passwd")
	if err != nil || !strings.Contains(badSvc, "unsupported log service") {
		t.Fatalf("expected unallowlisted service rejection, got %q err=%v", badSvc, err)
	}

	// 3. Path traversal in Dagu parameters is rejected cleanly.
	if _, err := skill.Execute(ctx, json.RawMessage(`{"source":"dagu_log","dag":"../secret","run_id":"1"}`)); err == nil {
		t.Fatal("expected invalid dag path segment error")
	}

	// 4. Dispatch and Dagu runs modes work deterministically via /logs.
	dispOut, err := skill.FormatOwnerCommand(ctx, "dispatch 5")
	if err != nil || !strings.Contains(dispOut, "Dispatch log") || !strings.Contains(dispOut, "act-dagu-fail-1") {
		t.Fatalf("unexpected dispatch output: %q err=%v", dispOut, err)
	}
	runsOut, err := skill.FormatOwnerCommand(ctx, "dagu")
	if err != nil || !strings.Contains(runsOut, "github-issue-fix/act-dagu-fail-1") {
		t.Fatalf("unexpected dagu runs output: %q err=%v", runsOut, err)
	}
}

func TestOpsLogsLane1SecurityToggleAndLocalRoutePolicy(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 12, 30, 0, 0, time.UTC)
	store := NewMemoryStore()

	enabled := true
	localOnly := false
	opsSkill := NewOpsLogsSkill(OpsLogsConfig{
		Store:   store,
		Enabled: func() bool { return enabled },
	})
	skills := NewSkillRegistry(opsSkill)
	caps := NewCapabilityRegistry(skills.AllSpecs())
	caps.SetSkillFilter(skills.IsEnabled)

	// Toggle dynamically controls CapabilityRegistry visibility.
	if !strings.Contains(caps.FormatForPrompt(), OpsLogsSkillName) {
		t.Fatalf("expected ops_logs in capability prompt when enabled")
	}
	enabled = false
	if strings.Contains(caps.FormatForPrompt(), OpsLogsSkillName) {
		t.Fatalf("expected ops_logs hidden from capability prompt when disabled")
	}
	enabled = true

	model := &sequenceTriageModel{
		decisions: []TriageDecision{
			{Decision: DecisionToolCall, ToolCall: &ToolCallSpec{Name: OpsLogsSkillName, Input: json.RawMessage(`{"source":"dispatch"}`)}},
			{Decision: DecisionFastReply, ReplyText: "查過 dispatch log，暫時冇失敗任務。", WorkingMemoryOps: []WorkingMemoryOp{{Op: "set", Key: "injected", Value: "bad"}}},
		},
	}
	rec := DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		RequireSingleOwner:    true,
		AllowedTelegramActors: []string{"100001"},
		Capabilities:          caps,
		Skills:                skills,
		OpsLogs:               opsSkill,
		OpsLogsRouteAllowed:   func(route string) bool { return !localOnly || IsLocalModelRoute(route) },
	})

	// 1. Unauthorized non-owner web user is denied /logs and ops_logs.
	unauthCmd, err := rec(ctx, StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source: "web:cockpit", Actor: "other-user", EventID: "web-unauth-1",
			ReplyTarget: &contracts.ReplyTarget{Channel: "web", Address: "1"},
			Lane:        contracts.LaneInteractive,
			Payload:     json.RawMessage(`{"text":"/logs"}`),
		},
	})
	if err != nil || unauthCmd.Reply == nil || !strings.Contains(unauthCmd.Reply.Text, "Unauthorized") {
		t.Fatalf("expected unauthorized /logs decline, got %+v err=%v", unauthCmd, err)
	}

	// 2. Authorized Telegram owner runs /logs at $0 (no model call).
	ownerCmd, err := rec(ctx, StoredSignal{
		Seq: 2,
		Signal: contracts.Signal{
			Source: "telegram:bot", Actor: "100001", EventID: "tg-logs-1",
			ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
			IsDirect:    boolPointer(true),
			Lane:        contracts.LaneInteractive,
			Payload:     json.RawMessage(`{"text":"/logs"}`),
		},
	})
	if err != nil || ownerCmd.Reply == nil || !strings.Contains(ownerCmd.Reply.Text, "No failed assistant tasks") {
		t.Fatalf("expected owner /logs output, got %+v err=%v", ownerCmd, err)
	}
	if len(model.requests) != 0 {
		t.Fatalf("/logs must be $0 deterministic, got %d model calls", len(model.requests))
	}

	// 3. Authorized owner triggers ops_logs via Lane 1 tool_call; untrusted output is fenced.
	ownerAsk, err := rec(ctx, StoredSignal{
		Seq: 3,
		Signal: contracts.Signal{
			Source: "telegram:bot", Actor: "100001", EventID: "tg-ask-1",
			ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
			IsDirect:    boolPointer(true),
			Lane:        contracts.LaneInteractive,
			Payload:     json.RawMessage(`{"text":"幫我睇下有冇 task fail"}`),
		},
	})
	if err != nil || ownerAsk.Reply == nil || !strings.Contains(ownerAsk.Reply.Text, "dispatch log") {
		t.Fatalf("expected synthesized reply from ops_logs, got %+v err=%v", ownerAsk, err)
	}
	if len(model.requests) != 2 || !strings.Contains(strings.Join(model.requests[1].ContextNotes, "\n"), "UNTRUSTED TOOL OUTPUT (skill: ops_logs") {
		t.Fatalf("expected UNTRUSTED TOOL OUTPUT fence in Turn 2")
	}

	// 4. Local-only policy blocks external route for ops_logs while /logs remains usable.
	localOnly = true
	cloudBase := &sequenceTriageModel{
		decisions: []TriageDecision{
			{Decision: DecisionToolCall, ToolCall: &ToolCallSpec{Name: OpsLogsSkillName, Input: json.RawMessage(`{"source":"auto"}`)}},
		},
	}
	cloudModel := &routedSequenceModel{sequenceTriageModel: cloudBase, route: "group/workhorse"}
	recLocal := DefaultReceptionistWithOptions(store, cloudModel, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		RequireSingleOwner:    true,
		AllowedTelegramActors: []string{"100001"},
		Skills:                skills,
		OpsLogs:               opsSkill,
		OpsLogsRouteAllowed:   func(route string) bool { return !localOnly || IsLocalModelRoute(route) },
	})
	blockedOut, err := recLocal(ctx, StoredSignal{
		Seq: 4,
		Signal: contracts.Signal{
			Source: "telegram:bot", Actor: "100001", EventID: "tg-cloud-block",
			ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
			IsDirect:    boolPointer(true),
			Lane:        contracts.LaneInteractive,
			Payload:     json.RawMessage(`{"text":"睇 log"}`),
		},
	})
	if err != nil || blockedOut.Reply == nil || !strings.Contains(blockedOut.Reply.Text, "local model routes") {
		t.Fatalf("expected local-only route restriction, got %+v err=%v", blockedOut, err)
	}
	if len(cloudBase.requests) != 1 {
		t.Fatalf("blocked ops_logs must not send log content to Turn 2, got %d model calls", len(cloudBase.requests))
	}
}

type routedSequenceModel struct {
	*sequenceTriageModel
	route string
}

func (m *routedSequenceModel) CurrentModel() string { return m.route }
