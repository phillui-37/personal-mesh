package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestOwnerCommandsApprovalFlowAndPersonaIsolation(t *testing.T) {
	store := assistant.NewMemoryStore()
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().UTC()

	// Seed a waiting_approval task with cryptographic ApprovalBinding.
	binding := assistant.ComputeApprovalBinding("example/personal-mesh", "base1", "head1", "merge_pr", []byte(`{"pr":71}`), 1)
	waitTask := &contracts.Task{
		ID:              "task-approve-71",
		Title:           "Merge PR #71",
		Status:          contracts.TaskWaitingApproval,
		ConversationID:  "telegram:bot:100001",
		ApprovalBinding: &binding,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{Source: "seed", EventID: "s1", Kind: "github.webhook", Payload: json.RawMessage(`{}`)})
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "s1", Task: waitTask, IsNewTask: true, CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Capture system prompt sent to Lane 1 model vs Lane 2 model to prove persona stays Lane-1-only.
	var lane1SysPrompt, lane2SysPrompt string
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "lane1-fast" {
			lane1SysPrompt = req.Messages[0].Content
		} else {
			lane2SysPrompt = req.Messages[0].Content
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]string{
					"role":    "assistant",
					"content": `{"decision":"fast_reply","task_title":"Greeting","reply_text":"Status nominal."}`,
				},
			}},
		})
	}))
	defer mockLLM.Close()

	personaPath := filepath.Join(t.TempDir(), "base.md")
	if err := os.WriteFile(personaPath, []byte("Voice: calm, analytical, concise."), 0600); err != nil {
		t.Fatal(err)
	}
	persona, err := assistant.LoadPrivatePersona(personaPath)
	if err != nil || !strings.Contains(persona, "calm, analytical") {
		t.Fatalf("LoadPrivatePersona = %q, %v", persona, err)
	}

	lane1Client := assistant.NewOpenAIModelClient(mockLLM.URL, "", "lane1-fast")
	lane1Client.SetPersonaPrompt(persona)
	lane2Client := assistant.NewOpenAIModelClient(mockLLM.URL, "", "lane2-deep")

	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{InteractiveWorkers: 1, BackendWorkers: 1},
		assistant.DefaultReceptionist(store, lane1Client, nil, nil),
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{
			contracts.PoolDeterministic: func(ctx context.Context, stored assistant.StoredSignal, cls assistant.ClassificationResult) (assistant.BackendOutcome, error) {
				_, _ = lane2Client.Triage(ctx, assistant.TriageRequest{Signal: stored.Signal})
				return assistant.BackendOutcome{}, nil
			},
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	// 1. /status runs deterministically at $0 (no LLM call) and writes reply to outbox_actions.
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider: "telegram", AccountID: "bot", SourceEventID: "tg-1",
		PrincipalID: "100001", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Text:        "/status",
	}); err != nil {
		t.Fatal(err)
	}
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "w1"); err != nil || !claimed {
		t.Fatalf("StepLane /status: %v %v", claimed, err)
	}
	if lane1SysPrompt != "" {
		t.Fatal("/status must execute deterministically without calling LLM")
	}

	// 2. /approve transitions waiting_approval -> active and offloads approved action to Lane 2 deterministic pool.
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider: "telegram", AccountID: "bot", SourceEventID: "tg-2",
		PrincipalID: "100001", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Text:        "/approve task-approve-71",
	}); err != nil {
		t.Fatal(err)
	}
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "w1"); err != nil || !claimed {
		t.Fatalf("StepLane /approve: %v %v", claimed, err)
	}
	gotTask, err := store.GetTask(ctx, "task-approve-71")
	if err != nil || gotTask.Status != contracts.TaskActive {
		t.Fatalf("approved task = %+v, err=%v; want active", gotTask, err)
	}

	// 3. Natural language message invokes Lane 1 client WITH persona prompt.
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider: "telegram", AccountID: "bot", SourceEventID: "tg-3",
		PrincipalID: "100001", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Text:        "hello assistant",
	}); err != nil {
		t.Fatal(err)
	}
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "w1"); err != nil || !claimed {
		t.Fatalf("StepLane natural language: %v %v", claimed, err)
	}
	if !strings.Contains(lane1SysPrompt, "calm, analytical") {
		t.Fatalf("expected persona injected in Lane 1 system prompt, got %q", lane1SysPrompt)
	}

	// 4. Lane 2 processes offloaded approved job WITHOUT persona prompt.
	if claimed, err := orch.StepLane(ctx, contracts.LaneBackend, "w2"); err != nil || !claimed {
		t.Fatalf("StepLane backend: %v %v", claimed, err)
	}
	if strings.Contains(lane2SysPrompt, "calm, analytical") {
		t.Fatalf("persona MUST NOT leak into Lane 2 prompt: %q", lane2SysPrompt)
	}
}

func TestChannelIngressAndDLQHTTPEndpoints(t *testing.T) {
	store := assistant.NewMemoryStore()
	srv := assistant.NewServerWithOptions(store, assistant.NewMemoryLedger(), "admin-tok", nil, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	body, _ := json.Marshal(contracts.ChannelMessage{
		Provider: "web", AccountID: "companion", SourceEventID: "web-1",
		PrincipalID: "phil", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "web", Address: "windows-workstation"},
		Text:        "Check VPS status",
	})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/ingress/channel", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer admin-tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/ingress/channel status = %d, want 202", resp.StatusCode)
	}

	// GET /v1/dlq must return 200 with empty list initially.
	dlqReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/dlq", nil)
	dlqReq.Header.Set("Authorization", "Bearer admin-tok")
	dlqResp, err := http.DefaultClient.Do(dlqReq)
	if err != nil {
		t.Fatal(err)
	}
	dlqResp.Body.Close()
	if dlqResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/dlq status = %d, want 200", dlqResp.StatusCode)
	}

	// Device role enforcement: worker cannot hit channel ingress or DLQ; user cannot hit DLQ.
	devSrv := assistant.NewServerWithOptions(store, assistant.NewMemoryLedger(), "admin-tok", map[string]assistant.DeviceIdentity{
		"worker-tok": {OwnerID: "phil", DeviceID: "xps-worker", Role: "worker"},
		"user-tok":   {OwnerID: "phil", DeviceID: "win-pc", Role: "user"},
	}, nil)
	devTS := httptest.NewServer(devSrv)
	defer devTS.Close()

	wReq, _ := http.NewRequest(http.MethodPost, devTS.URL+"/v1/ingress/channel", bytes.NewReader(body))
	wReq.Header.Set("Authorization", "Bearer worker-tok")
	wResp, err := http.DefaultClient.Do(wReq)
	if err != nil {
		t.Fatal(err)
	}
	wResp.Body.Close()
	if wResp.StatusCode != http.StatusForbidden {
		t.Fatalf("worker POST /v1/ingress/channel = %d, want 403", wResp.StatusCode)
	}

	uDLQ, _ := http.NewRequest(http.MethodGet, devTS.URL+"/v1/dlq", nil)
	uDLQ.Header.Set("Authorization", "Bearer user-tok")
	uDLQResp, err := http.DefaultClient.Do(uDLQ)
	if err != nil {
		t.Fatal(err)
	}
	uDLQResp.Body.Close()
	if uDLQResp.StatusCode != http.StatusForbidden {
		t.Fatalf("user GET /v1/dlq = %d, want 403", uDLQResp.StatusCode)
	}
}

func TestApprovalFailsClosedWithoutBinding(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Date(2026, 12, 6, 3, 0, 0, 0, time.UTC)
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{Source: "seed", EventID: "unbound-1", Kind: "github.webhook", Payload: json.RawMessage(`{}`)})
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "unbound-1", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{
			ID: "task-unbound", Title: "Unbound approval", Status: contracts.TaskWaitingApproval,
			Revision: 1, CreatedAt: now, UpdatedAt: now,
		},
	}); err != nil {
		t.Fatal(err)
	}
	agg, _ := assistant.NewMessageAggregator(store)
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider: "telegram", AccountID: "phil-bot", SourceEventID: "tg-unbound-1",
		PrincipalID: "100001", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Text:        "/approve task-unbound",
	}); err != nil {
		t.Fatal(err)
	}
	orch, err := assistant.NewTwoLaneOrchestrator(store, assistant.TwoLaneConfig{}, assistant.DefaultReceptionist(store, nil, nil, func() time.Time { return now }), assistant.RuleFirstClassifier{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "w1"); err != nil || !claimed {
		t.Fatalf("StepLane: %v %v", claimed, err)
	}
	task, err := store.GetTask(ctx, "task-unbound")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != contracts.TaskWaitingApproval {
		t.Fatalf("task without ApprovalBinding must remain waiting_approval, got %s", task.Status)
	}
	actions, err := store.ClaimPendingOutbox(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) == 0 {
		t.Fatal("expected reply outbox action for rejected unbound approval")
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(actions[0].Payload, &intent); err != nil {
		t.Fatalf("outbox reply payload must be a WorkIntent envelope: %v", err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatalf("WorkIntent.Input must unmarshal to ReplyPayload: %v", err)
	}
	if rp.Channel != "telegram" || rp.Address != "100001" || strings.TrimSpace(rp.Text) == "" {
		t.Fatalf("unexpected ReplyPayload inside WorkIntent: %+v", rp)
	}
}

func TestOwnerCommandCatalogAndHelpParity(t *testing.T) {
	catalog := assistant.OwnerCommandCatalog()
	if len(catalog) < 5 {
		t.Fatalf("expected at least 5 commands, got %d", len(catalog))
	}
	helpText := assistant.FormatOwnerCommandsHelp()
	for _, spec := range catalog {
		cmd, ok := assistant.ParseOwnerCommand("/" + spec.Command)
		if !ok || cmd.Kind != spec.Command {
			t.Fatalf("ParseOwnerCommand(/%s) = (%+v, %v), want kind=%q", spec.Command, cmd, ok, spec.Command)
		}
		if !strings.Contains(helpText, spec.Usage) {
			t.Fatalf("help text missing usage %q: %s", spec.Usage, helpText)
		}
		for _, alias := range spec.Aliases {
			acmd, aok := assistant.ParseOwnerCommand("/" + alias)
			if !aok || acmd.Kind != spec.Command {
				t.Fatalf("ParseOwnerCommand(/%s) alias = (%+v, %v), want kind=%q", alias, acmd, aok, spec.Command)
			}
		}
	}
}

func TestCancelTransitionsWaitingConsumerTask(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{Source: "seed", EventID: "s-stuck", Kind: "github.webhook", Payload: json.RawMessage(`{}`)})
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed",
		SignalEventID: "s-stuck",
		Task: &contracts.Task{
			ID:        "task-stuck-consumer",
			Title:     "Stuck Dagu task",
			Status:    contracts.TaskWaitingConsumer,
			Revision:  1,
			CreatedAt: now,
			UpdatedAt: now,
		},
		IsNewTask:   true,
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{InteractiveWorkers: 1, BackendWorkers: 0},
		assistant.DefaultReceptionist(store, nil, nil, func() time.Time { return now }),
		nil,
		nil,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider:      "web",
		AccountID:     "dev-1",
		SourceEventID: "cancel-stuck-1",
		PrincipalID:   "owner-1",
		IsDirect:      true,
		Text:          "/cancel task-stuck-consumer",
		ReplyTarget:   &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
	}); err != nil {
		t.Fatal(err)
	}
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "w1"); err != nil || !claimed {
		t.Fatalf("StepLane /cancel: claimed=%v err=%v", claimed, err)
	}
	updated, err := store.GetTask(ctx, "task-stuck-consumer")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status != contracts.TaskCancelled {
		t.Fatalf("status = %s, want cancelled", updated.Status)
	}
	if updated.Revision != 2 {
		t.Fatalf("revision = %d, want 2", updated.Revision)
	}
}

func TestEditCommandWithInlineChanges(t *testing.T) {
	cmd, ok := assistant.ParseOwnerCommand("/edit@bot task-1 revise the title")
	if !ok || cmd.Kind != "edit" || cmd.TaskID != "task-1" || cmd.Note != "revise the title" {
		t.Fatalf("unexpected command: %+v", cmd)
	}
	if _, ok := assistant.ParseOwnerCommand("edit the issue title"); ok {
		t.Fatal("ordinary prose parsed as an edit command")
	}
}

func TestIssueButtonsRequireDisplayedRevision(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	binding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", []byte(`{"title":"Update"}`), 4)
	sig := contracts.Signal{Source: "web:device", EventID: "seed", Actor: "owner", EventKind: contracts.EventApproval,
		Lane: contracts.LaneInteractive, ConversationID: "web:device", ReplyTarget: &contracts.ReplyTarget{Channel: "web", Address: "device"}}
	task := &contracts.Task{ID: "draft", Revision: 4, Status: contracts.TaskWaitingApproval, ApprovalBinding: &binding,
		ConversationID: sig.ConversationID, OriginChannel: sig.ReplyTarget}
	if _, err := store.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, Task: task, IsNewTask: true}); err != nil {
		t.Fatal(err)
	}
	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, time.Now, assistant.ReceptionistOptions{AuthorizedOwnerID: "owner", GitHubIssueCreationEnabled: true})
	for _, action := range []string{"edit", "reject"} {
		for _, revision := range []string{"", " r2", " r4"} {
			sig.Payload, _ = json.Marshal(map[string]string{"text": "/" + action + " draft" + revision})
			out, err := rec(ctx, assistant.StoredSignal{Signal: sig})
			if err != nil || (out.Task != nil) != (revision == " r4") || out.Offload != nil {
				t.Fatalf("%s%q: %+v, %v", action, revision, out, err)
			}
		}
	}
}

func TestLegacyTelegramApprovalRefreshesBoundPreview(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	binding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", []byte(`{"title":"Update","body":"Fix sorting","labels":["bug"]}`), 4)
	direct := true
	sig := contracts.Signal{Source: "telegram:bot", IsDirect: &direct, EventID: "seed", Actor: "owner", EventKind: contracts.EventApproval,
		Lane: contracts.LaneInteractive, ConversationID: "telegram:bot:owner", ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "owner"}}
	task := &contracts.Task{ID: "draft", Revision: 4, Status: contracts.TaskWaitingApproval, ApprovalBinding: &binding,
		ConversationID: sig.ConversationID, OriginChannel: sig.ReplyTarget}
	if _, err := store.IngestSignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, Task: task, IsNewTask: true}); err != nil {
		t.Fatal(err)
	}
	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, time.Now, assistant.ReceptionistOptions{AllowedTelegramActors: []string{"owner"}, GitHubIssueCreationEnabled: true})
	for _, kind := range []string{contracts.EventApproval, contracts.EventMessage} {
		sig.EventKind = kind
		sig.Payload = []byte(`{"text":"/approve draft"}`)
		out, err := rec(ctx, assistant.StoredSignal{Signal: sig})
		if err != nil || out.Task != nil || out.Offload != nil || out.Reply == nil || len(out.Reply.Buttons) != 1 || len(out.Reply.Buttons[0]) != 3 {
			t.Fatalf("legacy approval should only refresh the preview: %+v, %v", out.Reply, err)
		}
		for _, want := range []string{"example/app", "Update", "Fix sorting", "bug", "/approve draft r4"} {
			if !strings.Contains(out.Reply.Text, want) {
				t.Fatalf("missing %q in %s", want, out.Reply.Text)
			}
		}
		for i, action := range []string{"approve", "edit", "reject"} {
			if out.Reply.Buttons[0][i].Data != "/"+action+" draft r4" {
				t.Fatalf("unexpected controls: %+v", out.Reply.Buttons)
			}
		}
	}
}
