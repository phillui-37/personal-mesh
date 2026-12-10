package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

type stubCoreDraftModel struct {
	replyJSON string
}

func (m *stubCoreDraftModel) CompleteJSON(_ context.Context, _, _ string, out any) error {
	return json.Unmarshal([]byte(m.replyJSON), out)
}

func TestAssistantCore_DraftAndApproveCreateIssueEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	tplStore := assistant.NewIssueTemplateStore(nil)

	// 1. Verify Cockpit-only buildRuntimeCapabilityRegistryWithOptions exposes create_issue even when static GitHubPublisher.Enabled is false.
	reg := buildRuntimeCapabilityRegistryWithOptions(assistant.Config{}, daguCredentials{}, nil, true)
	if ok, reason := reg.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  ghpub.ConsumerName,
		Operation: "create_issue",
		Input:     json.RawMessage(`{"repo":"example/app","template":"bug-report"}`),
	}); !ok {
		t.Fatalf("expected create_issue valid when hasGitHubPublisher=true, got %q", reason)
	}

	// 2. Mock GitHub REST API and initialize Publisher.
	var createdTitle, createdBody string
	var postCount int
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/app/issues":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/example/app/issues":
			postCount++
			var body struct {
				Title string `json:"title"`
				Body  string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			createdTitle = body.Title
			createdBody = body.Body
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"number":88,"html_url":"https://github.com/example/app/issues/88"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ghAPI.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      ghAPI.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   ghAPI.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	poolOpts := backendPoolOptions{
		IssueDraftModel: &stubCoreDraftModel{
			replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"fix(ui): crash on save","body":"## Bug Description\nSaving triggers nil deref.","labels":["bug"]}`,
		},
		IssueTemplates:       tplStore,
		IssueTemplateOwnerID: "owner-1",
		AllowedDraftReposFn:  func() []string { return []string{"example/app"} },
		Redactor:             logging.NewRedactor(),
	}
	codingHandler := buildBackendPoolHandlerWithOptions(store, &assistant.OpenAIModelClient{}, pub, nil, logger, poolOpts)
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, pub, nil, logger, poolOpts)

	// 3. Lane 1 /issue creates TaskWaitingWorker + offload signal.
	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, time.Now, assistant.ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})
	reqPayload, _ := json.Marshal(map[string]any{"text": "/issue example/app bug-report crash on save"})
	inSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "web:dev-1",
		EventID:        "ev-issue-1",
		EmittedAt:      time.Now().UTC(),
		Actor:          "owner-1",
		ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		Kind:           "message",
		Payload:        reqPayload,
		Lane:           contracts.LaneInteractive,
		Provider:       "web",
		AccountID:      "owner-1",
		ConversationID: "web:dev-1",
		EventKind:      contracts.EventMessage,
	}
	_, _ = store.IngestSignal(ctx, inSig)
	lane1Out, err := rec(ctx, assistant.StoredSignal{Seq: 1, Signal: inSig})
	if err != nil {
		t.Fatal(err)
	}
	if lane1Out.Task == nil || lane1Out.Offload == nil {
		t.Fatalf("expected task and offload from /issue, got %+v", lane1Out)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  inSig.Source,
		SignalEventID: inSig.EventID,
		Task:          lane1Out.Task,
		IsNewTask:     true,
		Events:        lane1Out.Events,
		OutboxActions: lane1Out.ExtraOutbox,
		CommittedAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.IngestSignal(ctx, *lane1Out.Offload); err != nil {
		t.Fatal(err)
	}

	// 4. Lane 2 drafts the issue and holds task in TaskWaitingApproval (Revision=2, TaskRevision=2).
	draftOut, err := codingHandler(ctx, assistant.StoredSignal{Seq: 2, Signal: *lane1Out.Offload}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("Lane 2 draft failed: %v", err)
	}
	if draftOut.Task == nil || draftOut.Task.Status != contracts.TaskWaitingApproval || draftOut.Task.ApprovalBinding == nil {
		t.Fatalf("expected TaskWaitingApproval with binding, got %+v", draftOut.Task)
	}
	if draftOut.Task.Revision != 2 || draftOut.Task.ApprovalBinding.TaskRevision != 2 {
		t.Fatalf("expected Revision=2 and TaskRevision=2, got rev=%d bindRev=%d", draftOut.Task.Revision, draftOut.Task.ApprovalBinding.TaskRevision)
	}
	assertDraftApprovalButtons(t, draftOut.Outbox, draftOut.Task.ID)
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  lane1Out.Offload.Source,
		SignalEventID: lane1Out.Offload.EventID,
		Task:          draftOut.Task,
		Events:        draftOut.Events,
		OutboxActions: draftOut.Outbox,
		CommittedAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// 5. Owner runs /approve <task_id> -> PoolDeterministic enqueues consumer.github -> Dispatch creates issue #88.
	approvePayload, _ := json.Marshal(map[string]any{"text": "/approve " + draftOut.Task.ID})
	appSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "web:dev-1",
		EventID:        "ev-approve-1",
		EmittedAt:      time.Now().UTC(),
		Actor:          "owner-1",
		ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		Kind:           "message",
		Payload:        approvePayload,
		Lane:           contracts.LaneInteractive,
		Provider:       "web",
		AccountID:      "owner-1",
		ConversationID: "web:dev-1",
		EventKind:      contracts.EventMessage,
	}
	_, _ = store.IngestSignal(ctx, appSig)
	appOut, err := rec(ctx, assistant.StoredSignal{Seq: 3, Signal: appSig})
	if err != nil || appOut.Offload == nil {
		t.Fatalf("/approve failed: out=%+v err=%v", appOut, err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  appSig.Source,
		SignalEventID: appSig.EventID,
		Task:          appOut.Task,
		Events:        appOut.Events,
		CommittedAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.IngestSignal(ctx, *appOut.Offload); err != nil {
		t.Fatal(err)
	}

	detOut, err := detHandler(ctx, assistant.StoredSignal{Seq: 4, Signal: *appOut.Offload}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("deterministic handler failed: %v", err)
	}
	if len(detOut.Outbox) != 1 || detOut.Outbox[0].Consumer != ghpub.ConsumerName || detOut.Outbox[0].Operation != "create_issue" {
		t.Fatalf("expected consumer.github create_issue outbox, got %+v", detOut.Outbox)
	}

	cRes, err := pub.Dispatch(ctx, detOut.Outbox[0])
	if err != nil {
		t.Fatalf("pub.Dispatch failed: %v", err)
	}
	if postCount != 1 || createdTitle != "fix(ui): crash on save" || !strings.Contains(createdBody, "ai-infra-approval:") {
		t.Fatalf("unexpected GitHub POST: count=%d title=%q body=%q", postCount, createdTitle, createdBody)
	}
	if !strings.Contains(cRes.Summary, "https://github.com/example/app/issues/88") {
		t.Fatalf("expected issue URL in consumer result summary, got %q", cRes.Summary)
	}

	// 6. Verify TaskWaitingUser clarification follow-up transitions waiting_user -> active -> waiting_approval.
	waitUserPayload, _ := json.Marshal(map[string]any{
		"action":   "draft_github_issue",
		"task_id":  "task-wait-user-1",
		"owner_id": "owner-1",
		"text":     "it is example/app, crash on save",
		"repo":     "example/app",
	})
	_, _ = store.IngestSignal(ctx, contracts.Signal{Source: "web:dev-1", EventID: "ev-wu-seed", Kind: "message", Payload: []byte(`{}`), EmittedAt: time.Now().UTC()})
	_, _ = store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  "web:dev-1",
		SignalEventID: "ev-wu-seed",
		Task: &contracts.Task{
			ID:             "task-wait-user-1",
			Title:          "Draft GitHub issue",
			Status:         contracts.TaskWaitingUser,
			OriginChannel:  &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
			ConversationID: "web:dev-1",
			Revision:       1,
			CreatedAt:      time.Now().UTC(),
			UpdatedAt:      time.Now().UTC(),
		},
		IsNewTask:   true,
		CommittedAt: time.Now().UTC(),
	})
	wuSig := contracts.Signal{
		SchemaVersion: "1", Source: "assistant:offload", EventID: "ev-wu-offload",
		EmittedAt: time.Now().UTC(), Actor: "owner-1",
		ReplyTarget: &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		Kind:        "backend.job", Payload: waitUserPayload, Lane: contracts.LaneBackend,
		ConversationID: "web:dev-1",
	}
	_, _ = store.IngestSignal(ctx, wuSig)
	wuOut, err := codingHandler(ctx, assistant.StoredSignal{Seq: 5, Signal: wuSig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("waiting_user follow-up draft failed: %v", err)
	}
	if wuOut.Task == nil || wuOut.Task.Status != contracts.TaskWaitingApproval || wuOut.Task.ApprovalBinding == nil {
		t.Fatalf("expected waiting_user to transition to waiting_approval with binding, got %+v", wuOut.Task)
	}
	assertDraftApprovalButtons(t, wuOut.Outbox, wuOut.Task.ID)
}

func assertDraftApprovalButtons(t *testing.T, outbox []contracts.OutboxAction, taskID string) {
	t.Helper()
	if len(outbox) != 1 {
		t.Fatalf("expected 1 reply outbox action, got %d", len(outbox))
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(outbox[0].Payload, &intent); err != nil {
		t.Fatalf("unmarshal WorkIntent: %v", err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatalf("unmarshal ReplyPayload: %v", err)
	}
	if len(rp.Buttons) != 1 || len(rp.Buttons[0]) != 2 {
		t.Fatalf("expected 1 row of 2 approval buttons, got %+v", rp.Buttons)
	}
	if rp.Buttons[0][0].Label != "Approve" || rp.Buttons[0][0].Data != "/approve "+taskID {
		t.Fatalf("unexpected approve button: %+v", rp.Buttons[0][0])
	}
	if rp.Buttons[0][1].Label != "Reject" || rp.Buttons[0][1].Data != "/reject "+taskID {
		t.Fatalf("unexpected reject button: %+v", rp.Buttons[0][1])
	}
}
