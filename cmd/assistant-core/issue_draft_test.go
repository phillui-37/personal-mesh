package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	prompt    string
}

func (m *stubCoreDraftModel) CompleteJSON(_ context.Context, _, prompt string, out any) error {
	m.prompt = prompt
	return json.Unmarshal([]byte(m.replyJSON), out)
}

func TestAssistantCore_DraftAndApproveCreateIssueEndToEnd(t *testing.T) {
	ctx := context.Background()
	db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	tplStore := assistant.NewIssueTemplateStore(nil)

	// 1. Verify Cockpit-only buildRuntimeCapabilityRegistryWithOptions exposes create_issue even when static GitHubPublisher.Enabled is false.
	reg := buildRuntimeCapabilityRegistryWithOptions(assistant.Config{}, daguCredentials{}, nil, true)
	if ok, reason := reg.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  "github",
		Operation: "create_issue",
		Input:     json.RawMessage(`{"repo":"example/app","template":"bug-report"}`),
	}); !ok {
		t.Fatalf("expected create_issue valid when hasGitHubPublisher=true, got %q", reason)
	}

	for _, spec := range []assistant.DelegateSpec{{Consumer: "unknown", Operation: "create_issue"}, {Consumer: "github", Operation: "unknown"}} {
		if ok, _ := reg.ValidateDelegate(&spec); ok {
			t.Fatalf("accepted unregistered delegate: %+v", spec)
		}
	}

	// 2. Mock GitHub REST API and initialize Publisher.
	var createdTitle, createdBody string
	var postCount int
	transport := githubRoundTrip(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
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
		return w.Result(), nil
	})

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      "https://api.example.org",
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   &http.Client{Transport: transport},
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
	assertDraftApprovalButtons(t, draftOut.Outbox, draftOut.Task.ID, draftOut.Task.Revision)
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

	// Editing consumes the first binding. An explicit owner follow-up revises the same task.
	ownerTurn := func(event, text string) assistant.TriageOutcome {
		t.Helper()
		sig := inSig
		sig.EventID = event
		sig.Payload, _ = json.Marshal(map[string]string{"text": text})
		_, err := store.IngestSignal(ctx, sig)
		if err != nil {
			t.Fatal(err)
		}
		out, err := rec(ctx, assistant.StoredSignal{Signal: sig})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: sig.Source, SignalEventID: event, Task: out.Task, IsNewTask: out.IsNewTask, Events: out.Events}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	edit := ownerTurn("edit-draft", fmt.Sprintf("/edit %s r%d", draftOut.Task.ID, draftOut.Task.Revision))
	if edit.Task == nil || edit.Task.ApprovalBinding != nil || edit.Task.Status != contracts.TaskWaitingUser || edit.Offload != nil {
		t.Fatalf("unexpected edit: %+v", edit)
	}
	persisted, err := store.GetTask(ctx, edit.Task.ID)
	if err != nil || persisted.ApprovalBinding != nil || persisted.IssueDraft == nil {
		t.Fatalf("edit did not invalidate stored approval: %+v, %v", persisted, err)
	}
	change := ownerTurn("change-draft", "issue: include keyboard shortcuts")
	if change.Task == nil || change.Task.ID != draftOut.Task.ID || change.Offload == nil {
		t.Fatalf("unexpected revision: %+v", change)
	}
	model := poolOpts.IssueDraftModel.(*stubCoreDraftModel)
	model.replyJSON = strings.Replace(model.replyJSON, "Saving triggers nil deref.", "Saving with keyboard shortcuts crashes.", 1)
	if _, err := store.IngestSignal(ctx, *change.Offload); err != nil {
		t.Fatal(err)
	}
	revised, err := codingHandler(ctx, assistant.StoredSignal{Signal: *change.Offload}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(model.prompt, "Saving triggers nil deref.") || !strings.Contains(model.prompt, "include keyboard shortcuts") {
		t.Fatalf("missing revision context: %s", model.prompt)
	}
	if revised.Task == nil || revised.Task.Status != contracts.TaskWaitingApproval || revised.Task.ApprovalBinding == nil || revised.Task.ApprovalBinding.PayloadSHA256 == draftOut.Task.ApprovalBinding.PayloadSHA256 || revised.Task.ApprovalBinding.TaskRevision != revised.Task.Revision {
		t.Fatalf("expected fresh binding: %+v", revised.Task)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: change.Offload.Source, SignalEventID: change.Offload.EventID, Task: revised.Task, Events: revised.Events}); err != nil {
		t.Fatal(err)
	}

	// 5. Owner runs /approve <task_id> -> PoolDeterministic enqueues consumer.github -> Dispatch creates issue #88.
	for _, action := range []string{"approve", "edit", "reject"} {
		stale := ownerTurn("stale-"+action, fmt.Sprintf("/%s %s r%d", action, draftOut.Task.ID, draftOut.Task.Revision))
		if stale.Task != nil || stale.Offload != nil {
			t.Fatalf("stale %s advanced the draft", action)
		}
	}
	assertDraftApprovalButtons(t, revised.Outbox, revised.Task.ID, revised.Task.Revision)
	approvePayload, _ := json.Marshal(map[string]any{"text": fmt.Sprintf("/approve %s r%d", revised.Task.ID, revised.Task.Revision)})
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
	if !strings.Contains(createdBody, "keyboard shortcuts") || postCount != 1 || createdTitle != "fix(ui): crash on save" || !strings.Contains(createdBody, "ai-infra-approval:") {
		t.Fatalf("unexpected GitHub POST: count=%d title=%q body=%q", postCount, createdTitle, createdBody)
	}
	if !strings.Contains(cRes.Summary, "https://github.com/example/app/issues/88") {
		t.Fatalf("expected issue URL in consumer result summary, got %q", cRes.Summary)
	}

	// A missing repository prompts for clarification on the same task.
	next := ownerTurn("new-draft", "/issue report a broken keyboard shortcut")
	runDraft := func(signal *contracts.Signal) assistant.BackendOutcome {
		t.Helper()
		if _, err := store.IngestSignal(ctx, *signal); err != nil {
			t.Fatal(err)
		}
		out, err := codingHandler(ctx, assistant.StoredSignal{Signal: *signal}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: signal.Source, SignalEventID: signal.EventID, Task: out.Task, Events: out.Events}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	finalDraft := model.replyJSON
	model.replyJSON = `{"needs_clarification":true,"clarification_question":"Which repository, example/lib or example/app?"}`
	waiting := runDraft(next.Offload)
	if waiting.Task.Status != contracts.TaskWaitingUser {
		t.Fatalf("expected clarification: %+v", waiting.Task)
	}
	// Two replies read the same question. Delay one commit until the next question.
	delayed := inSig
	delayed.EventID = "delayed"
	delayed.Payload = []byte(`{"text":"issue: the first one"}`)
	if _, err := store.IngestSignal(ctx, delayed); err != nil {
		t.Fatal(err)
	}
	old, err := rec(ctx, assistant.StoredSignal{Signal: delayed})
	if err != nil || old.Offload == nil {
		t.Fatalf("missing delayed reply: %+v, %v", old, err)
	}
	model.replyJSON = `{"needs_clarification":true,"clarification_question":"Which platform?"}`
	clarified := runDraft(ownerTurn("first-reply", "issue: the second one").Offload)
	if clarified.Task.Status != contracts.TaskWaitingUser {
		t.Fatal("expected another clarification")
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{SignalSource: delayed.Source, SignalEventID: delayed.EventID, Task: old.Task, Events: old.Events}); err == nil || !strings.Contains(err.Error(), "revision changed") {
		t.Fatalf("expected stale reply rejection, got %v", err)
	}
	// Complete the delayed interactive decision, then try to reclaim it after its lease expires.
	orch, err := assistant.NewTwoLaneOrchestrator(store, assistant.TwoLaneConfig{LeaseTTL: time.Minute}, func(_ context.Context, claimed assistant.StoredSignal) (assistant.TriageOutcome, error) {
		if claimed.Signal.EventID != delayed.EventID {
			t.Fatalf("claimed %s", claimed.Signal.EventID)
		}
		return old, nil
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := orch.StepLane(ctx, contracts.LaneInteractive, "first"); err != nil || !worked {
		t.Fatalf("complete delayed reply: %v, %v", worked, err)
	}
	orch.SetClock(func() time.Time { return time.Now().Add(time.Hour) })
	if worked, err := orch.StepLane(ctx, contracts.LaneInteractive, "retry"); err != nil || worked {
		t.Fatalf("stale reply reclaimed: %v, %v", worked, err)
	}
	model.replyJSON = finalDraft
	clarification := ownerTurn("clarify-platform", "issue: desktop")
	if clarification.Offload == nil || clarification.Task.ID != next.Task.ID {
		t.Fatalf("missing continuation: %+v", clarification)
	}
	ready := runDraft(clarification.Offload)
	if ready.Task.Status != contracts.TaskWaitingApproval || !strings.Contains(model.prompt, "broken keyboard shortcut") || !strings.Contains(model.prompt, "Which repository, example/lib or example/app?") || !strings.Contains(model.prompt, "the second one") || !strings.Contains(model.prompt, "Which platform?") {
		t.Fatalf("incomplete follow-up: %+v, %s", ready.Task, model.prompt)
	}
	assertDraftApprovalButtons(t, ready.Outbox, ready.Task.ID, ready.Task.Revision)
	inline := ownerTurn("inline-edit", "/edit "+ready.Task.ID+" adjust the labels")
	if inline.Offload == nil || inline.Task.ApprovalBinding != nil {
		t.Fatalf("expected direct re-draft: %+v", inline)
	}
	ready = runDraft(inline.Offload)
	if ready.Task.ApprovalBinding == nil || !strings.Contains(model.prompt, "adjust the labels") {
		t.Fatalf("missing revised approval: %+v", ready.Task)
	}
}

func TestAssistantCore_EditIssueDraftPreservesTemplate(t *testing.T) {
	ctx := context.Background()
	db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	tplStore := assistant.NewIssueTemplateStore(nil)
	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      "https://api.example.org",
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   &http.Client{},
	})
	if err != nil {
		t.Fatal(err)
	}
	model := &stubCoreDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"fix(ui): crash on save","body":"## Bug Description\nSaving crashes.","labels":[]}`,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	codingHandler := buildBackendPoolHandlerWithOptions(store, &assistant.OpenAIModelClient{}, pub, nil, logger, backendPoolOptions{
		IssueDraftModel:      model,
		IssueTemplates:       tplStore,
		IssueTemplateOwnerID: "owner-1",
		AllowedDraftReposFn:  func() []string { return []string{"example/app"} },
		Redactor:             logging.NewRedactor(),
	})
	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, time.Now, assistant.ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})

	send := func(event, text string) assistant.TriageOutcome {
		t.Helper()
		payload, _ := json.Marshal(map[string]string{"text": text})
		sig := contracts.Signal{
			SchemaVersion:  "1",
			Source:         "web:dev-1",
			EventID:        event,
			EmittedAt:      time.Now().UTC(),
			Actor:          "owner-1",
			ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
			Kind:           "message",
			Payload:        payload,
			Lane:           contracts.LaneInteractive,
			Provider:       "web",
			AccountID:      "owner-1",
			ConversationID: "web:dev-1",
			EventKind:      contracts.EventMessage,
		}
		if _, err := store.IngestSignal(ctx, sig); err != nil {
			t.Fatal(err)
		}
		out, err := rec(ctx, assistant.StoredSignal{Signal: sig})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			Task:          out.Task,
			IsNewTask:     out.IsNewTask,
			Events:        out.Events,
			CommittedAt:   time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	runDraft := func(signal *contracts.Signal) assistant.BackendOutcome {
		t.Helper()
		if _, err := store.IngestSignal(ctx, *signal); err != nil {
			t.Fatal(err)
		}
		out, err := codingHandler(ctx, assistant.StoredSignal{Signal: *signal}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource:  signal.Source,
			SignalEventID: signal.EventID,
			Task:          out.Task,
			Events:        out.Events,
			OutboxActions: out.Outbox,
			CommittedAt:   time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}

	first := send("ev-start", "/issue example/app bug-report crash on save")
	drafted := runDraft(first.Offload)
	persisted, err := store.GetTask(ctx, drafted.Task.ID)
	if err != nil || persisted.Status != contracts.TaskWaitingApproval || persisted.IssueDraft == nil || persisted.IssueDraft.Template != "bug-report" {
		t.Fatalf("expected persisted bug-report template on pending review, got %+v, err=%v", persisted, err)
	}

	// 1. Title-only edit: when the model omits template_slug (or returns an unknown slug),
	// the persisted previous template ("bug-report") acts as the default and keeps its default labels.
	model.replyJSON = `{"repo":"example/app","template_slug":"","title":"crash on ctrl+s","body":"## Bug Description\nSaving crashes.","labels":[]}`
	edited := send("ev-edit", fmt.Sprintf("/edit %s r%d change title to crash on ctrl+s", drafted.Task.ID, drafted.Task.Revision))
	if edited.Offload == nil {
		t.Fatalf("expected inline edit offload, got %+v", edited)
	}
	revised := runDraft(edited.Offload)
	if !strings.Contains(model.prompt, `"template_hint":"bug-report"`) {
		t.Fatalf("expected template_hint=bug-report in revision prompt, got %s", model.prompt)
	}
	if !strings.Contains(revised.Task.Summary, "(bug-report)") {
		t.Fatalf("expected revised summary to keep bug-report template, got %q", revised.Task.Summary)
	}
	if revised.Task.IssueDraft == nil || revised.Task.IssueDraft.Template != "bug-report" {
		t.Fatalf("expected revised pending review to persist bug-report template, got %+v", revised.Task.IssueDraft)
	}
	if revised.Task.ApprovalBinding == nil {
		t.Fatal("expected revised approval binding")
	}
	// Verify default label from bug-report ("bug") is retained and feature-request's ("enhancement") was not applied.
	rawPayload, err := base64.StdEncoding.DecodeString(revised.Task.ApprovalBinding.PayloadBase64)
	if err != nil {
		t.Fatalf("decode revised payload: %v", err)
	}
	var payload assistant.CreateIssueApprovalPayload
	if err := json.Unmarshal(rawPayload, &payload); err != nil {
		t.Fatalf("unmarshal revised payload: %v", err)
	}
	if len(payload.Labels) != 1 || payload.Labels[0] != "bug" {
		t.Fatalf("expected revised payload labels [bug], got %+v", payload.Labels)
	}
	if len(revised.Outbox) != 1 {
		t.Fatalf("expected 1 outbox reply, got %d", len(revised.Outbox))
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(revised.Outbox[0].Payload, &intent); err != nil {
		t.Fatal(err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rp.Text, "Template: bug-report") || !strings.Contains(rp.Text, "Labels: bug") || strings.Contains(rp.Text, "enhancement") {
		t.Fatalf("unexpected revised preview text: %s", rp.Text)
	}

	// 2. Explicit template switch: when the owner asks to switch to an enabled replacement
	// template ("feature-request") and the model returns it, honor the replacement and its default labels.
	model.replyJSON = `{"repo":"example/app","template_slug":"feature-request","title":"add autosave on ctrl+s","body":"## Feature\nSupport autosave.","labels":[]}`
	switched := send("ev-switch-tpl", fmt.Sprintf("/edit %s r%d switch this to feature-request", revised.Task.ID, revised.Task.Revision))
	if switched.Offload == nil {
		t.Fatalf("expected template switch offload, got %+v", switched)
	}
	revised = runDraft(switched.Offload)
	if revised.Task.IssueDraft == nil || revised.Task.IssueDraft.Template != "feature-request" {
		t.Fatalf("expected switched pending review to persist feature-request template, got %+v", revised.Task.IssueDraft)
	}
	rawPayload, err = base64.StdEncoding.DecodeString(revised.Task.ApprovalBinding.PayloadBase64)
	if err != nil {
		t.Fatalf("decode switched payload: %v", err)
	}
	payload = assistant.CreateIssueApprovalPayload{}
	if err := json.Unmarshal(rawPayload, &payload); err != nil {
		t.Fatalf("unmarshal switched payload: %v", err)
	}
	if len(payload.Labels) != 1 || payload.Labels[0] != "enhancement" {
		t.Fatalf("expected switched payload labels [enhancement], got %+v", payload.Labels)
	}
	if !strings.Contains(revised.Task.Summary, "(feature-request)") {
		t.Fatalf("expected switched summary to use feature-request, got %q", revised.Task.Summary)
	}

	// Approving clears IssueDraft metadata while keeping the consumed ApprovalBinding.
	approved := send("ev-approve", fmt.Sprintf("/approve %s r%d", revised.Task.ID, revised.Task.Revision))
	if approved.Offload == nil || approved.Task == nil || approved.Task.IssueDraft != nil {
		t.Fatalf("expected approval to clear IssueDraft, got %+v", approved)
	}
	afterApprove, err := store.GetTask(ctx, revised.Task.ID)
	if err != nil || afterApprove.IssueDraft != nil || afterApprove.ApprovalBinding == nil {
		t.Fatalf("expected cleared IssueDraft and retained ApprovalBinding after approve, got %+v, err=%v", afterApprove, err)
	}
}

func assertDraftApprovalButtons(t *testing.T, outbox []contracts.OutboxAction, taskID string, revision int) {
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
	if len(rp.Buttons) != 1 || len(rp.Buttons[0]) != 3 {
		t.Fatalf("expected 1 row of 3 approval buttons, got %+v", rp.Buttons)
	}
	if rp.Buttons[0][0].Label != "Approve" || rp.Buttons[0][0].Data != fmt.Sprintf("/approve %s r%d", taskID, revision) {
		t.Fatalf("unexpected approve button: %+v", rp.Buttons[0][0])
	}
	if rp.Buttons[0][1].Data != fmt.Sprintf("/edit %s r%d", taskID, revision) {
		t.Fatal(rp.Buttons)
	}
	if rp.Buttons[0][2].Label != "Reject" || rp.Buttons[0][2].Data != fmt.Sprintf("/reject %s r%d", taskID, revision) {
		t.Fatalf("unexpected reject button: %+v", rp.Buttons[0][2])
	}
}

type stubCoreLane1Model struct {
	decision assistant.TriageDecision
}

func (m *stubCoreLane1Model) Triage(_ context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
	return m.decision, nil
}

func TestAssistantCore_MultiIssuePluralDelegatesEndToEnd(t *testing.T) {
	ctx := context.Background()
	db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "batch-issues.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	tplStore := assistant.NewIssueTemplateStore(nil)
	caps := buildRuntimeCapabilityRegistryWithOptions(assistant.Config{}, daguCredentials{}, nil, true)

	var createdTitles []string
	transport := githubRoundTrip(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/app/issues":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/example/app/issues":
			var body struct {
				Title string `json:"title"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			createdTitles = append(createdTitles, body.Title)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(fmt.Sprintf(`{"number":%d,"html_url":"https://github.com/example/app/issues/%d"}`, 100+len(createdTitles), 100+len(createdTitles))))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
		return w.Result(), nil
	})
	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      "https://api.example.org",
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   &http.Client{Transport: transport},
	})
	if err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	poolOpts := backendPoolOptions{
		IssueDraftModel: &stubCoreDraftModel{
			replyJSON: `{"issues":[
				{"repo":"example/app","template_slug":"feature-request","title":"add shelf tags","body":"## Feature\nSeries and per-volume tags.","labels":["ui"]},
				{"repo":"example/app","template_slug":"feature-request","title":"debug feedback free-text list","body":"## Feature\nBatch issue list in debug feedback tab.","labels":["debug"]}
			]}`,
		},
		IssueTemplates:       tplStore,
		IssueTemplateOwnerID: "owner-1",
		AllowedDraftReposFn:  func() []string { return []string{"example/app"} },
		Redactor:             logging.NewRedactor(),
	}
	codingHandler := buildBackendPoolHandlerWithOptions(store, &assistant.OpenAIModelClient{}, pub, nil, logger, poolOpts)
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, pub, nil, logger, poolOpts)

	// 1. Lane 1 LLM emits plural Delegates (Delegate == nil) for a 2-issue request.
	lane1Model := &stubCoreLane1Model{
		decision: assistant.TriageDecision{
			Decision:  assistant.DecisionDelegate,
			TaskTitle: "app add 2 issues",
			Delegates: []assistant.DelegateSpec{
				{Consumer: "consumer.github", Operation: "create_issue", Input: json.RawMessage(`{"repo":"example/app"}`)},
				{Consumer: "consumer.github", Operation: "create_issue", Input: json.RawMessage(`{"repo":"example/app"}`)},
			},
		},
	}
	rec := assistant.DefaultReceptionistWithOptions(store, lane1Model, nil, time.Now, assistant.ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		Capabilities:               caps,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})
	reqPayload, _ := json.Marshal(map[string]any{"text": "+issues to example/app\n- shelf tags\n- debug feedback list"})
	inSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "web:dev-1",
		EventID:        "ev-batch-1",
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
	seq1, _, err := store.IngestPrioritySignal(ctx, inSig)
	if err != nil {
		t.Fatal(err)
	}
	leased1, err := store.ClaimNextSignal(ctx, contracts.LaneInteractive, "lane1-w", time.Minute, time.Now().UTC())
	if err != nil || leased1 == nil || leased1.Seq != seq1 {
		t.Fatalf("claim lane1 signal: %+v, err=%v", leased1, err)
	}
	lane1Out, err := rec(ctx, *leased1)
	if err != nil {
		t.Fatal(err)
	}
	if lane1Out.Offload == nil || lane1Out.Task == nil || lane1Out.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected Lane 1 offload, got %+v", lane1Out)
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased1.Seq, "lane1-w", assistant.DecisionCommit{
		SignalSource:  inSig.Source,
		SignalEventID: inSig.EventID,
		Task:          lane1Out.Task,
		IsNewTask:     lane1Out.IsNewTask,
		Events:        lane1Out.Events,
		OutboxActions: lane1Out.ExtraOutbox,
		CommittedAt:   time.Now().UTC(),
	}, lane1Out.Offload); err != nil {
		t.Fatal(err)
	}

	// 2. Lane 2 drafts 2 separate waiting_approval tasks atomically in SQLite.
	leased2, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "lane2-w", time.Minute, time.Now().UTC())
	if err != nil || leased2 == nil {
		t.Fatalf("claim lane2 signal: %+v, err=%v", leased2, err)
	}
	draftOut, err := codingHandler(ctx, *leased2, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatal(err)
	}
	if draftOut.Task == nil || len(draftOut.AdditionalTasks) != 1 || len(draftOut.Outbox) != 2 {
		t.Fatalf("expected 1 parent + 1 additional task + 2 outbox replies, got task=%v additional=%d outbox=%d", draftOut.Task != nil, len(draftOut.AdditionalTasks), len(draftOut.Outbox))
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased2.Seq, "lane2-w", assistant.DecisionCommit{
		SignalSource:    leased2.Signal.Source,
		SignalEventID:   leased2.Signal.EventID,
		Task:            draftOut.Task,
		IsNewTask:       draftOut.IsNewTask,
		AdditionalTasks: draftOut.AdditionalTasks,
		Events:          draftOut.Events,
		OutboxActions:   draftOut.Outbox,
		CommittedAt:     time.Now().UTC(),
	}, draftOut.FollowUp); err != nil {
		t.Fatal(err)
	}

	childTask := draftOut.AdditionalTasks[0].Task
	if childTask.ParentTaskID != "" {
		t.Fatalf("expected independent batch draft with empty ParentTaskID, got %q", childTask.ParentTaskID)
	}
	if childTask.Title != "Draft GitHub issue" {
		t.Fatalf("expected generic task title for extra draft, got %q", childTask.Title)
	}
	assertDraftApprovalButtons(t, draftOut.Outbox[:1], draftOut.Task.ID, draftOut.Task.Revision)
	assertDraftApprovalButtons(t, draftOut.Outbox[1:], childTask.ID, childTask.Revision)

	// 3. Approve draft #2 FIRST and verify unpublished draft #1 remains waiting_approval (no parent-join auto-completion).
	for i, target := range []*contracts.Task{childTask, draftOut.Task} {
		cmdPayload, _ := json.Marshal(map[string]any{"text": fmt.Sprintf("/approve %s r%d", target.ID, target.Revision)})
		cmdSig := contracts.Signal{
			SchemaVersion:  "1",
			Source:         "web:dev-1",
			EventID:        fmt.Sprintf("ev-approve-%d", i+1),
			EmittedAt:      time.Now().UTC(),
			Actor:          "owner-1",
			ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
			Kind:           "message",
			Payload:        cmdPayload,
			Lane:           contracts.LaneInteractive,
			Provider:       "web",
			AccountID:      "owner-1",
			ConversationID: "web:dev-1",
			EventKind:      contracts.EventMessage,
		}
		_, _, err := store.IngestPrioritySignal(ctx, cmdSig)
		if err != nil {
			t.Fatal(err)
		}
		leasedCmd, err := store.ClaimNextSignal(ctx, contracts.LaneInteractive, "lane1-w", time.Minute, time.Now().UTC())
		if err != nil || leasedCmd == nil {
			t.Fatalf("claim approve cmd %d: %v", i+1, err)
		}
		appOut, err := rec(ctx, *leasedCmd)
		if err != nil || appOut.Offload == nil {
			t.Fatalf("approve task %s failed: out=%+v err=%v", target.ID, appOut, err)
		}
		if _, err := store.CompleteLeasedSignal(ctx, leasedCmd.Seq, "lane1-w", assistant.DecisionCommit{
			SignalSource:  cmdSig.Source,
			SignalEventID: cmdSig.EventID,
			Task:          appOut.Task,
			IsNewTask:     appOut.IsNewTask,
			Events:        appOut.Events,
			OutboxActions: appOut.ExtraOutbox,
			CommittedAt:   time.Now().UTC(),
		}, appOut.Offload); err != nil {
			t.Fatal(err)
		}
		leasedExec, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "lane2-det", time.Minute, time.Now().UTC())
		if err != nil || leasedExec == nil {
			t.Fatalf("claim create_issue exec %d: %v", i+1, err)
		}
		execOut, err := detHandler(ctx, *leasedExec, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
		if err != nil || execOut.Task == nil || len(execOut.Outbox) != 1 || execOut.Outbox[0].Consumer != ghpub.ConsumerName || execOut.Outbox[0].Operation != "create_issue" {
			t.Fatalf("execute approved issue %d failed: out=%+v err=%v", i+1, execOut, err)
		}
		if _, err := store.CompleteLeasedSignal(ctx, leasedExec.Seq, "lane2-det", assistant.DecisionCommit{
			SignalSource:  leasedExec.Signal.Source,
			SignalEventID: leasedExec.Signal.EventID,
			Task:          execOut.Task,
			IsNewTask:     execOut.IsNewTask,
			Events:        execOut.Events,
			OutboxActions: execOut.Outbox,
			CommittedAt:   time.Now().UTC(),
		}, execOut.FollowUp); err != nil {
			t.Fatal(err)
		}
		cRes, err := pub.Dispatch(ctx, execOut.Outbox[0])
		if err != nil {
			t.Fatalf("pub.Dispatch issue %d failed: %v", i+1, err)
		}
		// Feed consumer_result back into Lane 2 deterministic handler to verify no unintended parent completion.
		resPayload, _ := json.Marshal(cRes)
		resSig := contracts.Signal{
			SchemaVersion:  "1",
			Source:         ghpub.ConsumerName,
			EventID:        fmt.Sprintf("res-batch-%d", i+1),
			EmittedAt:      time.Now().UTC(),
			ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
			Kind:           "consumer_result",
			Payload:        resPayload,
			Lane:           contracts.LaneBackend,
			ConversationID: "web:dev-1",
		}
		if _, _, err := store.IngestPrioritySignal(ctx, resSig); err != nil {
			t.Fatal(err)
		}
		leasedRes, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "lane2-det", time.Minute, time.Now().UTC())
		if err != nil || leasedRes == nil {
			t.Fatalf("claim consumer_result %d: %v", i+1, err)
		}
		resOut, err := detHandler(ctx, *leasedRes, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
		if err != nil || resOut.Task == nil || resOut.Task.Status != contracts.TaskCompleted {
			t.Fatalf("consumer_result %d failed: out=%+v err=%v", i+1, resOut, err)
		}
		if _, err := store.CompleteLeasedSignal(ctx, leasedRes.Seq, "lane2-det", assistant.DecisionCommit{
			SignalSource:    leasedRes.Signal.Source,
			SignalEventID:   leasedRes.Signal.EventID,
			Task:            resOut.Task,
			AdditionalTasks: resOut.AdditionalTasks,
			Events:          resOut.Events,
			OutboxActions:   resOut.Outbox,
			CommittedAt:     time.Now().UTC(),
		}, resOut.FollowUp); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			stillWaiting, err := store.GetTask(ctx, draftOut.Task.ID)
			if err != nil || stillWaiting.Status != contracts.TaskWaitingApproval {
				t.Fatalf("approving draft #2 prematurely changed draft #1 status: %+v err=%v", stillWaiting, err)
			}
		}
	}
	if len(createdTitles) != 2 {
		t.Fatalf("expected 2 GitHub issues created, got %d (%+v)", len(createdTitles), createdTitles)
	}
}
