package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestProactiveBindingRevalidatorEnforcesPolicyAndAccount(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	exp := now.Add(time.Hour)

	payload := []byte(`{"dag":"github-issue-fix","params":"REPO=owner/repo ISSUE_NUMBER=7"}`)
	sum := sha256.Sum256(payload)
	acctA := githubCredentialIdentity("token-A")
	acctB := githubCredentialIdentity("token-B")
	if acctA == "" || acctA == acctB {
		t.Fatalf("expected distinct non-empty credential identities, got %q vs %q", acctA, acctB)
	}

	binding := contracts.ApprovalBinding{
		Account:        acctA,
		Repo:           "owner/repo",
		Target:         "owner/repo#7",
		Action:         "dispatch_github_issue",
		PayloadBase64:  base64.StdEncoding.EncodeToString(payload),
		PayloadSHA256:  hex.EncodeToString(sum[:]),
		TaskRevision:   1,
		ExpiresAt:      &exp,
		PolicyRevision: "v1",
	}
	if _, err := store.IngestSignal(ctx, contracts.Signal{
		Source: "github:webhook", EventID: "ev-reval-1", EmittedAt: now, Actor: "ext", Kind: "github.issues",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  "github:webhook",
		SignalEventID: "ev-reval-1",
		Task: &contracts.Task{
			ID: "task-reval-1", Title: "Issue #7", Status: contracts.TaskWaitingConsumer,
			Revision: 2, ApprovalBinding: &binding, CreatedAt: now, UpdatedAt: now,
		},
		IsNewTask:   true,
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	allowRepo := true
	activeAccount := acctA
	revalidator := buildProactiveBindingRevalidator(store, bindingRevalidatorPolicy{
		dispatchAllowed: func(repo string) bool { return allowRepo && repo == "owner/repo" },
		currentAccount:  func() string { return activeAccount },
	})
	action := contracts.OutboxAction{ActionID: "act-1", TaskID: "task-reval-1", Consumer: dagu.ConsumerName}
	intent := contracts.WorkIntent{
		SchemaVersion: "1", ActionID: "act-1", TaskID: "task-reval-1",
		Consumer: dagu.ConsumerName, Operation: "enqueue_dag", ApprovalBinding: &binding, Input: payload,
	}

	// Valid under live policy and matching account.
	if err := revalidator(ctx, action, intent, now); err != nil {
		t.Fatalf("expected valid binding to pass, got %v", err)
	}

	// PostgreSQL JSONB key reordering/whitespace must still match approved Dagu payload.
	reordered := intent
	reordered.Input = json.RawMessage(`{"params": "REPO=owner/repo ISSUE_NUMBER=7", "dag": "github-issue-fix"}`)
	if err := revalidator(ctx, action, reordered, now); err != nil {
		t.Fatalf("expected JSONB-reordered Dagu input to pass, got %v", err)
	}

	// Tampering DAG name or parameters must fail revalidation.
	tamperedDAG := intent
	tamperedDAG.Input = json.RawMessage(`{"dag":"evil-dag","params":"REPO=owner/repo ISSUE_NUMBER=7"}`)
	if err := revalidator(ctx, action, tamperedDAG, now); err == nil || !strings.Contains(err.Error(), "differs from approval") {
		t.Fatalf("expected tampered Dagu DAG to fail revalidation, got %v", err)
	}
	tamperedParams := intent
	tamperedParams.Input = json.RawMessage(`{"dag":"github-issue-fix","params":"REPO=owner/repo ISSUE_NUMBER=99"}`)
	if err := revalidator(ctx, action, tamperedParams, now); err == nil || !strings.Contains(err.Error(), "differs from approval") {
		t.Fatalf("expected tampered Dagu params to fail revalidation, got %v", err)
	}

	// Revoking repo in Cockpit after approval must block dispatch.
	allowRepo = false
	if err := revalidator(ctx, action, intent, now); err == nil || !strings.Contains(err.Error(), "no longer allowed") {
		t.Fatalf("expected revoked repo to fail revalidation, got %v", err)
	}
	allowRepo = true

	// Rotating GitHub credential after approval must block dispatch.
	activeAccount = acctB
	if err := revalidator(ctx, action, intent, now); err == nil || !strings.Contains(err.Error(), "account mismatch") {
		t.Fatalf("expected rotated account to fail revalidation, got %v", err)
	}

	// Missing live credential identity must fail closed.
	activeAccount = ""
	if err := revalidator(ctx, action, intent, now); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("expected empty active account to fail closed, got %v", err)
	}

	activeAccount = acctA
	if _, err := store.SetPrivilege(ctx, acctA, binding.Action, contracts.DomainOps, contracts.PrivilegeL0, "owner"); err != nil {
		t.Fatal(err)
	}
	if err := revalidator(ctx, action, intent, now); err == nil {
		t.Fatal("disabled dispatch passed revalidation")
	}
	grant, err := store.SetPrivilege(ctx, acctA, binding.Action, contracts.DomainOps, contracts.PrivilegeL2, "owner")
	if err != nil {
		t.Fatal(err)
	}
	if err := revalidator(ctx, action, intent, now); err == nil || !strings.Contains(err.Error(), "policy_revision") {
		t.Fatalf("old approval survived re-enabling: %v", err)
	}
	if rev, err := githubApprovalRevision(ctx, store, acctA, binding.Action); err != nil || rev != grant.PolicyRevision {
		t.Fatalf("new approval revision = %q, %v", rev, err)
	}
}

type captureTriageModel struct {
	lastReq assistant.TriageRequest
	called  int
}

func (m *captureTriageModel) Triage(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	m.called++
	m.lastReq = req
	return assistant.TriageDecision{Decision: assistant.DecisionIgnore}, nil
}

type captureGuardReviewer struct {
	decision assistant.IssueScreeningDecision
}

func (r captureGuardReviewer) ReviewIssue(_ context.Context, _ string, _ assistant.IssueScreeningInput) (assistant.IssueGuardVote, error) {
	return assistant.IssueGuardVote{Decision: r.decision, Category: "ok", Reason: "test"}, nil
}

type stubDaguConsumer struct{ called int }

func (s *stubDaguConsumer) Name() string { return dagu.ConsumerName }
func (s *stubDaguConsumer) Dispatch(_ context.Context, act contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	s.called++
	return &contracts.ConsumerResult{ActionID: act.ActionID, TaskID: act.TaskID, Status: "deferred"}, nil
}

func TestControlTowerIssueDispatchPolicyAndAlertsAndReconcilerBreaker(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()
	acct := githubCredentialIdentity("tok-1")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Explicit L0 must block /dispatch, ScreenAllow, ScreenReview (without emitting web feed alerts!), and unbound Dagu dispatch.
	if _, err := store.SetPrivilege(ctx, acct, "dispatch_github_issue", contracts.DomainOps, contracts.PrivilegeL0, "owner"); err != nil {
		t.Fatal(err)
	}
	feed := assistant.NewWebReplyFeed(t.TempDir())
	proactiveDeps := &proactiveRuntimeDeps{
		ownerID:      "owner",
		webReplyFeed: feed,
		getProactive: func() assistant.ProactiveConfig { return assistant.ProactiveConfig{} },
	}
	model := &captureTriageModel{}
	opts := backendPoolOptions{
		AllowedRepos:         []string{"owner/repo"},
		CurrentGitHubAccount: func() string { return acct },
		IssueGuardModels:     []string{"gpt-5.4", "claude-sonnet-4"},
		GuardReviewer:        captureGuardReviewer{decision: assistant.ScreenAllow},
		ProactiveDeps:        proactiveDeps,
	}
	handler := buildBackendPoolHandlerWithOptions(store, model, nil, nil, logger, opts)
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, nil, nil, logger, opts)

	// 1. Manual /dispatch rejected under explicit L0.
	dispSig := contracts.Signal{
		SchemaVersion: "1", Source: "assistant:dispatch", EventID: "disp-l0", Actor: "owner",
		Kind: "backend.job", Lane: contracts.LaneBackend,
		Payload: json.RawMessage(`{"action":"manual_dispatch_issue","pool_hint":"deterministic","repo":"owner/repo","issue_number":10}`),
	}
	if _, err := detHandler(ctx, assistant.StoredSignal{Seq: 1, Signal: dispSig}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic}); err == nil {
		t.Fatal("expected /dispatch to be rejected under explicit L0")
	}

	// 2. ScreenAllow issue webhook blocked under explicit L0 (no outbox).
	issueSig := contracts.Signal{
		SchemaVersion: "1", Source: "github:owner/repo", EventID: "gh-issue-l0", Provider: "github",
		EventKind: contracts.EventWebhook, Kind: "github.webhook", Lane: contracts.LaneBackend,
		Payload: json.RawMessage(`{"metadata":{"github_event":"issues","action":"opened","repo":"owner/repo","number":11,"title":"Fix panic in dispatcher when payload is empty","body":"Steps to reproduce: enqueue an outbox action with empty payload and run DispatchBatch; expected clean validation error instead of crash.","author":"owner"}}`),
	}
	allowOut, err := handler(ctx, assistant.StoredSignal{Seq: 2, Signal: issueSig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("unexpected error on L0 screen allow: %v", err)
	}
	if len(allowOut.Outbox) != 0 || allowOut.Task != nil {
		t.Fatalf("explicit L0 must block ScreenAllow issue workflow, got %+v", allowOut)
	}

	// 3. ScreenReview under explicit L0 must fail BEFORE persisting approval buttons into WebReplyFeed.
	optsReview := opts
	optsReview.GuardReviewer = captureGuardReviewer{decision: assistant.ScreenReview}
	reviewHandler := buildBackendPoolHandlerWithOptions(store, model, nil, nil, logger, optsReview)
	reviewSig := issueSig
	reviewSig.EventID = "gh-issue-review-l0"
	reviewSig.Payload = json.RawMessage(`{"metadata":{"github_event":"issues","action":"opened","repo":"owner/repo","number":11,"title":"Fix panic in dispatcher when payload is empty","body":"Steps to reproduce: enqueue an outbox action with empty payload and run DispatchBatch; expected clean validation error instead of crash.","author":"external-user"}}`)
	if _, err := reviewHandler(ctx, assistant.StoredSignal{Seq: 3, Signal: reviewSig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard}); err == nil {
		t.Fatal("expected ScreenReview to fail under explicit L0")
	}
	if replies := feed.ListForOwner("owner", "", 10); len(replies) != 0 {
		t.Fatalf("policy rejection leaked approval buttons to web feed: %+v", replies)
	}

	// 4. Unbound Dagu github-issue-fix outbox action rejected by Dispatcher under explicit L0.
	daguConsumer := &stubDaguConsumer{}
	dispatcher := assistant.NewDispatcher(store, 3, logger)
	dispatcher.RegisterWithPolicy(daguConsumer, daguIssueDispatchConsumerPolicy(func() string { return acct }))
	daguInput := json.RawMessage(`{"dag":"github-issue-fix","params":"REPO=owner/repo ISSUE_NUMBER=12"}`)
	rawIntent, _ := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1", ActionID: "act-unbound-l0", TaskID: "task-unbound-l0",
		Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Input: daguInput,
	})
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "unbound-l0", Kind: "test", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "test", SignalEventID: "unbound-l0", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{ID: "task-unbound-l0", Title: "Issue 12", Status: contracts.TaskWaitingConsumer, CreatedAt: now, UpdatedAt: now},
		OutboxActions: []contracts.OutboxAction{{
			ActionID: "act-unbound-l0", TaskID: "task-unbound-l0", Consumer: dagu.ConsumerName,
			Operation: "enqueue_dag", Payload: rawIntent, Status: contracts.OutboxPending, CreatedAt: now,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := dispatcher.DispatchBatch(ctx, 10); err != nil || n != 0 || daguConsumer.called != 0 {
		t.Fatalf("explicit L0 must reject unbound Dagu issue dispatch: delivered=%d calls=%d err=%v", n, daguConsumer.called, err)
	}

	// 5. Ops worker must NOT receive Personal tasks (or Personal approval payloads) in model.Triage ActiveTasks.
	if _, err := store.SetPrivilege(ctx, "default", "calendar.read", contracts.DomainPersonal, contracts.PrivilegeL2, "owner"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "pers-active", Kind: "test", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "test", SignalEventID: "pers-active", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{
			ID: "task-personal-secret", Title: "Private doctor appointment", Status: contracts.TaskWaitingApproval,
			Domain: contracts.DomainPersonal,
			ApprovalBinding: &contracts.ApprovalBinding{
				Account: "default", Action: "calendar.read", PayloadBase64: "c2VjcmV0",
			},
			CreatedAt: now, UpdatedAt: now,
		},
	}); err != nil {
		t.Fatal(err)
	}
	prSig := contracts.Signal{
		SchemaVersion: "1", Source: "github:owner/repo", EventID: "gh-pr-ops", Provider: "github",
		EventKind: contracts.EventWebhook, Kind: "github.webhook", Lane: contracts.LaneBackend,
		Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"opened","repo":"owner/repo","number":5,"title":"PR"}}`),
	}
	if _, err := handler(ctx, assistant.StoredSignal{Seq: 4, Signal: prSig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard}); err != nil {
		t.Fatalf("ops triage handler failed: %v", err)
	}
	if model.called != 1 {
		t.Fatalf("expected model.Triage to be called once, got %d", model.called)
	}
	for _, task := range model.lastReq.ActiveTasks {
		if task.ID == "task-personal-secret" {
			t.Fatalf("personal task leaked into Ops worker TriageRequest.ActiveTasks: %+v", task)
		}
	}

	// 6. Reconciled deferred Dagu failures update the privilege circuit breaker exactly once and trip L3 -> L2 after 3 failures.
	if _, err := store.SetPrivilege(ctx, acct, "dispatch_github_issue", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		tid := "task-def-" + string(rune('0'+i))
		aid := "act-def-" + string(rune('0'+i))
		wi, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1", ActionID: aid, TaskID: tid, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Input: daguInput,
		})
		if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "seed-" + tid, Kind: "test", EmittedAt: now}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource: "test", SignalEventID: "seed-" + tid, IsNewTask: true, CommittedAt: now,
			Task: &contracts.Task{ID: tid, Title: "Deferred " + tid, Status: contracts.TaskWaitingWorker, Revision: 1, CreatedAt: now, UpdatedAt: now},
			OutboxActions: []contracts.OutboxAction{{
				ActionID: aid, TaskID: tid, Consumer: dagu.ConsumerName, Operation: "enqueue_dag",
				Payload: wi, Status: contracts.OutboxDelivered, CreatedAt: now,
			}},
		}); err != nil {
			t.Fatal(err)
		}
		resPayload, _ := json.Marshal(contracts.ConsumerResult{
			ActionID: aid, TaskID: tid, Status: "failed", ExternalRunID: aid, Summary: "failed",
		})
		crSig := contracts.Signal{
			SchemaVersion: "1", Source: dagu.ConsumerName, EventID: aid + ":failed",
			Actor: "dagu-reconciler", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: resPayload,
		}
		out, err := handleDeterministicConsumerResult(ctx, store, crSig, int64(100+i), now, logger, nil, opts)
		if err != nil {
			t.Fatalf("reconcile %d failed: %v", i, err)
		}
		if out.AfterCommit == nil {
			t.Fatalf("expected AfterCommit outcome recorder on reconciled deferred failure %d", i)
		}
		out.AfterCommit()
	}
	gotPriv, err := store.GetPrivilege(ctx, acct, "dispatch_github_issue")
	if err != nil {
		t.Fatal(err)
	}
	if gotPriv.Level != contracts.PrivilegeL2 || !gotPriv.BreakerTripped || gotPriv.ConsecutiveFailures != 3 {
		t.Fatalf("expected 3 reconciled deferred Dagu failures to trip L3->L2 breaker, got %+v", gotPriv)
	}
}
