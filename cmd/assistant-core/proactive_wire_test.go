package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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

	payload := []byte(`{"dag":"github-issue-fix"}`)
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
		Consumer: dagu.ConsumerName, Operation: "enqueue_dag", ApprovalBinding: &binding,
	}

	// Valid under live policy and matching account.
	if err := revalidator(ctx, action, intent, now); err != nil {
		t.Fatalf("expected valid binding to pass, got %v", err)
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
