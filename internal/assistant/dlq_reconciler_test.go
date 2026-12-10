package assistant

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestDLQReviewPolicyClassificationAndBoundedAutoReplay(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Now().UTC()

	// Seed 2 signals and move both to DLQ: one transient timeout, one poison validation error.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "test", EventID: "dlq-transient-1", Lane: contracts.LaneBackend, Payload: []byte(`{}`),
	})
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "test", EventID: "dlq-poison-1", Lane: contracts.LaneBackend, Payload: []byte(`{}`),
	})

	deadLetterOne := func(errMsg string) int64 {
		var seq int64
		for i := 0; i < 6; i++ {
			leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Duration(i+1)*time.Minute))
			if err != nil || leased == nil {
				t.Fatalf("claim attempt %d: %v %v", i, leased, err)
			}
			seq = leased.Seq
			dl, err := store.ReleaseSignalRetry(ctx, leased.Seq, "w1", time.Now().UTC(), errMsg)
			if err != nil {
				t.Fatal(err)
			}
			if dl {
				break
			}
		}
		return seq
	}

	seqT := deadLetterOne("upstream HTTP 503 timeout")
	seqP := deadLetterOne("invalid payload: reply channel is required")

	reviewer := NewDLQReviewer(1)
	rep1, err := reviewer.Sweep(ctx, store, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep1.AutoReplayed) != 1 || rep1.AutoReplayed[0].Seq != seqT {
		t.Fatalf("expected transient seq=%d auto-replayed, got %+v", seqT, rep1.AutoReplayed)
	}
	if len(rep1.Unresolved) != 1 || rep1.Unresolved[0].Seq != seqP || rep1.Unresolved[0].Class != DLQPoison {
		t.Fatalf("expected poison seq=%d unresolved, got %+v", seqP, rep1.Unresolved)
	}
	if digest := FormatDLQDigest(rep1); !strings.Contains(digest, "1 auto-replayed") || !strings.Contains(digest, "1 unresolved") {
		t.Fatalf("unexpected digest: %s", digest)
	}
}

func TestReconcileGitHubIssuesDanglingAndBacklogGuard(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	issues := []GitHubIssueSnapshot{
		{Repo: "example/repo", Number: 1, Title: "Todo 1", Author: "example", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 2, Title: "Todo 2", Author: "example", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 3, Title: "Todo 3 capped", Author: "example", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 4, Title: "Dangling in progress", Status: "In progress", UpdatedAt: now.Add(-2 * time.Hour)},
		{Repo: "example/repo", Number: 5, Title: "Old backlog item", Status: "Backlog", UpdatedAt: now.Add(-10 * 24 * time.Hour)},
		{Repo: "example/repo", Number: 6, Title: "Merged review", Status: "In review", LinkedPRMerged: true, UpdatedAt: now.Add(-time.Hour)},
	}
	plan := ReconcileGitHubIssues(issues, nil, IssueReconcileConfig{MaxDispatchPerSweep: 2}, now)
	if len(plan.ToDispatch) != 2 {
		t.Fatalf("expected bounded 2 dispatches, got %+v", plan.ToDispatch)
	}
	if len(plan.ToHoldApproval) != 0 {
		t.Fatalf("expected 0 ToHoldApproval for owner-authored issues, got %+v", plan.ToHoldApproval)
	}
	if len(plan.ToResetTodo) != 1 || plan.ToResetTodo[0].Number != 4 {
		t.Fatalf("expected dangling #4 reset to Todo, got %+v", plan.ToResetTodo)
	}
	if len(plan.BacklogDigest) != 1 || plan.BacklogDigest[0].Number != 5 {
		t.Fatalf("expected #5 in backlog digest only, got %+v", plan.BacklogDigest)
	}
	for _, d := range plan.ToDispatch {
		if d.Number == 5 {
			t.Fatal("Backlog issue must NEVER be auto-dispatched")
		}
	}
	if len(plan.ToMarkDone) != 1 || plan.ToMarkDone[0].Number != 6 {
		t.Fatalf("expected merged #6 marked Done, got %+v", plan.ToMarkDone)
	}
}

func TestReconcileGitHubIssuesHoldsExternalAndMissingAuthorTodo(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	issues := []GitHubIssueSnapshot{
		{Repo: "example/repo", Number: 10, Title: "External Todo", Author: "contributor-a", Body: "Please fix X", HTMLURL: "https://github.com/example/repo/issues/10", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 11, Title: "Missing Author Todo", Author: "", Body: "No login", HTMLURL: "https://github.com/example/repo/issues/11", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 12, Title: "External Capped Todo", Author: "contributor-b", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
		{Repo: "example/repo", Number: 13, Title: "Owner Todo", Author: "example", Status: "Todo", UpdatedAt: now.Add(-10 * time.Minute)},
	}
	plan := ReconcileGitHubIssues(issues, nil, IssueReconcileConfig{MaxDispatchPerSweep: 2}, now)
	if len(plan.ToDispatch) != 1 || plan.ToDispatch[0].Number != 13 {
		t.Fatalf("expected only owner #13 in ToDispatch, got %+v", plan.ToDispatch)
	}
	if len(plan.ToHoldApproval) != 2 || plan.ToHoldApproval[0].Number != 10 || plan.ToHoldApproval[1].Number != 11 {
		t.Fatalf("expected bounded [#10, #11] in ToHoldApproval, got %+v", plan.ToHoldApproval)
	}
}

func TestDispatchOwnerCommand(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Now().UTC()
	rec := DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:  "owner-1",
		RequireSingleOwner: true,
		DefaultGitHubRepo:  "example/personal-mesh",
	})
	out, err := rec(ctx, StoredSignal{
		Signal: contracts.Signal{
			SchemaVersion: "1",
			Source:        "web:dev-1",
			EventID:       "ev-disp-1",
			Actor:         "owner-1",
			Lane:          contracts.LaneInteractive,
			Payload:       json.RawMessage(`{"text":"/dispatch #25"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload == nil || out.Offload.Source != "assistant:dispatch" || !strings.Contains(string(out.Offload.Payload), `"issue_number":25`) {
		t.Fatalf("expected manual dispatch offload signal, got %+v", out.Offload)
	}
}
