package github_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/internal/assistant"
)

func TestGitHubPublisherBindingVerificationAndMerge(t *testing.T) {
	var seenMethod, seenPath, seenSHA string
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if v, ok := body["sha"].(string); ok {
			seenSHA = v
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"merged":true}`))
	}))
	defer ghAPI.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      ghAPI.URL,
		Token:        "ghp-test-token",
		AllowedRepos: []string{"example/personal-mesh"},
	})
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte(`{"pull_number":74,"merge_method":"squash"}`)
	binding := assistant.ComputeApprovalBinding("example/personal-mesh", "base111", "head222", "merge_pr", payload, 2)

	// 1. Tampered payload must fail closed before any GitHub HTTP call.
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/personal-mesh",
		Action:  "merge_pr",
		Payload: []byte(`{"pull_number":999,"merge_method":"squash"}`),
		Binding: binding,
	}); err == nil {
		t.Fatal("expected error for tampered payload digest")
	}
	if seenPath != "" {
		t.Fatalf("tampered request must not hit GitHub API, saw %s", seenPath)
	}

	// 2. Disallowed repo must fail closed.
	evilBinding := assistant.ComputeApprovalBinding("evil/repo", "base111", "head222", "merge_pr", payload, 2)
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "evil/repo",
		Action:  "merge_pr",
		Payload: payload,
		Binding: evilBinding,
	}); err == nil {
		t.Fatal("expected error for disallowed repo")
	}

	// 3. Valid bound merge_pr executes PUT /repos/.../pulls/74/merge with exact bound head_sha.
	res, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/personal-mesh",
		Action:  "merge_pr",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("ExecuteApproved valid merge_pr: %v", err)
	}
	if seenMethod != http.MethodPut || seenPath != "/repos/example/personal-mesh/pulls/74/merge" || seenSHA != "head222" {
		t.Fatalf("unexpected GitHub API call: %s %s sha=%s", seenMethod, seenPath, seenSHA)
	}
	if res.HTTPStatus != http.StatusOK {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestGitHubPublisherUpdateIssueStatus(t *testing.T) {
	var seenMethod, seenPath, seenVersion, seenStatus string
	returnCode := http.StatusOK
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		seenVersion = r.Header.Get("X-GitHub-Api-Version")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		seenStatus, _ = body["status"].(string)
		w.WriteHeader(returnCode)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ghAPI.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      ghAPI.URL,
		Token:        "ghp-test-token",
		AllowedRepos: []string{"example/personal-mesh"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Canonical status update uses X-GitHub-Api-Version: 2026-03-10.
	res, err := pub.UpdateIssueStatus(context.Background(), "example/personal-mesh", 22, "in progress")
	if err != nil {
		t.Fatalf("UpdateIssueStatus failed: %v", err)
	}
	if seenMethod != http.MethodPatch || seenPath != "/repos/example/personal-mesh/issues/22" || seenVersion != "2026-03-10" || seenStatus != "In progress" {
		t.Fatalf("unexpected request: method=%s path=%s ver=%s status=%s", seenMethod, seenPath, seenVersion, seenStatus)
	}
	if res.HTTPStatus != http.StatusOK {
		t.Fatalf("unexpected result: %+v", res)
	}

	// 2. Unsupported status fails closed before hitting API.
	seenPath = ""
	if _, err := pub.UpdateIssueStatus(context.Background(), "example/personal-mesh", 22, "InvalidStatus"); err == nil {
		t.Fatal("expected error for unsupported status")
	}
	if seenPath != "" {
		t.Fatalf("invalid status must not call API, saw %s", seenPath)
	}

	// 3. Disallowed repo fails closed.
	if _, err := pub.UpdateIssueStatus(context.Background(), "other/repo", 22, "Todo"); err == nil {
		t.Fatal("expected error for disallowed repo")
	}

	// 4. HTTP 422 (planning status disabled on repo) degrades gracefully without error.
	returnCode = http.StatusUnprocessableEntity
	res, err = pub.UpdateIssueStatus(context.Background(), "example/personal-mesh", 22, "In review")
	if err != nil {
		t.Fatalf("expected graceful skip on 422, got err: %v", err)
	}
	if res.HTTPStatus != http.StatusUnprocessableEntity {
		t.Fatalf("expected HTTPStatus=422, got %+v", res)
	}
}

func TestResolveIssueFromMergedPRCommentsAndClosesIdempotently(t *testing.T) {
	var commentsPosted []string
	var closedCount int
	var statusUpdates []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/personal-mesh/issues/34/comments":
			var existing []map[string]string
			for _, b := range commentsPosted {
				existing = append(existing, map[string]string{"body": b})
			}
			_ = json.NewEncoder(w).Encode(existing)
		case r.Method == http.MethodPost && r.URL.Path == "/repos/example/personal-mesh/issues/34/comments":
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			commentsPosted = append(commentsPosted, body.Body)
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/example/personal-mesh/issues/34":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["state"] == "closed" {
				closedCount++
			}
			if st, ok := body["status"].(string); ok {
				statusUpdates = append(statusUpdates, st)
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      srv.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/personal-mesh"},
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := pub.ResolveIssueFromMergedPR(context.Background(), "example/personal-mesh", 34, 39, "https://github.com/example/personal-mesh/pull/39"); err != nil {
		t.Fatalf("first ResolveIssueFromMergedPR failed: %v", err)
	}
	// Replay must deduplicate the comment.
	if err := pub.ResolveIssueFromMergedPR(context.Background(), "example/personal-mesh", 34, 39, "https://github.com/example/personal-mesh/pull/39"); err != nil {
		t.Fatalf("replay ResolveIssueFromMergedPR failed: %v", err)
	}
	if len(commentsPosted) != 1 || !strings.Contains(commentsPosted[0], "PR #39") {
		t.Fatalf("expected 1 deduplicated comment referencing PR #39, got %+v", commentsPosted)
	}
	if closedCount != 2 || len(statusUpdates) != 2 || statusUpdates[0] != "Done" {
		t.Fatalf("expected issue closed and status synced to Done, closed=%d statuses=%+v", closedCount, statusUpdates)
	}
}

func TestPublisherOwnerWildcardAllowlist(t *testing.T) {
	for _, bad := range []string{"*", "*/*", "example/pre*", "example/*suf", "../repo", "example/a/b"} {
		if _, err := ghpub.NewPublisher(ghpub.PublisherConfig{
			Token:        "ghp-test",
			AllowedRepos: []string{bad},
		}); err == nil {
			t.Fatalf("expected NewPublisher to reject invalid pattern %q", bad)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      srv.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/*"},
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewPublisher(owner/*) failed: %v", err)
	}
	if _, err := pub.ListOpenIssues(context.Background(), "example/any-public-repo", 10); err != nil {
		t.Fatalf("expected owner/* to allow example/any-public-repo, got %v", err)
	}
	if _, err := pub.ListOpenIssues(context.Background(), "other-owner/any-repo", 10); err == nil {
		t.Fatal("expected owner/* to reject other-owner/any-repo")
	}
	if _, err := pub.ListOpenIssues(context.Background(), "example/*", 10); err == nil {
		t.Fatal("expected wildcard literal example/* to be rejected as runtime repo")
	}
}
