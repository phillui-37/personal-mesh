package github_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	ghpub "github.com/open-personal-ai/framework/adapters/consumers/github"
	"github.com/open-personal-ai/framework/internal/assistant"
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
