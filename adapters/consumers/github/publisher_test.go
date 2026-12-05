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
		AllowedRepos: []string{"phillui-37/personal_ai_infra"},
	})
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte(`{"pull_number":74,"merge_method":"squash"}`)
	binding := assistant.ComputeApprovalBinding("phillui-37/personal_ai_infra", "base111", "head222", "merge_pr", payload, 2)

	// 1. Tampered payload must fail closed before any GitHub HTTP call.
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "phillui-37/personal_ai_infra",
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
		Repo:    "phillui-37/personal_ai_infra",
		Action:  "merge_pr",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("ExecuteApproved valid merge_pr: %v", err)
	}
	if seenMethod != http.MethodPut || seenPath != "/repos/phillui-37/personal_ai_infra/pulls/74/merge" || seenSHA != "head222" {
		t.Fatalf("unexpected GitHub API call: %s %s sha=%s", seenMethod, seenPath, seenSHA)
	}
	if res.HTTPStatus != http.StatusOK {
		t.Fatalf("unexpected result: %+v", res)
	}
}
