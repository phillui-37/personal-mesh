package github_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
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

func TestGitHubPublisher_CreateIssueAndIdempotency(t *testing.T) {
	type storedIssue struct {
		Number  int      `json:"number"`
		Title   string   `json:"title"`
		Body    string   `json:"body"`
		Labels  []string `json:"labels,omitempty"`
		HTMLURL string   `json:"html_url"`
	}
	var issues []storedIssue
	var postPayloads []map[string]any
	nextNum := 42

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/app/issues":
			_ = json.NewEncoder(w).Encode(issues)
		case r.Method == http.MethodPost && r.URL.Path == "/repos/example/app/issues":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			postPayloads = append(postPayloads, body)
			num := nextNum
			nextNum++
			title, _ := body["title"].(string)
			issBody, _ := body["body"].(string)
			created := storedIssue{
				Number:  num,
				Title:   title,
				Body:    issBody,
				HTMLURL: "https://github.com/example/app/issues/" + string(rune('0'+num/10)) + string(rune('0'+num%10)),
			}
			issues = append([]storedIssue{created}, issues...)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(created)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      srv.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !pub.IsRepoAllowed("example/app") || pub.IsRepoAllowed("evil/repo") {
		t.Fatal("IsRepoAllowed mismatch")
	}

	payload, _ := json.Marshal(ghpub.CreateIssuePayload{
		Title:  "fix(ui): crash",
		Body:   "Steps to reproduce",
		Labels: []string{"bug"},
	})
	binding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", payload, 2)

	// 1. Happy path creates issue #42 with marker and returns URL in summary.
	res1, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-1",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("ExecuteApproved create_issue: %v", err)
	}
	if res1.HTTPStatus != http.StatusCreated || !strings.Contains(res1.Summary, "example/app#42") || !strings.Contains(res1.Summary, "https://github.com/example/app/issues/42") {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if len(postPayloads) != 1 {
		t.Fatalf("expected 1 POST, got %d", len(postPayloads))
	}
	if _, hasLabels := postPayloads[0]["labels"]; !hasLabels {
		t.Fatalf("expected labels included when non-empty")
	}

	// 2. Replay same TaskID deduplicates without issuing a second POST.
	resDup, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-1",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("replay create_issue: %v", err)
	}
	if resDup.HTTPStatus != http.StatusOK || !strings.Contains(resDup.Summary, "deduplicated") || len(postPayloads) != 1 {
		t.Fatalf("expected deduplicated 200 with no new POST, got %+v posts=%d", resDup, len(postPayloads))
	}

	// 3. Separate TaskID with identical payload creates a distinct second issue (#43).
	res2, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-2",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("second task create_issue: %v", err)
	}
	if res2.HTTPStatus != http.StatusCreated || !strings.Contains(res2.Summary, "example/app#43") || len(postPayloads) != 2 {
		t.Fatalf("expected second distinct issue #43, got %+v posts=%d", res2, len(postPayloads))
	}

	// 4. Empty labels omits "labels" key from POST body.
	noLabelPayload, _ := json.Marshal(ghpub.CreateIssuePayload{
		Title: "Plain issue",
		Body:  "Plain body",
	})
	noLabelBinding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", noLabelPayload, 2)
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-3",
		Payload: noLabelPayload,
		Binding: noLabelBinding,
	}); err != nil {
		t.Fatalf("empty labels create_issue: %v", err)
	}
	if _, hasLabels := postPayloads[2]["labels"]; hasLabels {
		t.Fatalf("expected labels omitted when empty, got %+v", postPayloads[2])
	}

	// 5. Un-allowlisted repo & SHA-256 mismatch fail closed.
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "evil/repo",
		Action:  "create_issue",
		TaskID:  "task-4",
		Payload: payload,
		Binding: assistant.ComputeApprovalBinding("evil/repo", "", "", "create_issue", payload, 2),
	}); err == nil {
		t.Fatal("expected error for un-allowlisted repo")
	}
	if _, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-5",
		Payload: []byte(`{"title":"tampered","body":"x"}`),
		Binding: binding,
	}); err == nil {
		t.Fatal("expected error for SHA-256 mismatch")
	}
}

func TestGitHubPublisher_CreateIssueSearchFallbackAndSanitizedMarker(t *testing.T) {
	var seenSearchQuery string
	var postCount int
	payload, _ := json.Marshal(ghpub.CreateIssuePayload{
		Title: "Bug title",
		Body:  "Bug body",
	})
	binding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", payload, 2)
	expectedMarker := "<!-- ai-infra-approval:taskweirdid1:" + binding.PayloadSHA256[:12] + " -->"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/app/issues":
			// Return 30 unrelated issues per page across pages 1..3 so publisher falls back to /search/issues.
			unrelated := make([]map[string]any, 30)
			for i := range unrelated {
				unrelated[i] = map[string]any{"number": 1000 + i, "body": "unrelated", "html_url": "https://github.com/example/app/issues/1000"}
			}
			_ = json.NewEncoder(w).Encode(unrelated)
		case r.Method == http.MethodGet && r.URL.Path == "/search/issues":
			seenSearchQuery = r.URL.Query().Get("q")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"incomplete_results": false,
				"items": []map[string]any{
					{
						"number":   77,
						"body":     "Bug body\n\n" + expectedMarker,
						"html_url": "https://github.com/example/app/issues/77",
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/example/app/issues":
			postCount++
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      srv.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task/weird id?+1",
		Payload: payload,
		Binding: binding,
	})
	if err != nil {
		t.Fatalf("ExecuteApproved search fallback: %v", err)
	}
	if postCount != 0 {
		t.Fatalf("expected 0 POST calls on search fallback deduplication, got %d", postCount)
	}
	if res.HTTPStatus != http.StatusOK || !strings.Contains(res.Summary, "example/app#77") || !strings.Contains(res.Summary, "deduplicated") {
		t.Fatalf("unexpected fallback result: %+v", res)
	}
	if !strings.Contains(seenSearchQuery, "taskweirdid1:"+binding.PayloadSHA256[:12]) || !strings.Contains(seenSearchQuery, "repo:example/app") {
		t.Fatalf("unexpected search query %q", seenSearchQuery)
	}
}

func TestGitHubPublisher_CreateIssueIncompleteSearchAndPartialPostFailClosed(t *testing.T) {
	payload, _ := json.Marshal(ghpub.CreateIssuePayload{
		Title: "Bug title",
		Body:  "Bug body",
	})
	binding := assistant.ComputeApprovalBinding("example/app", "", "", "create_issue", payload, 2)

	// 1. incomplete_results=true with 0 matches must return error without issuing POST.
	var posts int
	srvIncomplete := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example/app/issues":
			full := make([]map[string]any, 30)
			for i := range full {
				full[i] = map[string]any{"number": 2000 + i, "body": "other", "html_url": "https://github.com/example/app/issues/2000"}
			}
			_ = json.NewEncoder(w).Encode(full)
		case r.Method == http.MethodGet && r.URL.Path == "/search/issues":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"incomplete_results": true,
				"items":              []any{},
			})
		case r.Method == http.MethodPost:
			posts++
			w.WriteHeader(http.StatusCreated)
		}
	}))
	defer srvIncomplete.Close()

	pub1, _ := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase: srvIncomplete.URL, Token: "ghp-test", AllowedRepos: []string{"example/app"}, HTTPClient: srvIncomplete.Client(),
	})
	if _, err := pub1.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo: "example/app", Action: "create_issue", TaskID: "t-inc", Payload: payload, Binding: binding,
	}); err == nil || posts != 0 {
		t.Fatalf("expected error and 0 POSTs on incomplete_results=true, got err=%v posts=%d", err, posts)
	}

	// 2. Partial/truncated POST JSON response must fail rather than report Created #0.
	srvPartial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"number":`))
	}))
	defer srvPartial.Close()

	pub2, _ := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase: srvPartial.URL, Token: "ghp-test", AllowedRepos: []string{"example/app"}, HTTPClient: srvPartial.Client(),
	})
	if _, err := pub2.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo: "example/app", Action: "create_issue", TaskID: "t-part", Payload: payload, Binding: binding,
	}); err == nil {
		t.Fatal("expected error on truncated POST response")
	}
}

func TestGitHubPublisher_ListOpenIssuesDecodesAuthorBodyAndHTMLURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{
				"number": 101,
				"title": "  External bug report  ",
				"body": "  Repro steps here  ",
				"html_url": " https://github.com/example/app/issues/101 ",
				"user": {"login": " external-dev "},
				"status": "Todo",
				"updated_at": "2026-12-10T05:00:00Z"
			},
			{
				"number": 102,
				"title": "PR item must be skipped",
				"body": "PR body",
				"html_url": "https://github.com/example/app/pull/102",
				"user": {"login": "example"},
				"pull_request": {"url": "https://api.github.com/repos/example/app/pulls/102"},
				"updated_at": "2026-12-10T05:05:00Z"
			},
			{
				"number": 103,
				"title": "Missing user",
				"body": "",
				"html_url": "https://github.com/example/app/issues/103",
				"status": {"name": "Backlog"},
				"updated_at": "2026-12-10T05:10:00Z"
			}
		]`))
	}))
	defer srv.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      srv.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/app"},
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	items, err := pub.ListOpenIssues(context.Background(), "example/app", 10)
	if err != nil {
		t.Fatalf("ListOpenIssues: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 non-PR issues, got %d: %+v", len(items), items)
	}
	if items[0].Number != 101 || items[0].Author != "external-dev" || items[0].Body != "Repro steps here" ||
		items[0].HTMLURL != "https://github.com/example/app/issues/101" || items[0].Status != "Todo" ||
		items[0].Title != "External bug report" {
		t.Fatalf("unexpected decoded issue #101: %+v", items[0])
	}
	if items[1].Number != 103 || items[1].Author != "" || items[1].Status != "Backlog" {
		t.Fatalf("unexpected decoded issue #103: %+v", items[1])
	}
}

func TestExecuteApprovedFailsClosedWhenAccountUnavailable(t *testing.T) {
	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:        "http://127.0.0.1:1",
		Token:          "ghp-test",
		AllowedRepos:   []string{"example/app"},
		CurrentAccount: func() string { return "" },
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"title":"t","body":"b"}`)
	sum := sha256.Sum256(payload)
	_, err = pub.ExecuteApproved(context.Background(), ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-acct-1",
		Payload: payload,
		Binding: contracts.ApprovalBinding{
			Account:       "ghacct:abcdef0123456789",
			Repo:          "example/app",
			Action:        "create_issue",
			PayloadBase64: base64.StdEncoding.EncodeToString(payload),
			PayloadSHA256: hex.EncodeToString(sum[:]),
			TaskRevision:  1,
		},
	})
	if err == nil || !strings.Contains(err.Error(), "active GitHub account identity is unavailable") {
		t.Fatalf("expected fail-closed account unavailable error, got %v", err)
	}
}

func TestExecuteApprovedWrapsDedupGETAsPreWriteError(t *testing.T) {
	failGET := true
	failPOST := false
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if failGET {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`[]`))
			return
		}
		if failPOST {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"number":99,"html_url":"https://github.com/example/app/issues/99"}`))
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
	payload := []byte(`{"title":"Bug","body":"Details"}`)
	sum := sha256.Sum256(payload)
	req := ghpub.ApprovedActionRequest{
		Repo:    "example/app",
		Action:  "create_issue",
		TaskID:  "task-prewrite-1",
		Payload: payload,
		Binding: contracts.ApprovalBinding{
			Repo:          "example/app",
			Action:        "create_issue",
			PayloadBase64: base64.StdEncoding.EncodeToString(payload),
			PayloadSHA256: hex.EncodeToString(sum[:]),
			TaskRevision:  1,
		},
	}

	// Dedup GET failure must be wrapped as *contracts.PreWriteError (safe to retry).
	_, err = pub.ExecuteApproved(context.Background(), req)
	var preWrite *contracts.PreWriteError
	if err == nil || !errors.As(err, &preWrite) {
		t.Fatalf("expected PreWriteError on dedup GET 503, got %v", err)
	}

	// Actual POST write failure must NOT be wrapped as *contracts.PreWriteError (remains uncertain).
	failGET = false
	failPOST = true
	_, err = pub.ExecuteApproved(context.Background(), req)
	preWrite = nil
	if err == nil || errors.As(err, &preWrite) {
		t.Fatalf("expected non-PreWriteError on POST failure, got %v", err)
	}
}
