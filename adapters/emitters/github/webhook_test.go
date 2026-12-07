package github_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	gh "github.com/phillui-37/personal-mesh/adapters/emitters/github"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func signBody(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestGitHubWebhookHMACAndLane2Routing(t *testing.T) {
	store := assistant.NewMemoryStore()
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	h, err := gh.NewWebhookHandler(gh.WebhookConfig{
		Secret:       "whsec-test-123",
		AllowedRepos: []string{"example/personal-mesh"},
	}, func(ctx context.Context, msg contracts.ChannelMessage) error {
		_, err := agg.Ingest(ctx, msg)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	prBody := []byte(`{"action":"opened","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example-owner"},"pull_request":{"number":74,"title":"PR D test","html_url":"https://github.com/example/personal-mesh/pull/74","base":{"sha":"aaa111"},"head":{"sha":"bbb222","ref":"feat/pr-d"}}}`)

	// 1. Invalid signature -> 401.
	badReq := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(prBody))
	badReq.Header.Set("X-GitHub-Event", "pull_request")
	badReq.Header.Set("X-GitHub-Delivery", "deliv-1")
	badReq.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid sig status = %d, want 401", badRec.Code)
	}

	// 2. Disallowed repo with valid signature -> 403.
	otherBody := []byte(`{"action":"opened","repository":{"full_name":"evil/other-repo"}}`)
	otherReq := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(otherBody))
	otherReq.Header.Set("X-GitHub-Event", "pull_request")
	otherReq.Header.Set("X-GitHub-Delivery", "deliv-2")
	otherReq.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", otherBody))
	otherRec := httptest.NewRecorder()
	h.ServeHTTP(otherRec, otherReq)
	if otherRec.Code != http.StatusForbidden {
		t.Fatalf("disallowed repo status = %d, want 403", otherRec.Code)
	}

	// 3. Valid allowlisted PR event -> 202 and lands strictly in Lane 2 (backend, P2).
	okReq := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(prBody))
	okReq.Header.Set("X-GitHub-Event", "pull_request")
	okReq.Header.Set("X-GitHub-Delivery", "deliv-3")
	okReq.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", prBody))
	okRec := httptest.NewRecorder()
	h.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusAccepted {
		t.Fatalf("valid PR webhook status = %d, want 202 (%s)", okRec.Code, okRec.Body.String())
	}

	// Interactive Lane 1 must remain completely empty (non-user webhook bypassed Lane 1).
	now := time.Now().UTC()
	if got, err := store.ClaimNextSignal(context.Background(), contracts.LaneInteractive, "w1", time.Minute, now); err != nil || got != nil {
		t.Fatalf("Lane 1 must not receive GitHub webhooks: got=%+v err=%v", got, err)
	}
	// Backend Lane 2 must receive the PR signal at P2.
	sig, err := store.ClaimNextSignal(context.Background(), contracts.LaneBackend, "w2", time.Minute, now)
	if err != nil || sig == nil {
		t.Fatalf("Lane 2 did not receive GitHub webhook: sig=%+v err=%v", sig, err)
	}
	if sig.Priority != contracts.PriorityEvent || sig.Signal.Provider != "github" {
		t.Fatalf("unexpected backend signal: priority=%d provider=%s", sig.Priority, sig.Signal.Provider)
	}

	// 4. Replaying the exact same authenticated body with a forged X-GitHub-Delivery header
	// must deduplicate on the authenticated body SHA-256 and NOT enqueue duplicate work.
	replayReq := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(prBody))
	replayReq.Header.Set("X-GitHub-Event", "pull_request")
	replayReq.Header.Set("X-GitHub-Delivery", "deliv-forged-replay-999")
	replayReq.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", prBody))
	replayRec := httptest.NewRecorder()
	h.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusAccepted {
		t.Fatalf("replay status = %d, want 202", replayRec.Code)
	}
	if dup, err := store.ClaimNextSignal(context.Background(), contracts.LaneBackend, "w3", time.Minute, now); err != nil || dup != nil {
		t.Fatalf("replayed body under new delivery ID must deduplicate: dup=%+v err=%v", dup, err)
	}

	// 5. Noisy non-actionable burst actions (e.g. issues/labeled, pull_request/labeled)
	// must return 202 ignored=true and NOT enqueue duplicate Lane 2 work.
	labeledBody := []byte(`{"action":"labeled","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example-owner"},"issue":{"number":6,"title":"Issue 6"}}`)
	labeledReq := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(labeledBody))
	labeledReq.Header.Set("X-GitHub-Event", "issues")
	labeledReq.Header.Set("X-GitHub-Delivery", "deliv-labeled-1")
	labeledReq.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", labeledBody))
	labeledRec := httptest.NewRecorder()
	h.ServeHTTP(labeledRec, labeledReq)
	if labeledRec.Code != http.StatusAccepted {
		t.Fatalf("labeled issue status = %d, want 202", labeledRec.Code)
	}
	if got, err := store.ClaimNextSignal(context.Background(), contracts.LaneBackend, "w4", time.Minute, now); err != nil || got != nil {
		t.Fatalf("issues/labeled burst must be ignored, got signal=%+v err=%v", got, err)
	}
}

func TestGitHubWebhookReviewReworkAndLinkedIssues(t *testing.T) {
	var captured []contracts.ChannelMessage
	h, err := gh.NewWebhookHandler(gh.WebhookConfig{
		Secret:       "whsec-test-123",
		AllowedRepos: []string{"example/personal-mesh"},
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		captured = append(captured, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	send := func(ev, deliv string, body []byte) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(body))
		req.Header.Set("X-GitHub-Event", ev)
		req.Header.Set("X-GitHub-Delivery", deliv)
		req.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	// 1. pull_request_review with changes_requested is accepted and carries linked_issues + review_state.
	reworkBody := []byte(`{"action":"submitted","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"reviewer"},"review":{"state":"changes_requested","body":"Please add unit tests"},"pull_request":{"number":88,"title":"Fix pipeline","body":"Closes #22 and fixes #24","html_url":"https://github.com/example/personal-mesh/pull/88","base":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"head":{"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","ref":"feat/fix"}}}`)
	if code := send("pull_request_review", "d-rev-1", reworkBody); code != http.StatusAccepted {
		t.Fatalf("changes_requested status=%d", code)
	}
	if len(captured) != 1 {
		t.Fatalf("expected 1 captured review rework, got %d", len(captured))
	}
	if captured[0].Metadata["review_state"] != "changes_requested" {
		t.Fatalf("unexpected review_state: %+v", captured[0].Metadata)
	}
	linked, _ := captured[0].Metadata["linked_issues"].([]int)
	if len(linked) != 2 || linked[0] != 22 || linked[1] != 24 {
		t.Fatalf("unexpected linked_issues: %+v", captured[0].Metadata["linked_issues"])
	}

	// 2. pull_request_review with approved is ignored.
	approvedBody := []byte(`{"action":"submitted","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"reviewer"},"review":{"state":"approved","body":"LGTM"},"pull_request":{"number":88,"title":"Fix pipeline","head":{"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}}`)
	if code := send("pull_request_review", "d-rev-2", approvedBody); code != http.StatusAccepted {
		t.Fatalf("approved review status=%d", code)
	}
	if len(captured) != 1 {
		t.Fatalf("approved review must be ignored, captured=%d", len(captured))
	}

	// 3. issues/opened captures title and body metadata for screening.
	issueBody := []byte(`{"action":"opened","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"issue":{"number":99,"title":"Add feature X","body":"Detailed implementation notes","html_url":"https://github.com/example/personal-mesh/issues/99"}}`)
	if code := send("issues", "d-iss-1", issueBody); code != http.StatusAccepted {
		t.Fatalf("issue opened status=%d", code)
	}
	if len(captured) != 2 {
		t.Fatalf("expected 2 captured messages, got %d", len(captured))
	}
	if captured[1].Metadata["title"] != "Add feature X" || captured[1].Metadata["body"] != "Detailed implementation notes" {
		t.Fatalf("expected issue title/body metadata, got %+v", captured[1].Metadata)
	}

	// 4. issues/status_changed -> Todo is accepted, whereas Backlog is ignored.
	todoBody := []byte(`{"action":"status_changed","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"issue":{"number":100,"title":"Ready task","status":"Todo","user":{"login":"example"}}}`)
	if code := send("issues", "d-todo-1", todoBody); code != http.StatusAccepted {
		t.Fatalf("status_changed Todo status=%d", code)
	}
	if len(captured) != 3 || captured[2].Metadata["issue_status"] != "Todo" {
		t.Fatalf("expected status_changed Todo captured, got len=%d", len(captured))
	}
	backlogBody := []byte(`{"action":"status_changed","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"issue":{"number":101,"title":"Backlog task","status":"Backlog","user":{"login":"example"}}}`)
	if code := send("issues", "d-backlog-1", backlogBody); code != http.StatusAccepted {
		t.Fatalf("status_changed Backlog status=%d", code)
	}
	if len(captured) != 3 {
		t.Fatalf("status_changed Backlog must be ignored, got len=%d", len(captured))
	}

	// 5. pull_request/closed is accepted ONLY when merged=true.
	mergedPRBody := []byte(`{"action":"closed","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"pull_request":{"number":102,"title":"Ship notifications","merged":true,"merged_by":{"login":"example"},"html_url":"https://github.com/example/personal-mesh/pull/102","user":{"login":"example"}}}`)
	if code := send("pull_request", "d-pr-merged-1", mergedPRBody); code != http.StatusAccepted {
		t.Fatalf("merged PR status=%d", code)
	}
	if len(captured) != 4 || captured[3].Metadata["merged"] != true || captured[3].Metadata["merged_by"] != "example" {
		t.Fatalf("expected merged PR captured with merged metadata, got len=%d meta=%+v", len(captured), captured[len(captured)-1].Metadata)
	}
	unmergedPRBody := []byte(`{"action":"closed","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"pull_request":{"number":103,"title":"Abandoned PR","merged":false,"user":{"login":"example"}}}`)
	if code := send("pull_request", "d-pr-closed-1", unmergedPRBody); code != http.StatusAccepted {
		t.Fatalf("unmerged closed PR status=%d", code)
	}
	if len(captured) != 4 {
		t.Fatalf("unmerged closed PR must be ignored, got len=%d", len(captured))
	}

	// 6. Real GitHub native Issue Status object payload ({"category":"backlog","id":2,"name":"Backlog"} and {"name":"Todo"}).
	objOpenedBody := []byte(`{"action":"opened","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"issue":{"number":104,"title":"Object status issue","body":"Details","status":{"category":"backlog","id":2,"name":"Backlog"},"user":{"login":"example"}}}`)
	if code := send("issues", "d-iss-obj-1", objOpenedBody); code != http.StatusAccepted {
		t.Fatalf("object status opened status=%d, want 202", code)
	}
	if len(captured) != 5 || captured[4].Metadata["issue_status"] != "Backlog" {
		t.Fatalf("expected object status Backlog captured, got len=%d meta=%+v", len(captured), captured[len(captured)-1].Metadata)
	}
	objTodoBody := []byte(`{"action":"status_changed","repository":{"full_name":"example/personal-mesh"},"sender":{"login":"example"},"issue":{"number":104,"title":"Object status issue","status":{"category":"todo","id":3,"name":"Todo"},"user":{"login":"example"}}}`)
	if code := send("issues", "d-iss-obj-2", objTodoBody); code != http.StatusAccepted {
		t.Fatalf("object status_changed Todo status=%d, want 202", code)
	}
	if len(captured) != 6 || captured[5].Metadata["issue_status"] != "Todo" {
		t.Fatalf("expected object status Todo captured, got len=%d", len(captured))
	}
}

func TestGitHubWebhookOwnerWildcardAllowlist(t *testing.T) {
	noop := func(context.Context, contracts.ChannelMessage) error { return nil }
	for _, bad := range []string{"*", "*/*", "example/pre*", "example/*suf", "../repo", "example/a/b"} {
		if _, err := gh.NewWebhookHandler(gh.WebhookConfig{
			Secret:       "whsec-test-123",
			AllowedRepos: []string{bad},
		}, noop); err == nil {
			t.Fatalf("expected NewWebhookHandler to reject invalid pattern %q", bad)
		}
	}

	var captured []contracts.ChannelMessage
	h, err := gh.NewWebhookHandler(gh.WebhookConfig{
		Secret:       "whsec-test-123",
		AllowedRepos: []string{"example/*"},
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		captured = append(captured, msg)
		return nil
	})
	if err != nil {
		t.Fatalf("NewWebhookHandler(owner/*) failed: %v", err)
	}

	send := func(body []byte) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(body))
		req.Header.Set("X-GitHub-Event", "issues")
		req.Header.Set("X-GitHub-Delivery", "d-wild")
		req.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	allowedBody := []byte(`{"action":"opened","repository":{"full_name":"Example/another-repo"},"sender":{"login":"example"},"issue":{"number":7,"title":"Test","body":"Body"}}`)
	if code := send(allowedBody); code != http.StatusAccepted || len(captured) != 1 {
		t.Fatalf("expected owner/* to accept Example/another-repo, code=%d captured=%d", code, len(captured))
	}
	otherOwnerBody := []byte(`{"action":"opened","repository":{"full_name":"other/another-repo"},"sender":{"login":"other"},"issue":{"number":8,"title":"Test","body":"Body"}}`)
	if code := send(otherOwnerBody); code != http.StatusForbidden || len(captured) != 1 {
		t.Fatalf("expected owner/* to reject other/another-repo, code=%d captured=%d", code, len(captured))
	}
}

func TestWebhookHandlerReleasePublishedAndDraftFiltering(t *testing.T) {
	var captured []contracts.ChannelMessage
	h, err := gh.NewWebhookHandler(gh.WebhookConfig{
		Secret:        "whsec-test-123",
		AllowedRepos:  []string{"example/*"},
		AllowedEvents: []string{"release"},
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		captured = append(captured, msg)
		return nil
	})
	if err != nil {
		t.Fatalf("NewWebhookHandler failed: %v", err)
	}

	send := func(body []byte) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/ingress/webhook/github", bytes.NewReader(body))
		req.Header.Set("X-GitHub-Event", "release")
		req.Header.Set("X-GitHub-Delivery", "d-rel")
		req.Header.Set("X-Hub-Signature-256", signBody("whsec-test-123", body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	draftBody := []byte(`{"action":"published","repository":{"full_name":"example/app"},"sender":{"login":"example"},"release":{"tag_name":"v0.1.0","name":"v0.1.0","draft":true,"prerelease":false,"author":{"login":"example"}}}`)
	if code := send(draftBody); code != http.StatusAccepted || len(captured) != 0 {
		t.Fatalf("expected draft release to be ignored, code=%d captured=%d", code, len(captured))
	}

	pubBody := []byte(`{"action":"published","repository":{"full_name":"example/app"},"sender":{"login":"example"},"release":{"tag_name":"v0.2.0","name":"Release 0.2.0","draft":false,"prerelease":false,"html_url":"https://github.com/example/app/releases/tag/v0.2.0","author":{"login":"example"}}}`)
	if code := send(pubBody); code != http.StatusAccepted || len(captured) != 1 {
		t.Fatalf("expected published release to be accepted, code=%d captured=%d", code, len(captured))
	}
	if captured[0].Metadata["tag_name"] != "v0.2.0" || captured[0].ConversationID != "github:example/app@v0.2.0" {
		t.Fatalf("unexpected normalized release metadata: %+v conv=%q", captured[0].Metadata, captured[0].ConversationID)
	}
}
