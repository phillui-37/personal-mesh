package assistant

import (
	"context"
	"encoding/json"
	"errors"
	mrand "math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type stubGuardReviewer struct {
	votes map[string]IssueGuardVote
	errs  map[string]error
}

func (s stubGuardReviewer) ReviewIssue(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
	if err, ok := s.errs[model]; ok {
		return IssueGuardVote{Model: model}, err
	}
	if v, ok := s.votes[model]; ok {
		v.Model = model
		return v, nil
	}
	return IssueGuardVote{Model: model, Decision: ScreenAllow, Category: "ok", Reason: "looks good"}, nil
}

func TestSelectRandomCrossFamilyPairPrefersDistinctFamilies(t *testing.T) {
	pool := []string{
		"codex/gpt-6.2-astra",
		"codex/gpt-6.2-sol",
		"opencode-go/qwen4-max",
		"kimi-code/k3.1-pro",
		"zcode/GLM-5.4",
	}
	rng := mrand.New(mrand.NewSource(42))
	for i := 0; i < 20; i++ {
		pair := SelectRandomCrossFamilyPair(pool, rng)
		if len(pair) != 2 {
			t.Fatalf("expected 2 models, got %v", pair)
		}
		if pair[0] == pair[1] {
			t.Fatalf("expected 2 distinct models, got %v", pair)
		}
		if ModelFamily(pair[0]) == ModelFamily(pair[1]) {
			t.Fatalf("expected distinct model families, got %v (%s == %s)", pair, ModelFamily(pair[0]), ModelFamily(pair[1]))
		}
	}
}

func TestRunMultiModelIssueGuardQuorumAndFailClosed(t *testing.T) {
	ctx := context.Background()
	ownerIssue := IssueScreeningInput{
		Repo:   "example/personal-mesh",
		Number: 44,
		Author: "example",
		Sender: "example",
		Title:  "feat(storage): add SQLite WAL checkpoint helper",
		Body:   "Add bounded periodic WAL checkpoint helper with unit tests.",
	}
	models := []string{"codex/gpt-6.2-astra", "kimi-code/k3.1-pro"}

	// 1. Both models allow -> ScreenAllow with both models recorded.
	resAllow := RunMultiModelIssueGuard(ctx, ownerIssue, models, stubGuardReviewer{
		votes: map[string]IssueGuardVote{
			"codex/gpt-6.2-astra": {Decision: ScreenAllow, Category: "ok", Reason: "safe feature"},
			"kimi-code/k3.1-pro":  {Decision: ScreenAllow, Category: "ok", Reason: "clear scope"},
		},
	}, mrand.New(mrand.NewSource(1)))
	if resAllow.Decision != ScreenAllow || !strings.Contains(resAllow.Reason, "codex/gpt-6.2-astra") || !strings.Contains(resAllow.Reason, "kimi-code/k3.1-pro") {
		t.Fatalf("expected unanimous allow, got %+v", resAllow)
	}

	// 2. Both models reject -> ScreenReject.
	resReject := RunMultiModelIssueGuard(ctx, ownerIssue, models, stubGuardReviewer{
		votes: map[string]IssueGuardVote{
			"codex/gpt-6.2-astra": {Decision: ScreenReject, Category: "nonsense", Reason: "spam"},
			"kimi-code/k3.1-pro":  {Decision: ScreenReject, Category: "nonsense", Reason: "nonsense"},
		},
	}, mrand.New(mrand.NewSource(1)))
	if resReject.Decision != ScreenReject {
		t.Fatalf("expected unanimous reject, got %+v", resReject)
	}

	// 3. Disagreement (allow vs reject) -> fail-closed ScreenReview.
	resSplit := RunMultiModelIssueGuard(ctx, ownerIssue, models, stubGuardReviewer{
		votes: map[string]IssueGuardVote{
			"codex/gpt-6.2-astra": {Decision: ScreenAllow, Category: "ok", Reason: "fine"},
			"kimi-code/k3.1-pro":  {Decision: ScreenReject, Category: "duplicate", Reason: "duplicate"},
		},
	}, mrand.New(mrand.NewSource(1)))
	if resSplit.Decision != ScreenReview {
		t.Fatalf("expected fail-closed review on disagreement, got %+v", resSplit)
	}

	// 4. One model errors -> fail-closed ScreenReview.
	resErr := RunMultiModelIssueGuard(ctx, ownerIssue, models, stubGuardReviewer{
		votes: map[string]IssueGuardVote{
			"codex/gpt-6.2-astra": {Decision: ScreenAllow, Category: "ok", Reason: "fine"},
		},
		errs: map[string]error{
			"kimi-code/k3.1-pro": errors.New("upstream 503"),
		},
	}, mrand.New(mrand.NewSource(1)))
	if resErr.Decision != ScreenReview || resErr.Category != "guard_error" {
		t.Fatalf("expected fail-closed review/guard_error on model failure, got %+v", resErr)
	}
}

func TestOpenAIIssueGuardReviewerHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"review\",\"category\":\"duplicate\",\"reason\":\"overlaps open task\"}"}}]}`))
	}))
	defer srv.Close()

	rev := NewOpenAIIssueGuardReviewer(srv.URL, "tok")
	vote, err := rev.ReviewIssue(context.Background(), "kimi-code/k3.1-pro", IssueScreeningInput{
		Repo:   "example/personal-mesh",
		Number: 55,
		Author: "example",
		Title:  "Duplicate feature",
		Body:   "Same as existing task",
	})
	if err != nil {
		t.Fatalf("ReviewIssue error: %v", err)
	}
	if vote.Decision != ScreenReview || vote.Category != "duplicate" {
		t.Fatalf("unexpected vote: %+v", vote)
	}
}

func TestRunMultiModelIssueGuard429Fallback(t *testing.T) {
	ctx := context.Background()
	ownerIssue := IssueScreeningInput{
		Repo:   "example/personal-mesh",
		Number: 49,
		Author: "example",
		Sender: "example",
		Title:  "feat(cockpit): bulk dismiss and acknowledge controls",
		Body:   "Add bulk dismissal and acknowledgment controls for specified items.",
	}

	// 1. One model returns HTTP 429 -> falls back to another cross-family model (preferring a different provider prefix) and reaches unanimous allow.
	pool := []string{
		"opencode-go/minimax-m4",
		"opencode-go/qwen4-max",
		"kimi-code/k3.1-pro",
		"codex/gpt-6.2-astra",
	}
	var callsMu sync.Mutex
	var calls []string
	rev := reviewerFunc(func(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
		callsMu.Lock()
		calls = append(calls, model)
		callsMu.Unlock()
		if model == "opencode-go/minimax-m4" {
			return IssueGuardVote{Model: model}, errors.New("HTTP 429 from guard model opencode-go/minimax-m4")
		}
		return IssueGuardVote{Model: model, Decision: ScreenAllow, Category: "ok", Reason: "safe scoped UI request"}, nil
	})
	// Find a deterministic seed where the initial pair includes opencode-go/minimax-m4.
	var seed int64
	for s := int64(1); s < 1000; s++ {
		pair := SelectRandomCrossFamilyPair(pool, mrand.New(mrand.NewSource(s)))
		if pair[0] == "opencode-go/minimax-m4" || pair[1] == "opencode-go/minimax-m4" {
			seed = s
			break
		}
	}
	if seed == 0 {
		t.Fatal("failed to find seed picking opencode-go/minimax-m4")
	}
	res := RunMultiModelIssueGuard(ctx, ownerIssue, pool, rev, mrand.New(mrand.NewSource(seed)))
	if res.Decision != ScreenAllow {
		t.Fatalf("expected ScreenAllow after 429 fallback, got %+v (calls=%v)", res, calls)
	}
	if strings.Contains(res.Reason, "opencode-go/minimax-m4") {
		t.Fatalf("expected rate-limited model to be replaced in final votes, got %q", res.Reason)
	}
	if len(calls) < 3 {
		t.Fatalf("expected fallback call after 429, got calls=%v", calls)
	}

	// 2. Both initial models return HTTP 429 -> both slots fall back to two distinct remaining families.
	initialPair := SelectRandomCrossFamilyPair(pool, mrand.New(mrand.NewSource(seed)))
	rateLimitedSet := map[string]bool{
		initialPair[0]: true,
		initialPair[1]: true,
	}
	resBoth := RunMultiModelIssueGuard(ctx, ownerIssue, pool, reviewerFunc(func(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
		if rateLimitedSet[model] {
			return IssueGuardVote{Model: model}, errors.New("HTTP 429 from guard model " + model)
		}
		return IssueGuardVote{Model: model, Decision: ScreenAllow, Category: "ok", Reason: "looks good"}, nil
	}), mrand.New(mrand.NewSource(seed)))
	if resBoth.Decision != ScreenAllow {
		t.Fatalf("expected ScreenAllow when both initial models 429 and 2 distinct families remain, got %+v", resBoth)
	}

	// 3. Cannot break cross-family invariant: pool [A1, B1, B2] where A1 returns 429 must fail closed instead of using (B1, B2).
	twoFamilyPool := []string{"codex/gpt-6.2-astra", "kimi-code/k3.1-pro", "kimi-code/k3.1-fast"}
	resNoCross := RunMultiModelIssueGuard(ctx, ownerIssue, twoFamilyPool, stubGuardReviewer{
		errs: map[string]error{
			"codex/gpt-6.2-astra": errors.New("HTTP 429 from guard model codex/gpt-6.2-astra"),
		},
	}, mrand.New(mrand.NewSource(1)))
	if resNoCross.Decision != ScreenReview || resNoCross.Category != "guard_error" {
		t.Fatalf("expected fail-closed review/guard_error when no distinct-family fallback exists, got %+v", resNoCross)
	}

	// 4. All eligible models return HTTP 429 -> fail closed with guard_error.
	resAll429 := RunMultiModelIssueGuard(ctx, ownerIssue, pool, reviewerFunc(func(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
		return IssueGuardVote{Model: model}, errors.New("HTTP 429 from guard model " + model)
	}), mrand.New(mrand.NewSource(seed)))
	if resAll429.Decision != ScreenReview || resAll429.Category != "guard_error" {
		t.Fatalf("expected fail-closed review/guard_error when all models 429, got %+v", resAll429)
	}

	// 5. Unavailable HTTP statuses (404/502/503/504) also fall back to another distinct-family model.
	for _, status := range []int{http.StatusNotFound, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		var callsAvailMu sync.Mutex
		var callsAvail []string
		resAvail := RunMultiModelIssueGuard(ctx, ownerIssue, pool, reviewerFunc(func(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
			callsAvailMu.Lock()
			callsAvail = append(callsAvail, model)
			callsAvailMu.Unlock()
			if model == initialPair[0] {
				return IssueGuardVote{Model: model}, &GuardModelHTTPError{StatusCode: status, Model: model}
			}
			return IssueGuardVote{Model: model, Decision: ScreenAllow, Category: "ok", Reason: "ok"}, nil
		}), mrand.New(mrand.NewSource(seed)))
		if resAvail.Decision != ScreenAllow {
			t.Fatalf("expected ScreenAllow after HTTP %d fallback, got %+v (calls=%v)", status, resAvail, callsAvail)
		}
		if len(callsAvail) < 3 {
			t.Fatalf("expected fallback call on HTTP %d, got calls=%v", status, callsAvail)
		}
	}

	// 6. Non-availability HTTP errors (e.g. HTTP 401/500) must NOT fall back to another model; fail closed immediately.
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		var callsFatalMu sync.Mutex
		var callsFatal []string
		resFatal := RunMultiModelIssueGuard(ctx, ownerIssue, pool, reviewerFunc(func(_ context.Context, model string, _ IssueScreeningInput) (IssueGuardVote, error) {
			callsFatalMu.Lock()
			callsFatal = append(callsFatal, model)
			callsFatalMu.Unlock()
			if model == initialPair[0] {
				return IssueGuardVote{Model: model}, &GuardModelHTTPError{StatusCode: status, Model: model}
			}
			return IssueGuardVote{Model: model, Decision: ScreenAllow, Category: "ok", Reason: "ok"}, nil
		}), mrand.New(mrand.NewSource(seed)))
		if resFatal.Decision != ScreenReview || resFatal.Category != "guard_error" {
			t.Fatalf("expected fail-closed on HTTP %d, got %+v", status, resFatal)
		}
		if len(callsFatal) != 2 {
			t.Fatalf("expected no fallback on HTTP %d (only 2 calls), got %v", status, callsFatal)
		}
	}
}

func TestOpenAIIssueGuardReviewerHTTP404Fallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model == "opencode-go/claude-haiku-5-5" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"unknown model"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"allow\",\"category\":\"ok\",\"reason\":\"clear feature request\"}"}}]}`))
	}))
	defer srv.Close()

	pool := []string{"opencode-go/claude-haiku-5-5", "zcode/GLM-5.3-Flash", "codex/gpt-6-luna"}
	var seed int64
	for s := int64(1); s < 1000; s++ {
		pair := SelectRandomCrossFamilyPair(pool, mrand.New(mrand.NewSource(s)))
		if pair[0] == "opencode-go/claude-haiku-5-5" || pair[1] == "opencode-go/claude-haiku-5-5" {
			seed = s
			break
		}
	}
	if seed == 0 {
		t.Fatal("failed to find seed picking opencode-go/claude-haiku-5-5")
	}
	rev := NewOpenAIIssueGuardReviewer(srv.URL, "tok")
	res := RunMultiModelIssueGuard(context.Background(), IssueScreeningInput{
		Repo:   "example/personal-mesh",
		Number: 132,
		Author: "example",
		Sender: "example",
		Title:  "feat(core): add log inspection",
		Body:   "Expose bounded log inspection for allowlisted services.",
	}, pool, rev, mrand.New(mrand.NewSource(seed)))
	if res.Decision != ScreenAllow {
		t.Fatalf("expected ScreenAllow after HTTP 404 fallback, got %+v", res)
	}
	if !strings.Contains(res.Reason, "zcode/GLM-5.3-Flash") || !strings.Contains(res.Reason, "codex/gpt-6-luna") {
		t.Fatalf("expected both healthy cross-family models in summary, got %q", res.Reason)
	}
}

func TestOpenAIIssueGuardReviewerHTTP429Fallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model == "opencode-go/minimax-m4" {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"allow\",\"category\":\"ok\",\"reason\":\"clear feature request\"}"}}]}`))
	}))
	defer srv.Close()

	pool := []string{"opencode-go/minimax-m4", "kimi-code/k3.1-pro", "codex/gpt-6.2-astra"}
	var seed int64
	for s := int64(1); s < 1000; s++ {
		pair := SelectRandomCrossFamilyPair(pool, mrand.New(mrand.NewSource(s)))
		if pair[0] == "opencode-go/minimax-m4" || pair[1] == "opencode-go/minimax-m4" {
			seed = s
			break
		}
	}
	rev := NewOpenAIIssueGuardReviewer(srv.URL, "tok")
	res := RunMultiModelIssueGuard(context.Background(), IssueScreeningInput{
		Repo:   "example/personal-mesh",
		Number: 49,
		Author: "example",
		Sender: "example",
		Title:  "Add bulk dismiss controls",
		Body:   "Add bulk dismissal and acknowledgment controls in cockpit.",
	}, pool, rev, mrand.New(mrand.NewSource(seed)))
	if res.Decision != ScreenAllow {
		t.Fatalf("expected ScreenAllow after HTTP 429 fallback, got %+v", res)
	}
	if !strings.Contains(res.Reason, "kimi-code/k3.1-pro") || !strings.Contains(res.Reason, "codex/gpt-6.2-astra") {
		t.Fatalf("expected both healthy cross-family models in summary, got %q", res.Reason)
	}
}

type reviewerFunc func(ctx context.Context, model string, in IssueScreeningInput) (IssueGuardVote, error)

func (f reviewerFunc) ReviewIssue(ctx context.Context, model string, in IssueScreeningInput) (IssueGuardVote, error) {
	return f(ctx, model, in)
}
