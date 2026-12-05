package assistant

import (
	"context"
	"encoding/json"
	"errors"
	mrand "math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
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
