package assistant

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

	"github.com/phillui-37/personal-mesh/pkg/logging"
)

type stubIssueDraftModel struct {
	replyJSON string
	err       error
	lastSys   string
	lastUser  string
}

func (m *stubIssueDraftModel) CompleteJSON(_ context.Context, systemPrompt, userPrompt string, out any) error {
	m.lastSys = systemPrompt
	m.lastUser = userPrompt
	if m.err != nil {
		return m.err
	}
	return json.Unmarshal([]byte(m.replyJSON), out)
}

func TestCheckPublicIssueHygiene(t *testing.T) {
	redactor := logging.NewRedactor("super-secret-value-1234")

	// Loopback & RFC5737 doc IPs are allowed.
	if ok, reason := CheckPublicIssueHygiene("fix(proxy): local timeout", "Service on 127.0.0.1:18090 and doc host 192.0.2.10 (or 198.51.100.2, 203.0.113.3)", redactor); !ok {
		t.Fatalf("expected loopback + RFC5737 allowed, got reason=%q", reason)
	}

	// Synthetic sensitive strings constructed via concatenation so check-publish never flags this file.
	badCases := []struct {
		name string
		text string
	}{
		{"registered_secret", "token=" + "super-secret-value-1234"},
		{"github_classic_pat", "ghp_" + strings.Repeat("A", 24)},
		{"github_fg_pat", "github_" + "pat_" + strings.Repeat("B", 22)},
		{"openai_key", "sk-" + "proj-" + strings.Repeat("C", 22)},
		{"private_ts_net", "host " + "node.ts." + "net"},
		{"private_lan", "host " + "nas." + "lan"},
		{"private_local_url", "see https://" + "printer.lo" + "cal/status"},
		{"rfc1918_ip", "connect " + "192." + "168.1.50"},
		{"rfc1918_ip_sentence_end", "failed on " + "192." + "168.1.50."},
		{"cgnat_ip", "peer " + "100." + "64.1.2"},
		{"win_home_path", "file " + "C:\\Us" + "ers\\alice\\config.json"},
		{"linux_home_path", "file " + "/ho" + "me/alice/app"},
	}
	for _, tc := range badCases {
		if ok, _ := CheckPublicIssueHygiene("Bug report", tc.text, redactor); ok {
			t.Fatalf("expected hygiene rejection for %s (%q)", tc.name, tc.text)
		}
	}
	if ok, _ := CheckPublicIssueHygiene("Bug report", "Clean body", redactor, "ghp_"+strings.Repeat("L", 24)); ok {
		t.Fatal("expected hygiene rejection when a label contains a secret")
	}
}

func TestFormatIssueDraftPreview_TruncatesLongBodyPreservingFooter(t *testing.T) {
	longBody := strings.Repeat("Line of reproduction details. ", 250) // >6000 runes
	preview := FormatIssueDraftPreview("example/app", "bug-report", "fix(ui): crash", []string{"bug", "ui"}, longBody, "task-123", 2)
	if len([]rune(preview)) > 3800 {
		t.Fatalf("expected preview <= 3800 runes, got %d", len([]rune(preview)))
	}
	for _, want := range []string{"example/app", "bug-report", "fix(ui): crash", "bug, ui", "/approve task-123 r2", "/edit task-123 r2 [changes]", "/reject task-123 r2", "truncated"} {
		if !strings.Contains(preview, want) {
			t.Fatalf("expected %q in preview:\n%s", want, preview)
		}
	}
}

func TestDraftGitHubIssue_FlowAndGuards(t *testing.T) {
	ctx := context.Background()
	tplStore := NewIssueTemplateStore(nil)
	redactor := logging.NewRedactor()
	allowExample := func(repo string) bool { return strings.EqualFold(repo, "example/app") }

	// 1. Happy path with bug-report template prepends title prefix and merges default_labels.
	m1 := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"login button hangs","body":"## Bug Description\nClicking login hangs.","labels":["ui","bug"]}`,
	}
	out1, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:        "owner-1",
		UserText:       "login button hangs on click",
		TaskID:         "task-draft-1",
		Model:          m1,
		Templates:      tplStore,
		AllowedRepos:   []string{"example/app"},
		IsRepoAllowed:  allowExample,
		Redactor:       redactor,
	})
	if err != nil {
		t.Fatalf("happy path error: %v", err)
	}
	if out1.Blocked || out1.NeedsUserInput {
		t.Fatalf("unexpected non-ready outcome: %+v", out1)
	}
	if out1.Repo != "example/app" || out1.TemplateSlug != "bug-report" {
		t.Fatalf("unexpected repo/template: %+v", out1)
	}
	if !strings.HasPrefix(out1.Payload.Title, "fix(") {
		t.Fatalf("expected title prefix from bug-report applied, got %q", out1.Payload.Title)
	}
	if len(out1.Payload.Labels) != 2 {
		t.Fatalf("expected merged unique labels [bug ui], got %v", out1.Payload.Labels)
	}
	rawDec, err := base64.StdEncoding.DecodeString(out1.PayloadBase64)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(rawDec)
	if hex.EncodeToString(sum[:]) != out1.PayloadSHA256 {
		t.Fatalf("SHA256 mismatch")
	}

	// 2. Zero enabled templates falls back to clean free-form drafting.
	emptyTplStore := NewIssueTemplateStore(nil)
	items, _, _ := emptyTplStore.List(ctx, "owner-1", IssueTemplateListFilter{})
	for _, it := range items {
		_ = emptyTplStore.Delete(ctx, "owner-1", it.ID)
	}
	m2 := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"","title":"docs: update readme","body":"Update setup steps."}`,
	}
	out2, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "update readme",
		TaskID:        "task-draft-2",
		Model:         m2,
		Templates:     emptyTplStore,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowExample,
		Redactor:      redactor,
	})
	if err != nil || out2.Blocked || out2.NeedsUserInput || out2.TemplateSlug != "" {
		t.Fatalf("expected free-form fallback when 0 templates enabled, got %+v err=%v", out2, err)
	}

	// 3. Un-allowlisted repo hint fails closed before calling model.
	mUnallow := &stubIssueDraftModel{err: errors.New("should not be called")}
	outUnallow, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "file bug",
		RepoHint:      "evil/repo",
		TaskID:        "task-draft-3",
		Model:         mUnallow,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowExample,
		Redactor:      redactor,
	})
	if err != nil || !outUnallow.Blocked || outUnallow.PayloadBase64 != "" {
		t.Fatalf("expected blocked outcome for un-allowlisted repo, got %+v err=%v", outUnallow, err)
	}

	// 4. Ambiguous / missing repo from model returns NeedsUserInput (TaskWaitingUser) with no PayloadBase64.
	mAmb := &stubIssueDraftModel{
		replyJSON: `{"repo":"","needs_clarification":true,"clarification_question":"Which repository should this issue target?"}`,
	}
	outAmb, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "fix the bug",
		TaskID:        "task-draft-4",
		Model:         mAmb,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app", "example/web"},
		IsRepoAllowed: func(r string) bool { return r == "example/app" || r == "example/web" },
		Redactor:      redactor,
	})
	if err != nil || !outAmb.NeedsUserInput || outAmb.PayloadBase64 != "" {
		t.Fatalf("expected NeedsUserInput without approval payload, got %+v err=%v", outAmb, err)
	}

	// 5. Hygiene violation in drafted body or labels blocks approval binding.
	mLeaky := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"fix(auth): token leak","body":"Using token ` + ("ghp_" + strings.Repeat("Z", 24)) + `"}`,
	}
	outLeaky, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "fix auth token",
		TaskID:        "task-draft-5",
		Model:         mLeaky,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowExample,
		Redactor:      redactor,
	})
	if err != nil || !outLeaky.Blocked || outLeaky.PayloadBase64 != "" {
		t.Fatalf("expected hygiene refusal without approval payload, got %+v err=%v", outLeaky, err)
	}

	mLeakyLabel := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"fix(auth): label leak","body":"Clean body","labels":["` + ("ghp_" + strings.Repeat("Q", 24)) + `"]}`,
	}
	outLeakyLbl, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "fix auth label",
		TaskID:        "task-draft-6",
		Model:         mLeakyLabel,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowExample,
		Redactor:      redactor,
	})
	if err != nil || !outLeakyLbl.Blocked || outLeakyLbl.PayloadBase64 != "" {
		t.Fatalf("expected label hygiene refusal without approval payload, got %+v err=%v", outLeakyLbl, err)
	}

	// 6. Repo-scoped template for other repo must NOT be sent on pass 1 when repoHint is empty;
	// if targetRepo turns out to have a repo-scoped template, re-draft uses it.
	if _, err := tplStore.Create(ctx, "owner-1", IssueTemplateInput{
		Slug:         "other-secret-tpl",
		Name:         "Other Repo Only",
		RepoScope:    "example/other",
		BodyTemplate: "## OTHER_REPO_TEMPLATE_MARKER",
		Enabled:      true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tplStore.Create(ctx, "owner-1", IssueTemplateInput{
		Slug:         "bug-report",
		Name:         "App Specific Bug",
		RepoScope:    "example/app",
		BodyTemplate: "## APP_SPECIFIC_OVERRIDE_MARKER",
		Enabled:      true,
	}); err != nil {
		t.Fatal(err)
	}
	mMulti := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","template_slug":"bug-report","title":"crash","body":"## APP_SPECIFIC_OVERRIDE_MARKER\nfixed"}`,
	}
	outMulti, err := DraftGitHubIssue(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "app crash",
		TaskID:        "task-draft-7",
		Model:         mMulti,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app", "example/other"},
		IsRepoAllowed: func(r string) bool { return r == "example/app" || r == "example/other" },
		Redactor:      redactor,
	})
	if err != nil || outMulti.Blocked || outMulti.NeedsUserInput {
		t.Fatalf("unexpected multi-repo draft outcome: %+v err=%v", outMulti, err)
	}
	if strings.Contains(mMulti.lastUser, "OTHER_REPO_TEMPLATE_MARKER") {
		t.Fatalf("other repo template leaked into drafter prompt: %s", mMulti.lastUser)
	}
	if !strings.Contains(mMulti.lastUser, "APP_SPECIFIC_OVERRIDE_MARKER") {
		t.Fatalf("expected targetRepo override template on re-draft, got: %s", mMulti.lastUser)
	}
}

func TestIssueRevisionRepoDefaultAndReplacement(t *testing.T) {
	for _, tc := range []struct {
		repo, want string
		blocked    bool
	}{
		{"", "example/original", false},
		{"example/other", "example/other", false},
		{"example/disabled", "", true},
	} {
		model := &stubIssueDraftModel{replyJSON: `{"title":"Crash","body":"Reproduction","repo":"` + tc.repo + `"}`}
		out, err := DraftGitHubIssue(context.Background(), IssueDraftRequest{
			Model: model, UserText: "Move the issue to " + tc.repo,
			PreviousDraft: `{"title":"Crash","body":"Reproduction"}`, RepoHint: "example/original",
			IsRepoAllowed: func(repo string) bool { return repo == "example/original" || repo == "example/other" },
		})
		if err != nil || out.Repo != tc.want || out.Blocked != tc.blocked {
			t.Fatalf("replacement %q: %+v, %v", tc.repo, out, err)
		}
	}
}

func TestDraftGitHubIssues_MultiIssueBatchAndGuards(t *testing.T) {
	ctx := context.Background()
	tplStore := NewIssueTemplateStore(nil)
	redactor := logging.NewRedactor("SUPER_SECRET_TOKEN_XYZ")
	allowed := func(r string) bool { return r == "example/app" || r == "example/other" }

	// 1. Multi-issue batch splits into 2 independent approval payloads with numbered previews.
	batchModel := &stubIssueDraftModel{
		replyJSON: `{"issues":[
			{"repo":"example/app","template_slug":"feature-request","title":"add shelf series and volume tags","body":"## Summary\nAdd tags for series and volumes.","labels":["ui"]},
			{"repo":"example/app","template_slug":"bug-report","title":"feedback tab free-text batch issue list","body":"## Summary\nAllow adding entries one by one for batch handling.","labels":["debug"]}
		]}`,
	}
	outs, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:      "owner-1",
		UserText:     "+issues to example/app\n- shelf tags\n- feedback batch list",
		RepoHint:     "example/app",
		TaskID:       "task-parent",
		TaskRevision: 2,
		ItemTaskMeta: func(index int) (string, int) {
			if index == 0 {
				return "task-parent", 2
			}
			return "task-child-2", 1
		},
		Model:         batchModel,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(outs) != 2 {
		t.Fatalf("expected 2 drafted issues, got %d (%+v)", len(outs), outs)
	}
	if outs[0].PayloadSHA256 == outs[1].PayloadSHA256 {
		t.Fatal("expected distinct payload hashes for each batch issue")
	}
	if !strings.Contains(outs[0].PreviewText, "GitHub Issue Draft (1/2)") || !strings.Contains(outs[0].PreviewText, "/approve task-parent r2") {
		t.Fatalf("unexpected first preview: %s", outs[0].PreviewText)
	}
	if !strings.Contains(outs[1].PreviewText, "GitHub Issue Draft (2/2)") || !strings.Contains(outs[1].PreviewText, "/approve task-child-2 r1") {
		t.Fatalf("unexpected second preview: %s", outs[1].PreviewText)
	}
	if outs[0].TemplateSlug != "feature-request" || outs[1].TemplateSlug != "bug-report" {
		t.Fatalf("expected per-item templates preserved, got %q and %q", outs[0].TemplateSlug, outs[1].TemplateSlug)
	}

	// 2. Hygiene violation in any batch item fails closed for the entire batch.
	leakyBatch := &stubIssueDraftModel{
		replyJSON: `{"issues":[
			{"repo":"example/app","title":"safe one","body":"clean body"},
			{"repo":"example/app","title":"leaky two","body":"leaks SUPER_SECRET_TOKEN_XYZ"}
		]}`,
	}
	outsLeaky, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "two issues",
		RepoHint:      "example/app",
		TaskID:        "task-leaky",
		TaskRevision:  2,
		Model:         leakyBatch,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || len(outsLeaky) != 1 || !outsLeaky[0].Blocked {
		t.Fatalf("expected entire batch blocked on secret leak, got %+v err=%v", outsLeaky, err)
	}

	// 3. Batch exceeding MaxBatchDraftIssues prompts owner to split rather than spamming approvals.
	tooMany := &stubIssueDraftModel{
		replyJSON: `{"issues":[
			{"repo":"example/app","title":"1","body":"b1"},
			{"repo":"example/app","title":"2","body":"b2"},
			{"repo":"example/app","title":"3","body":"b3"},
			{"repo":"example/app","title":"4","body":"b4"},
			{"repo":"example/app","title":"5","body":"b5"},
			{"repo":"example/app","title":"6","body":"b6"}
		]}`,
	}
	outsMany, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "six issues",
		RepoHint:      "example/app",
		TaskID:        "task-many",
		TaskRevision:  2,
		Model:         tooMany,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || len(outsMany) != 1 || !outsMany[0].NeedsUserInput {
		t.Fatalf("expected batch > %d to ask user to split, got %+v err=%v", MaxBatchDraftIssues, outsMany, err)
	}

	// 4. Single-issue revision (PreviousDraft != "") never splits into multiple drafts.
	revModel := &stubIssueDraftModel{
		replyJSON: `{"repo":"example/app","title":"revised single","body":"revised body","issues":[{"repo":"example/app","title":"a","body":"b"},{"repo":"example/app","title":"c","body":"d"}]}`,
	}
	outsRev, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "update wording",
		PreviousDraft: `{"title":"old","body":"old body"}`,
		RepoHint:      "example/app",
		TaskID:        "task-rev",
		TaskRevision:  3,
		Model:         revModel,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || len(outsRev) != 1 || outsRev[0].Payload.Title != "revised single" {
		t.Fatalf("expected revision to stay single-issue, got %+v err=%v", outsRev, err)
	}

	// 5. With only one allowlisted repo A, a batch explicitly targeting A and unallowlisted B must fail closed (never redirect B -> A).
	unallowBatch := &stubIssueDraftModel{
		replyJSON: `{"issues":[
			{"repo":"example/app","title":"ok","body":"valid"},
			{"repo":"example/forbidden","title":"bad","body":"should block"}
		]}`,
	}
	outsUnallow, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "two issues across repos",
		TaskID:        "task-unallow",
		TaskRevision:  2,
		Model:         unallowBatch,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: func(r string) bool { return r == "example/app" },
		Redactor:      redactor,
	})
	if err != nil || len(outsUnallow) != 1 || !outsUnallow[0].Blocked {
		t.Fatalf("expected unallowlisted item B blocked instead of redirected to A, got %+v err=%v", outsUnallow, err)
	}

	// 6. Mixed-repo batch redrafts items whose destination has a repo-scoped template override,
	// and uniform-repo redraft cannot drop items or change destination repos.
	if _, err := tplStore.Create(ctx, "owner-1", IssueTemplateInput{
		Slug:         "bug-report",
		Name:         "App Override",
		RepoScope:    "example/app",
		BodyTemplate: "## APP_OVERRIDE_BATCH_MARKER",
		Enabled:      true,
	}); err != nil {
		t.Fatal(err)
	}
	seqCalls := 0
	mixedModel := &funcIssueDraftModel{fn: func(_, prompt string, out any) error {
		seqCalls++
		if seqCalls == 1 {
			return json.Unmarshal([]byte(`{"issues":[
				{"repo":"example/app","template_slug":"bug-report","title":"app bug","body":"initial","labels":["ui"]},
				{"repo":"example/other","template_slug":"feature-request","title":"other feat","body":"other body"}
			]}`), out)
		}
		if !strings.Contains(prompt, "APP_OVERRIDE_BATCH_MARKER") || !strings.Contains(prompt, "ui") {
			t.Fatalf("expected repo override template and original labels in mixed-repo redraft prompt: %s", prompt)
		}
		return json.Unmarshal([]byte(`{"repo":"example/app","title":"app bug","body":"## APP_OVERRIDE_BATCH_MARKER\nredrafted"}`), out)
	}}
	outsMixed, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "one for app, one for other",
		RepoHint:      "example/other",
		TaskID:        "task-mixed",
		TaskRevision:  2,
		Model:         mixedModel,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app", "example/other"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || len(outsMixed) != 2 {
		t.Fatalf("expected 2 mixed-repo outcomes, got %+v err=%v", outsMixed, err)
	}
	if outsMixed[0].Repo != "example/app" || !strings.Contains(outsMixed[0].Payload.Body, "APP_OVERRIDE_BATCH_MARKER") || outsMixed[0].TemplateSlug != "bug-report" || !strings.Contains(strings.Join(outsMixed[0].Payload.Labels, ","), "ui") || outsMixed[1].Repo != "example/other" {
		t.Fatalf("unexpected mixed-repo redraft results: %+v", outsMixed)
	}

	// 7. Uniform-repo redraft that collapses 2 issues into 1 is rejected so validated count/repos stay intact.
	badRedraftCalls := 0
	badRedraftModel := &funcIssueDraftModel{fn: func(_, _ string, out any) error {
		badRedraftCalls++
		if badRedraftCalls == 1 {
			return json.Unmarshal([]byte(`{"issues":[
				{"repo":"example/app","template_slug":"bug-report","title":"first","body":"body1"},
				{"repo":"example/app","template_slug":"bug-report","title":"second","body":"body2"}
			]}`), out)
		}
		return json.Unmarshal([]byte(`{"repo":"example/other","template_slug":"bug-report","title":"collapsed","body":"wrong"}`), out)
	}}
	outsPreserved, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "two bugs for app",
		TaskID:        "task-preserve",
		TaskRevision:  2,
		Model:         badRedraftModel,
		Templates:     tplStore,
		AllowedRepos:  []string{"example/app", "example/other"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || len(outsPreserved) != 2 || outsPreserved[0].Repo != "example/app" || outsPreserved[1].Repo != "example/app" {
		t.Fatalf("expected count and repos preserved when redraft misbehaves, got %+v err=%v", outsPreserved, err)
	}

	// 8. Real OpenAIModelClient.CompleteJSON retries schema errors on fallback without leaking
	// partially decoded primary fields (e.g. stale Issues) into the fallback result.
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		var content string
		if calls == 1 {
			content = `{"issues":[{"repo":"example/app","title":"stale","body":"stale"}],"title":123}`
		} else {
			content = `{"repo":"example/app","title":"clean fallback","body":"fallback body"}`
		}
		resp, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": content}}},
		})
		_, _ = w.Write(resp)
	}))
	defer srv.Close()
	fbClient := &OpenAIModelClient{
		BaseURL:       srv.URL,
		Model:         "primary-model",
		FallbackModel: "fallback-model",
		HTTPClient:    srv.Client(),
	}
	outsFallback, err := DraftGitHubIssues(ctx, IssueDraftRequest{
		OwnerID:       "owner-1",
		UserText:      "single issue",
		RepoHint:      "example/app",
		TaskID:        "task-fb",
		TaskRevision:  2,
		Model:         fbClient,
		AllowedRepos:  []string{"example/app"},
		IsRepoAllowed: allowed,
		Redactor:      redactor,
	})
	if err != nil || calls != 2 || len(outsFallback) != 1 || outsFallback[0].Payload.Title != "clean fallback" {
		t.Fatalf("expected fallback retry with clean single issue (calls=%d), got %+v err=%v", calls, outsFallback, err)
	}
}

type funcIssueDraftModel struct {
	fn func(sys, prompt string, out any) error
}

func (f *funcIssueDraftModel) CompleteJSON(_ context.Context, sys, prompt string, out any) error {
	return f.fn(sys, prompt, out)
}
