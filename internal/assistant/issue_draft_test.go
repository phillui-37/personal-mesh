package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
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
