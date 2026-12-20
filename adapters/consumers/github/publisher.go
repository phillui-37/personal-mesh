package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// ConsumerName is the outbox consumer name for transactional approved GitHub actions.
const ConsumerName = "consumer.github"

var (
	validRepoSlugRe  = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
	validOwnerWildRe = regexp.MustCompile(`^[A-Za-z0-9._-]+/\*$`)
)

// PublisherConfig configures the fail-closed, approval-bound GitHub REST action publisher.
type PublisherConfig struct {
	CurrentToken   func() string
	CurrentAccount func() string
	RepoOverride   func(string) (bool, bool)
	NowFn          func() time.Time
	APIBase        string
	Token          string
	AllowedRepos   []string
	HTTPClient     *http.Client
}

// CreateIssuePayload defines the canonical approved payload for creating a GitHub issue.
type CreateIssuePayload struct {
	Title  string   `json:"title"`
	Body   string   `json:"body"`
	Labels []string `json:"labels,omitempty"`
}

// ApprovedActionRequest carries an owner-approved action and its cryptographic ApprovalBinding.
type ApprovedActionRequest struct {
	Repo    string
	Action  string
	TaskID  string
	Payload json.RawMessage
	Binding contracts.ApprovalBinding
}

// PublishResult summarizes a completed deterministic GitHub API write action.
type PublishResult struct {
	Repo       string `json:"repo"`
	Action     string `json:"action"`
	HTTPStatus int    `json:"http_status"`
	Summary    string `json:"summary"`
}

// Publisher executes strictly owner-approved, cryptographically bound GitHub write actions.
type Publisher struct {
	currentToken   func() string
	currentAccount func() string
	repoOverride   func(string) (bool, bool)
	nowFn          func() time.Time
	apiBase        string
	token          string
	allowedRepos   map[string]bool
	allowedOwners  map[string]bool
	client         *http.Client
}

// NewPublisher validates cfg fail-closed (requiring Token and non-empty AllowedRepos).
// AllowedRepos entries accept exact "owner/repo" slugs or owner-scoped "owner/*" wildcards;
// bare "*" or multi-wildcard patterns are rejected fail-closed.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	tok := strings.TrimSpace(cfg.Token)
	if tok == "" && cfg.CurrentToken == nil {
		return nil, errors.New("github publisher token is required (fail-closed)")
	}
	allowed := make(map[string]bool, len(cfg.AllowedRepos))
	owners := make(map[string]bool)
	for _, r := range cfg.AllowedRepos {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			continue
		}
		if strings.Contains(trimmed, "..") {
			return nil, fmt.Errorf("invalid allowed_repo slug %q", trimmed)
		}
		if validOwnerWildRe.MatchString(trimmed) {
			owner, _, _ := strings.Cut(strings.ToLower(trimmed), "/")
			owners[owner] = true
			continue
		}
		if !validRepoSlugRe.MatchString(trimmed) {
			return nil, fmt.Errorf("invalid allowed_repo slug %q", trimmed)
		}
		allowed[strings.ToLower(trimmed)] = true
	}
	if len(allowed) == 0 && len(owners) == 0 && cfg.RepoOverride == nil {
		return nil, errors.New("github publisher requires at least one allowed_repo (fail-closed)")
	}
	base := strings.TrimRight(strings.TrimSpace(cfg.APIBase), "/")
	if base == "" {
		base = "https://api.github.com"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Publisher{
		apiBase:        base,
		currentToken:   cfg.CurrentToken,
		currentAccount: cfg.CurrentAccount,
		repoOverride:   cfg.RepoOverride,
		nowFn:          nowFn,
		token:          tok,
		allowedRepos:   allowed,
		allowedOwners:  owners,
		client:         client,
	}, nil
}

// IsRepoAllowed reports whether repo passes the publisher's repository allowlist.
func (p *Publisher) IsRepoAllowed(repo string) bool {
	return p.isRepoAllowed(strings.TrimSpace(repo))
}

func (p *Publisher) isRepoAllowed(repo string) bool {
	if !validRepoSlugRe.MatchString(repo) || strings.Contains(repo, "..") {
		return false
	}
	norm := strings.ToLower(repo)
	if p.repoOverride != nil {
		if allow, ok := p.repoOverride(norm); ok {
			return allow
		}
	}
	if p.allowedRepos[norm] {
		return true
	}
	owner, _, ok := strings.Cut(norm, "/")
	return ok && p.allowedOwners[owner]
}

const (
	defaultGitHubAPIVersion     = "2022-11-28"
	issueStatusGitHubAPIVersion = "2026-03-10"
)

var allowedIssueStatuses = map[string]string{
	"backlog":     "Backlog",
	"todo":        "Todo",
	"in progress": "In progress",
	"in review":   "In review",
	"done":        "Done",
	"not planned": "Not planned",
	"duplicate":   "Duplicate",
}

// NormalizeIssueStatus validates and canonicalizes a GitHub native Issue Planning Status display name.
func NormalizeIssueStatus(raw string) (string, bool) {
	canon, ok := allowedIssueStatuses[strings.ToLower(strings.TrimSpace(raw))]
	return canon, ok
}

// UpdateIssueStatus updates GitHub's native Issue Planning Status via PATCH /repos/{repo}/issues/{number}.
// If the repository does not have planning statuses enabled (HTTP 422), it degrades gracefully without failing.
func (p *Publisher) UpdateIssueStatus(ctx context.Context, repo string, issueNumber int, status string) (PublishResult, error) {
	repo = strings.TrimSpace(repo)
	if !p.isRepoAllowed(repo) {
		return PublishResult{}, fmt.Errorf("repository %q is not allowlisted for GitHub publisher", repo)
	}
	if issueNumber <= 0 {
		return PublishResult{}, errors.New("update_issue_status requires positive issue_number")
	}
	canon, ok := NormalizeIssueStatus(status)
	if !ok {
		return PublishResult{}, fmt.Errorf("unsupported GitHub issue status %q", status)
	}
	code, err := p.doJSONWithVersion(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/%d", repo, issueNumber), issueStatusGitHubAPIVersion, map[string]any{
		"status": canon,
	})
	if err != nil {
		if code == http.StatusUnprocessableEntity {
			return PublishResult{
				Repo:       repo,
				Action:     "update_issue_status",
				HTTPStatus: code,
				Summary:    fmt.Sprintf("GitHub issue planning status unavailable on %s#%d (gracefully skipped)", repo, issueNumber),
			}, nil
		}
		return PublishResult{}, err
	}
	return PublishResult{
		Repo:       repo,
		Action:     "update_issue_status",
		HTTPStatus: code,
		Summary:    fmt.Sprintf("Updated %s#%d status to %s", repo, issueNumber, canon),
	}, nil
}

func (p *Publisher) activeAccount() string {
	if p.currentAccount != nil {
		return strings.TrimSpace(p.currentAccount())
	}
	return ""
}

func (p *Publisher) now() time.Time {
	if p.nowFn != nil {
		return p.nowFn().UTC()
	}
	return time.Now().UTC()
}

// ExecuteApproved revalidates repository allowlist, binding equality, expiry, account, and SHA-256 payload digest
// before executing a deterministic GitHub REST mutation.
func (p *Publisher) ExecuteApproved(ctx context.Context, req ApprovedActionRequest) (PublishResult, error) {
	now := p.now()
	if req.Binding.ExpiresAt != nil && !req.Binding.ExpiresAt.IsZero() && now.After(req.Binding.ExpiresAt.UTC()) {
		return PublishResult{}, fmt.Errorf("approval_binding expired at %s", req.Binding.ExpiresAt.UTC().Format(time.RFC3339))
	}
	if wantAcct := strings.TrimSpace(req.Binding.Account); wantAcct != "" {
		activeAcct := p.activeAccount()
		if activeAcct == "" {
			return PublishResult{}, fmt.Errorf("approval_binding.account %q cannot be verified because active GitHub account identity is unavailable", wantAcct)
		}
		if !strings.EqualFold(wantAcct, activeAcct) {
			return PublishResult{}, fmt.Errorf("approval_binding.account mismatch: approved %q, active %q", wantAcct, activeAcct)
		}
	}
	repo := strings.TrimSpace(req.Repo)
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if !p.isRepoAllowed(repo) {
		return PublishResult{}, fmt.Errorf("repository %q is not allowlisted for GitHub publisher", repo)
	}
	if !strings.EqualFold(strings.TrimSpace(req.Binding.Repo), repo) {
		return PublishResult{}, errors.New("approval_binding.repo does not match request repo")
	}
	if !strings.EqualFold(strings.TrimSpace(req.Binding.Action), action) {
		return PublishResult{}, errors.New("approval_binding.action does not match request action")
	}
	rawPayload := []byte(req.Payload)
	if len(rawPayload) == 0 && strings.TrimSpace(req.Binding.PayloadBase64) != "" {
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(req.Binding.PayloadBase64))
		if err != nil {
			return PublishResult{}, fmt.Errorf("decode approval_binding.payload_base64: %w", err)
		}
		rawPayload = decoded
	}
	if len(rawPayload) == 0 {
		return PublishResult{}, errors.New("approved action payload is required")
	}
	sum := sha256.Sum256(rawPayload)
	actualHex := hex.EncodeToString(sum[:])
	expectedHex := strings.ToLower(strings.TrimSpace(req.Binding.PayloadSHA256))
	if len(expectedHex) != len(actualHex) || subtle.ConstantTimeCompare([]byte(actualHex), []byte(expectedHex)) != 1 {
		return PublishResult{}, errors.New("approval_binding.payload_sha256 mismatch")
	}

	switch action {
	case "merge_pr":
		var in struct {
			PullNumber  int    `json:"pull_number"`
			MergeMethod string `json:"merge_method,omitempty"`
		}
		if err := json.Unmarshal(rawPayload, &in); err != nil || in.PullNumber <= 0 {
			return PublishResult{}, errors.New("merge_pr requires positive pull_number")
		}
		headSHA := strings.TrimSpace(req.Binding.HeadSHA)
		if headSHA == "" {
			return PublishResult{}, errors.New("merge_pr requires non-empty approval_binding.head_sha")
		}
		method := strings.ToLower(strings.TrimSpace(in.MergeMethod))
		if method == "" {
			method = "squash"
		}
		if method != "merge" && method != "squash" && method != "rebase" {
			return PublishResult{}, fmt.Errorf("unsupported merge_method %q", method)
		}
		code, err := p.doJSON(ctx, http.MethodPut, fmt.Sprintf("/repos/%s/pulls/%d/merge", repo, in.PullNumber), map[string]any{
			"sha":          headSHA,
			"merge_method": method,
		})
		if err != nil {
			return PublishResult{}, err
		}
		return PublishResult{Repo: repo, Action: action, HTTPStatus: code, Summary: fmt.Sprintf("Merged %s#%d at %s (%s)", repo, in.PullNumber, headSHA, method)}, nil

	case "close_issue":
		var in struct {
			IssueNumber int `json:"issue_number"`
		}
		if err := json.Unmarshal(rawPayload, &in); err != nil || in.IssueNumber <= 0 {
			return PublishResult{}, errors.New("close_issue requires positive issue_number")
		}
		code, err := p.doJSON(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/%d", repo, in.IssueNumber), map[string]any{
			"state": "closed",
		})
		if err != nil {
			return PublishResult{}, err
		}
		return PublishResult{Repo: repo, Action: action, HTTPStatus: code, Summary: fmt.Sprintf("Closed %s#%d", repo, in.IssueNumber)}, nil

	case "apply_label":
		var in struct {
			IssueNumber int      `json:"issue_number"`
			Labels      []string `json:"labels"`
		}
		if err := json.Unmarshal(rawPayload, &in); err != nil || in.IssueNumber <= 0 || len(in.Labels) == 0 {
			return PublishResult{}, errors.New("apply_label requires positive issue_number and non-empty labels")
		}
		code, err := p.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/labels", repo, in.IssueNumber), map[string]any{
			"labels": in.Labels,
		})
		if err != nil {
			return PublishResult{}, err
		}
		return PublishResult{Repo: repo, Action: action, HTTPStatus: code, Summary: fmt.Sprintf("Applied labels %v to %s#%d", in.Labels, repo, in.IssueNumber)}, nil

	case "post_comment":
		var in struct {
			IssueNumber int    `json:"issue_number"`
			Body        string `json:"body"`
		}
		if err := json.Unmarshal(rawPayload, &in); err != nil || in.IssueNumber <= 0 || strings.TrimSpace(in.Body) == "" {
			return PublishResult{}, errors.New("post_comment requires positive issue_number and non-empty body")
		}
		// Deduplicate post_comment on ambiguous retry by checking for an existing comment
		// carrying this approval binding's immutable payload digest marker before posting.
		marker := fmt.Sprintf("<!-- ai-infra-approval:%s -->", actualHex[:16])
		commentBody := strings.TrimSpace(in.Body) + "\n\n" + marker
		if exists, err := p.commentMarkerExists(ctx, repo, in.IssueNumber, marker); err != nil {
			return PublishResult{}, &contracts.PreWriteError{Err: err}
		} else if exists {
			return PublishResult{Repo: repo, Action: action, HTTPStatus: http.StatusOK, Summary: fmt.Sprintf("Comment already posted on %s#%d (deduplicated)", repo, in.IssueNumber)}, nil
		}
		code, err := p.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", repo, in.IssueNumber), map[string]any{
			"body": commentBody,
		})
		if err != nil {
			return PublishResult{}, err
		}
		return PublishResult{Repo: repo, Action: action, HTTPStatus: code, Summary: fmt.Sprintf("Posted comment on %s#%d", repo, in.IssueNumber)}, nil

	case "update_issue_status":
		var in struct {
			IssueNumber int    `json:"issue_number"`
			Status      string `json:"status"`
		}
		if err := json.Unmarshal(rawPayload, &in); err != nil || in.IssueNumber <= 0 || strings.TrimSpace(in.Status) == "" {
			return PublishResult{}, errors.New("update_issue_status requires positive issue_number and non-empty status")
		}
		return p.UpdateIssueStatus(ctx, repo, in.IssueNumber, in.Status)

	case "create_issue":
		var in CreateIssuePayload
		if err := json.Unmarshal(rawPayload, &in); err != nil {
			return PublishResult{}, errors.New("invalid create_issue payload")
		}
		title := strings.TrimSpace(in.Title)
		bodyText := strings.TrimSpace(in.Body)
		if title == "" || bodyText == "" {
			return PublishResult{}, errors.New("create_issue requires non-empty title and body")
		}
		token := createIssueMarkerToken(req.TaskID, actualHex)
		marker := fmt.Sprintf("<!-- ai-infra-approval:%s -->", token)
		existingNum, existingURL, found, err := p.findCreatedIssueByMarker(ctx, repo, token, marker)
		if err != nil {
			return PublishResult{}, &contracts.PreWriteError{Err: err}
		}
		if found {
			return PublishResult{
				Repo:       repo,
				Action:     action,
				HTTPStatus: http.StatusOK,
				Summary:    fmt.Sprintf("Issue already created %s#%d: %s (deduplicated)", repo, existingNum, existingURL),
			}, nil
		}
		postBody := map[string]any{
			"title": title,
			"body":  bodyText + "\n\n" + marker,
		}
		if len(in.Labels) > 0 {
			postBody["labels"] = in.Labels
		}
		code, respBytes, err := p.doJSONResponse(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues", repo), defaultGitHubAPIVersion, postBody)
		if err != nil {
			return PublishResult{}, err
		}
		var created struct {
			Number  int    `json:"number"`
			HTMLURL string `json:"html_url"`
		}
		if uerr := json.Unmarshal(respBytes, &created); uerr != nil || created.Number <= 0 || strings.TrimSpace(created.HTMLURL) == "" {
			return PublishResult{}, fmt.Errorf("create_issue on %s returned incomplete response (http=%d)", repo, code)
		}
		summary := fmt.Sprintf("Created %s#%d: %s", repo, created.Number, strings.TrimSpace(created.HTMLURL))
		return PublishResult{Repo: repo, Action: action, HTTPStatus: code, Summary: summary}, nil

	default:
		return PublishResult{}, fmt.Errorf("unsupported approved GitHub action %q", action)
	}
}

// Name implements assistant.Consumer for transactional outbox dispatch.
func (p *Publisher) Name() string { return ConsumerName }

// Dispatch executes an outbox WorkIntent carrying an ApprovedActionRequest binding.
func (p *Publisher) Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	var intent contracts.WorkIntent
	if err := json.Unmarshal(action.Payload, &intent); err != nil {
		return nil, fmt.Errorf("decode github work intent: %w", err)
	}
	if intent.Constraints.DeadlineAt != nil && !intent.Constraints.DeadlineAt.IsZero() && p.now().After(intent.Constraints.DeadlineAt.UTC()) {
		return nil, fmt.Errorf("github work intent deadline expired at %s", intent.Constraints.DeadlineAt.UTC().Format(time.RFC3339))
	}
	var binding contracts.ApprovalBinding
	if err := json.Unmarshal(intent.Input, &binding); err != nil {
		return nil, fmt.Errorf("decode github approval binding: %w", err)
	}
	if intent.ApprovalBinding != nil {
		if binding.ExpiresAt == nil && intent.ApprovalBinding.ExpiresAt != nil {
			binding.ExpiresAt = intent.ApprovalBinding.ExpiresAt
		}
		if binding.Account == "" {
			binding.Account = intent.ApprovalBinding.Account
		}
	}
	res, err := p.ExecuteApproved(ctx, ApprovedActionRequest{
		Repo:    binding.Repo,
		Action:  binding.Action,
		TaskID:  action.TaskID,
		Binding: binding,
	})
	if err != nil {
		return nil, err
	}
	return &contracts.ConsumerResult{
		ActionID: action.ActionID,
		TaskID:   action.TaskID,
		Status:   "succeeded",
		Summary:  res.Summary,
	}, nil
}

func (p *Publisher) commentMarkerExists(ctx context.Context, repo string, issueNumber int, marker string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/repos/%s/issues/%d/comments?per_page=50", p.apiBase, repo, issueNumber), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	token := p.activeToken()
	if token == "" {
		return false, errors.New("GitHub token is not configured")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	resp, err := p.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("check existing comments on %s#%d: %w", repo, issueNumber, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("check existing comments returned HTTP %d", resp.StatusCode)
	}
	var comments []struct {
		Body string `json:"body"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 512<<10)).Decode(&comments); err != nil {
		return false, err
	}
	for _, c := range comments {
		if strings.Contains(c.Body, marker) {
			return true, nil
		}
	}
	return false, nil
}

func createIssueMarkerToken(taskID, payloadHex string) string {
	var b strings.Builder
	for i := 0; i < len(taskID) && b.Len() < 64; i++ {
		c := taskID[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		}
	}
	if safeID := b.String(); safeID != "" {
		return safeID + ":" + payloadHex[:12]
	}
	return payloadHex[:16]
}

func (p *Publisher) findCreatedIssueByMarker(ctx context.Context, repo, token, marker string) (int, string, bool, error) {
	const pageSize = 30
	const maxPages = 3
	exhausted := false
	for page := 1; page <= maxPages; page++ {
		listPath := fmt.Sprintf("/repos/%s/issues?state=all&per_page=%d&page=%d&sort=created&direction=desc", repo, pageSize, page)
		items, err := p.getIssueSummaries(ctx, listPath)
		if err != nil {
			return 0, "", false, fmt.Errorf("check existing issues on %s (page %d): %w", repo, page, err)
		}
		for _, it := range items {
			if len(bytes.TrimSpace(it.PullRequest)) == 0 && strings.Contains(it.Body, marker) {
				return it.Number, it.HTMLURL, true, nil
			}
		}
		if len(items) < pageSize {
			exhausted = true
			break
		}
	}
	if exhausted {
		return 0, "", false, nil
	}
	q := url.QueryEscape(fmt.Sprintf(`repo:%s "%s" in:body`, repo, token))
	searchBody, err := p.doGet(ctx, "/search/issues?q="+q+"&per_page=5")
	if err != nil {
		return 0, "", false, fmt.Errorf("search existing issues on %s: %w", repo, err)
	}
	var searchRes struct {
		IncompleteResults bool             `json:"incomplete_results"`
		Items             []ghIssueSummary `json:"items"`
	}
	if err := json.Unmarshal(searchBody, &searchRes); err != nil {
		return 0, "", false, err
	}
	for _, it := range searchRes.Items {
		if strings.Contains(it.Body, marker) {
			return it.Number, it.HTMLURL, true, nil
		}
	}
	if searchRes.IncompleteResults {
		return 0, "", false, fmt.Errorf("search existing issues on %s returned incomplete_results=true; retry deduplication", repo)
	}
	return 0, "", false, nil
}

type ghIssueSummary struct {
	Number      int             `json:"number"`
	Body        string          `json:"body"`
	HTMLURL     string          `json:"html_url"`
	PullRequest json.RawMessage `json:"pull_request"`
}

func (p *Publisher) getIssueSummaries(ctx context.Context, path string) ([]ghIssueSummary, error) {
	body, err := p.doGet(ctx, path)
	if err != nil {
		return nil, err
	}
	var items []ghIssueSummary
	if err := json.Unmarshal(body, &items); err != nil {
		return nil, err
	}
	return items, nil
}

func (p *Publisher) doGet(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.apiBase+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	token := p.activeToken()
	if token == "" {
		return nil, errors.New("GitHub token is not configured")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-GitHub-Api-Version", defaultGitHubAPIVersion)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("github API GET %s returned HTTP %d", path, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 4<<20))
}

func (p *Publisher) doJSON(ctx context.Context, method, path string, body any) (int, error) {
	return p.doJSONWithVersion(ctx, method, path, defaultGitHubAPIVersion, body)
}

func (p *Publisher) doJSONWithVersion(ctx context.Context, method, path, apiVersion string, body any) (int, error) {
	code, _, err := p.doJSONResponse(ctx, method, path, apiVersion, body)
	return code, err
}

func (p *Publisher) doJSONResponse(ctx context.Context, method, path, apiVersion string, body any) (int, []byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, p.apiBase+path, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	if strings.TrimSpace(apiVersion) == "" {
		apiVersion = defaultGitHubAPIVersion
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	token := p.activeToken()
	if token == "" {
		return 0, nil, errors.New("GitHub token is not configured")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Api-Version", apiVersion)

	resp, err := p.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("github API %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, respBytes, fmt.Errorf("github API %s %s returned HTTP %d", method, path, resp.StatusCode)
	}
	return resp.StatusCode, respBytes, nil
}

// OpenIssueInfo captures minimal metadata from GET /repos/{repo}/issues for reconciliation.
type OpenIssueInfo struct {
	Repo      string
	Number    int
	Title     string
	Body      string
	HTMLURL   string
	Author    string
	Status    string
	UpdatedAt time.Time
}

// ListOpenIssues lists open non-PR issues on an allowlisted repository.
func (p *Publisher) ListOpenIssues(ctx context.Context, repo string, limit int) ([]OpenIssueInfo, error) {
	repo = strings.TrimSpace(repo)
	if !p.isRepoAllowed(repo) {
		return nil, fmt.Errorf("repository %q is not allowlisted for GitHub publisher", repo)
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/repos/%s/issues?state=open&per_page=%d", p.apiBase, repo, limit), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	token := p.activeToken()
	if token == "" {
		return nil, errors.New("GitHub token is not configured")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-GitHub-Api-Version", issueStatusGitHubAPIVersion)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("list open issues on %s: %w", repo, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("list open issues on %s returned HTTP %d", repo, resp.StatusCode)
	}
	var raw []struct {
		Number  int    `json:"number"`
		Title   string `json:"title"`
		Body    string `json:"body"`
		HTMLURL string `json:"html_url"`
		User    struct {
			Login string `json:"login"`
		} `json:"user"`
		Status      json.RawMessage `json:"status"`
		UpdatedAt   time.Time       `json:"updated_at"`
		PullRequest json.RawMessage `json:"pull_request"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&raw); err != nil {
		return nil, err
	}
	out := make([]OpenIssueInfo, 0, len(raw))
	for _, item := range raw {
		if len(bytes.TrimSpace(item.PullRequest)) > 0 {
			continue
		}
		statusName := ""
		if len(bytes.TrimSpace(item.Status)) > 0 {
			var s string
			if err := json.Unmarshal(item.Status, &s); err == nil {
				statusName = strings.TrimSpace(s)
			} else {
				var obj struct {
					Name     string `json:"name"`
					Category string `json:"category"`
				}
				if err := json.Unmarshal(item.Status, &obj); err == nil {
					if n := strings.TrimSpace(obj.Name); n != "" {
						statusName = n
					} else {
						statusName = strings.TrimSpace(obj.Category)
					}
				}
			}
		}
		out = append(out, OpenIssueInfo{
			Repo:      repo,
			Number:    item.Number,
			Title:     strings.TrimSpace(item.Title),
			Body:      strings.TrimSpace(item.Body),
			HTMLURL:   strings.TrimSpace(item.HTMLURL),
			Author:    strings.TrimSpace(item.User.Login),
			Status:    statusName,
			UpdatedAt: item.UpdatedAt,
		})
	}
	return out, nil
}

// ResolveIssueFromMergedPR posts a deduplicated comment referencing the merged PR
// and closes the linked issue (with best-effort native Issue Status sync to "Done").
func (p *Publisher) ResolveIssueFromMergedPR(ctx context.Context, repo string, issueNumber, prNumber int, prURL string) error {
	repo = strings.TrimSpace(repo)
	if !p.isRepoAllowed(repo) {
		return fmt.Errorf("repository %q is not allowlisted for GitHub publisher", repo)
	}
	if issueNumber <= 0 || prNumber <= 0 {
		return errors.New("issueNumber and prNumber must be positive")
	}
	marker := fmt.Sprintf("<!-- personal-mesh:pr-merged:%d -->", prNumber)
	exists, err := p.commentMarkerExists(ctx, repo, issueNumber, marker)
	if err != nil {
		return fmt.Errorf("check pr-merged comment marker on %s#%d: %w", repo, issueNumber, err)
	}
	if !exists {
		body := fmt.Sprintf("Resolved by merged PR #%d.", prNumber)
		if cleanURL := strings.TrimSpace(prURL); strings.HasPrefix(cleanURL, "https://github.com/") {
			body = fmt.Sprintf("Resolved by merged PR #%d (%s).", prNumber, cleanURL)
		}
		if _, err := p.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", repo, issueNumber), map[string]any{
			"body": body + "\n\n" + marker,
		}); err != nil {
			return fmt.Errorf("comment merged PR #%d on %s#%d: %w", prNumber, repo, issueNumber, err)
		}
	}
	if _, err := p.doJSON(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/%d", repo, issueNumber), map[string]any{
		"state":        "closed",
		"state_reason": "completed",
	}); err != nil {
		return fmt.Errorf("close issue %s#%d after PR #%d merge: %w", repo, issueNumber, prNumber, err)
	}
	_, _ = p.UpdateIssueStatus(ctx, repo, issueNumber, "Done")
	return nil
}

func (p *Publisher) activeToken() string {
	if p.currentToken != nil {
		return p.currentToken()
	}
	return p.token
}
