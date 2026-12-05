package github

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

const defaultMaxWebhookBytes int64 = 1 << 20 // 1 MiB

// ChannelIngestor persists a normalized ChannelMessage and returns nil only after durable commit.
type ChannelIngestor func(ctx context.Context, msg contracts.ChannelMessage) error

// WebhookConfig configures fail-closed GitHub App / repository webhook ingress.
type WebhookConfig struct {
	Secret        string
	AllowedRepos  []string
	AllowedEvents []string
	MaxBodyBytes  int64
}

// WebhookHandler verifies HMAC-SHA256 GitHub webhook deliveries and routes allowed events
// directly into Lane 2 (backend, P2) so automated repo events never block interactive chat.
type WebhookHandler struct {
	secret        []byte
	allowedRepos  map[string]bool
	allowedEvents map[string]bool
	maxBodyBytes  int64
	ingestor      ChannelIngestor
}

// NewWebhookHandler validates cfg fail-closed (requiring non-empty Secret and AllowedRepos).
func NewWebhookHandler(cfg WebhookConfig, ingestor ChannelIngestor) (*WebhookHandler, error) {
	sec := strings.TrimSpace(cfg.Secret)
	if sec == "" {
		return nil, errors.New("github webhook secret is required (fail-closed)")
	}
	if ingestor == nil {
		return nil, errors.New("github webhook ingestor is required")
	}
	repos := make(map[string]bool, len(cfg.AllowedRepos))
	for _, r := range cfg.AllowedRepos {
		norm := strings.ToLower(strings.TrimSpace(r))
		if norm != "" {
			repos[norm] = true
		}
	}
	if len(repos) == 0 {
		return nil, errors.New("github webhook requires at least one allowed_repo (fail-closed)")
	}
	events := cfg.AllowedEvents
	if len(events) == 0 {
		events = []string{"pull_request", "issues", "issue_comment", "pull_request_review", "check_suite", "push"}
	}
	evMap := make(map[string]bool, len(events))
	for _, e := range events {
		norm := strings.ToLower(strings.TrimSpace(e))
		if norm != "" {
			evMap[norm] = true
		}
	}
	maxBytes := cfg.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxWebhookBytes
	}
	return &WebhookHandler{
		secret:        []byte(sec),
		allowedRepos:  repos,
		allowedEvents: evMap,
		maxBodyBytes:  maxBytes,
		ingestor:      ingestor,
	}, nil
}

// VerifySignature validates GitHub's X-Hub-Signature-256 header ("sha256=<hex>") in constant time.
func VerifySignature(secret, body []byte, header string) bool {
	trimmed := strings.TrimSpace(header)
	if !strings.HasPrefix(trimmed, "sha256=") {
		return false
	}
	sigHex := strings.TrimPrefix(trimmed, "sha256=")
	provided, err := hex.DecodeString(sigHex)
	if err != nil || len(provided) != sha256.Size {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	expected := mac.Sum(nil)
	return hmac.Equal(expected, provided)
}

type webhookEnvelope struct {
	Action     string `json:"action"`
	Ref        string `json:"ref"`
	After      string `json:"after"`
	Repository struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
	Sender struct {
		Login string `json:"login"`
	} `json:"sender"`
	PullRequest *struct {
		Number  int    `json:"number"`
		Title   string `json:"title"`
		HTMLURL string `json:"html_url"`
		Base    struct {
			SHA string `json:"sha"`
		} `json:"base"`
		Head struct {
			SHA string `json:"sha"`
			Ref string `json:"ref"`
		} `json:"head"`
	} `json:"pull_request"`
	Issue *struct {
		Number  int    `json:"number"`
		Title   string `json:"title"`
		HTMLURL string `json:"html_url"`
	} `json:"issue"`
	Comment *struct {
		Body    string `json:"body"`
		HTMLURL string `json:"html_url"`
	} `json:"comment"`
	CheckSuite *struct {
		HeadSHA    string `json:"head_sha"`
		Conclusion string `json:"conclusion"`
		Status     string `json:"status"`
	} `json:"check_suite"`
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGHJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, h.maxBodyBytes+1))
	if err != nil {
		writeGHJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read webhook body"})
		return
	}
	if int64(len(body)) > h.maxBodyBytes {
		writeGHJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "webhook payload too large"})
		return
	}
	if !VerifySignature(h.secret, body, r.Header.Get("X-Hub-Signature-256")) {
		writeGHJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid webhook signature"})
		return
	}

	eventName := strings.ToLower(strings.TrimSpace(r.Header.Get("X-GitHub-Event")))
	deliveryID := strings.TrimSpace(r.Header.Get("X-GitHub-Delivery"))
	if eventName == "" || deliveryID == "" {
		writeGHJSON(w, http.StatusBadRequest, map[string]string{"error": "X-GitHub-Event and X-GitHub-Delivery are required"})
		return
	}

	var env webhookEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		writeGHJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid GitHub webhook JSON"})
		return
	}
	repo := strings.TrimSpace(env.Repository.FullName)
	if eventName == "ping" {
		if repo != "" && !h.allowedRepos[strings.ToLower(repo)] {
			writeGHJSON(w, http.StatusForbidden, map[string]string{"error": "repository is not allowlisted"})
			return
		}
		writeGHJSON(w, http.StatusOK, map[string]any{"ok": true, "event": "ping"})
		return
	}
	if repo == "" || !h.allowedRepos[strings.ToLower(repo)] {
		writeGHJSON(w, http.StatusForbidden, map[string]string{"error": "repository is not allowlisted"})
		return
	}
	if !h.allowedEvents[eventName] {
		writeGHJSON(w, http.StatusAccepted, map[string]any{"accepted": false, "ignored": true, "event": eventName})
		return
	}
	if !isActionableGitHubAction(eventName, env.Action) {
		writeGHJSON(w, http.StatusAccepted, map[string]any{
			"accepted": false,
			"ignored":  true,
			"event":    eventName,
			"action":   strings.TrimSpace(env.Action),
		})
		return
	}

	msg := normalizeWebhook(eventName, deliveryID, body, env)
	if err := h.ingestor(r.Context(), msg); err != nil {
		writeGHJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to ingest webhook"})
		return
	}
	writeGHJSON(w, http.StatusAccepted, map[string]any{
		"accepted":    true,
		"delivery_id": deliveryID,
		"event":       eventName,
		"repo":        repo,
		"lane":        contracts.LaneBackend,
	})
}

func isActionableGitHubAction(eventName, action string) bool {
	act := strings.ToLower(strings.TrimSpace(action))
	switch strings.ToLower(strings.TrimSpace(eventName)) {
	case "issues":
		return act == "opened" || act == "reopened"
	case "pull_request":
		return act == "opened" || act == "synchronize" || act == "reopened"
	case "issue_comment":
		return act == "created"
	case "check_suite":
		return act == "completed"
	default:
		return true
	}
}

func normalizeWebhook(eventName, deliveryID string, rawBody []byte, env webhookEnvelope) contracts.ChannelMessage {
	repo := strings.TrimSpace(env.Repository.FullName)
	action := strings.TrimSpace(env.Action)
	sender := strings.TrimSpace(env.Sender.Login)
	if sender == "" {
		sender = "github"
	}
	// Derive the deduplication key from the HMAC-authenticated body (plus event name) rather
	// than the unsigned X-GitHub-Delivery header so replaying a captured body under a fresh
	// delivery ID cannot enqueue duplicate backend work. Keep delivery_id in Metadata for audit.
	h := sha256.New()
	h.Write([]byte(eventName))
	h.Write([]byte{0})
	h.Write(rawBody)
	bodyDigest := hex.EncodeToString(h.Sum(nil))
	meta := map[string]any{
		"github_event": eventName,
		"action":       action,
		"repo":         repo,
		"delivery_id":  deliveryID,
		"body_sha256":  bodyDigest,
		"sender":       sender,
	}
	convID := "github:" + strings.ToLower(repo)
	summary := fmt.Sprintf("[github %s/%s] %s", eventName, action, repo)

	if env.PullRequest != nil {
		pr := env.PullRequest
		convID = fmt.Sprintf("github:%s#%d", strings.ToLower(repo), pr.Number)
		summary = fmt.Sprintf("[github %s/%s] %s#%d: %s", eventName, action, repo, pr.Number, strings.TrimSpace(pr.Title))
		meta["number"] = pr.Number
		meta["base_sha"] = pr.Base.SHA
		meta["head_sha"] = pr.Head.SHA
		meta["head_ref"] = pr.Head.Ref
		meta["html_url"] = pr.HTMLURL
	} else if env.Issue != nil {
		iss := env.Issue
		convID = fmt.Sprintf("github:%s#%d", strings.ToLower(repo), iss.Number)
		summary = fmt.Sprintf("[github %s/%s] %s#%d: %s", eventName, action, repo, iss.Number, strings.TrimSpace(iss.Title))
		meta["number"] = iss.Number
		meta["html_url"] = iss.HTMLURL
	} else if env.CheckSuite != nil {
		meta["head_sha"] = env.CheckSuite.HeadSHA
		meta["conclusion"] = env.CheckSuite.Conclusion
		meta["status"] = env.CheckSuite.Status
		summary = fmt.Sprintf("[github check_suite/%s] %s (%s)", env.CheckSuite.Conclusion, repo, env.CheckSuite.HeadSHA)
	} else if env.Ref != "" {
		meta["ref"] = env.Ref
		meta["head_sha"] = env.After
		summary = fmt.Sprintf("[github push] %s %s (%s)", repo, env.Ref, env.After)
	}
	if env.Comment != nil && strings.TrimSpace(env.Comment.Body) != "" {
		excerpt := strings.TrimSpace(env.Comment.Body)
		if len(excerpt) > 400 {
			excerpt = excerpt[:400] + "..."
		}
		summary += "\n" + excerpt
	}

	return contracts.ChannelMessage{
		Provider:       "github",
		AccountID:      strings.ToLower(repo),
		SourceEventID:  "gh-" + bodyDigest[:32],
		PrincipalID:    sender,
		EventKind:      contracts.EventWebhook,
		ConversationID: convID,
		Text:           summary,
		IsDirect:       false,
		Metadata:       meta,
		EmittedAt:      time.Now().UTC(),
	}
}

func writeGHJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
