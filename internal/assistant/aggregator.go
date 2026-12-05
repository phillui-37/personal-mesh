package assistant

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// ChannelAdapter normalizes provider-specific inbound traffic into canonical ChannelMessages.
// Implementations must keep ingress strictly free of LLM calls, attachment downloads, or Dagu dispatch.
type ChannelAdapter interface {
	Provider() string
}

// EgressAdapter delivers outbound replies back to a channel (Telegram, Web UI, WhatsApp, Discord, Teams).
type EgressAdapter interface {
	Channel() string
	Deliver(ctx context.Context, target contracts.ReplyTarget, payload ReplyPayload) error
}

// IngestResult reports the durable commit outcome of MessageAggregator.Ingest.
// Callers must only ACK webhooks or advance polling cursors after err == nil.
type IngestResult struct {
	Seq      int64  `json:"seq"`
	Inserted bool   `json:"inserted"`
	Source   string `json:"source"`
	EventID  string `json:"event_id"`
	Lane     string `json:"lane"`
	Priority int    `json:"priority"`
}

// MessageAggregator is the channel-agnostic, zero-loss ingress boundary for assistant-core.
// It normalizes Telegram, Companion Web Chat, GitHub webhooks, Dagu results, cron ticks, and
// future WhatsApp/Discord/Teams adapters into durable priority-queued signals without blocking on LLM I/O.
type MessageAggregator struct {
	store PriorityQueueStore
	nowFn func() time.Time
}

// NewMessageAggregator creates a MessageAggregator backed by a PriorityQueueStore.
func NewMessageAggregator(store PriorityQueueStore) (*MessageAggregator, error) {
	if store == nil {
		return nil, errors.New("priority queue store is required")
	}
	return &MessageAggregator{
		store: store,
		nowFn: func() time.Time { return time.Now().UTC() },
	}, nil
}

// SetClock overrides the clock used for default timestamps (useful in tests).
func (a *MessageAggregator) SetClock(fn func() time.Time) {
	if fn != nil {
		a.nowFn = fn
	}
}

// Ingest validates, classifies initial trusted lane/priority, and durably commits msg
// before returning. Duplicate (provider, account_id, source_event_id) deliveries are safe no-ops.
func (a *MessageAggregator) Ingest(ctx context.Context, msg contracts.ChannelMessage) (IngestResult, error) {
	sig, err := a.normalizeMessage(msg)
	if err != nil {
		return IngestResult{}, err
	}
	seq, inserted, err := a.store.IngestPrioritySignal(ctx, sig)
	if err != nil {
		return IngestResult{}, err
	}
	priority, lane := effectiveSignalPriorityAndLane(sig)
	return IngestResult{
		Seq:      seq,
		Inserted: inserted,
		Source:   sig.Source,
		EventID:  sig.EventID,
		Lane:     lane,
		Priority: priority,
	}, nil
}

func (a *MessageAggregator) normalizeMessage(msg contracts.ChannelMessage) (contracts.Signal, error) {
	provider := strings.ToLower(strings.TrimSpace(msg.Provider))
	accountID := strings.TrimSpace(msg.AccountID)
	sourceEventID := strings.TrimSpace(msg.SourceEventID)
	if provider == "" {
		return contracts.Signal{}, errors.New("channel message provider is required")
	}
	if sourceEventID == "" {
		return contracts.Signal{}, errors.New("channel message source_event_id is required")
	}
	if accountID == "" {
		accountID = "default"
	}

	evKind := strings.ToLower(strings.TrimSpace(msg.EventKind))
	if evKind == "" {
		evKind = defaultEventKindForProvider(provider)
	}

	emittedAt := msg.EmittedAt
	if emittedAt.IsZero() {
		emittedAt = a.nowFn()
	}

	conversationID := strings.TrimSpace(msg.ConversationID)
	if conversationID == "" && msg.ReplyTarget != nil && strings.TrimSpace(msg.ReplyTarget.Address) != "" {
		conversationID = fmt.Sprintf("%s:%s:%s", provider, accountID, strings.TrimSpace(msg.ReplyTarget.Address))
	}

	source := fmt.Sprintf("%s:%s", provider, accountID)
	lane, priority := classifyIngressLaneAndPriority(provider, evKind, msg.IsDirect, msg.Text)

	payloadBody := map[string]any{
		"provider":        provider,
		"account_id":      accountID,
		"event_kind":      evKind,
		"conversation_id": conversationID,
		"is_direct":       msg.IsDirect,
	}
	if msg.Text != "" {
		payloadBody["text"] = msg.Text
	}
	if msg.ThreadID != "" {
		payloadBody["thread_id"] = msg.ThreadID
	}
	if msg.ReplyToID != "" {
		payloadBody["reply_to_id"] = msg.ReplyToID
	}
	if len(msg.Attachments) > 0 {
		payloadBody["attachments"] = msg.Attachments
	}
	if len(msg.Metadata) > 0 {
		payloadBody["metadata"] = msg.Metadata
	}
	rawPayload, err := json.Marshal(payloadBody)
	if err != nil {
		return contracts.Signal{}, fmt.Errorf("marshal channel payload: %w", err)
	}

	signalKind := fmt.Sprintf("%s.%s", provider, evKind)
	if isUserInteractiveProvider(provider) && evKind == contracts.EventMessage {
		signalKind = "user.message"
	}

	return contracts.Signal{
		SchemaVersion:  "1",
		Source:         source,
		EventID:        sourceEventID,
		EmittedAt:      emittedAt.UTC(),
		Actor:          strings.TrimSpace(msg.PrincipalID),
		ReplyTarget:    cloneReplyTarget(msg.ReplyTarget),
		Kind:           signalKind,
		Payload:        rawPayload,
		Priority:       &priority,
		Lane:           lane,
		Provider:       provider,
		AccountID:      accountID,
		ConversationID: conversationID,
		ThreadID:       strings.TrimSpace(msg.ThreadID),
		ReplyToID:      strings.TrimSpace(msg.ReplyToID),
		EventKind:      evKind,
	}, nil
}

func isUserInteractiveProvider(provider string) bool {
	switch provider {
	case "telegram", "web", "companion", "whatsapp", "discord", "teams", "slack":
		return true
	default:
		return false
	}
}

func defaultEventKindForProvider(provider string) string {
	switch provider {
	case "cron":
		return contracts.EventCron
	case "github", "webhook", "email":
		return contracts.EventWebhook
	case "dagu", "agent", "consumer", "worker":
		return contracts.EventAgentResult
	default:
		return contracts.EventMessage
	}
}

// classifyIngressLaneAndPriority enforces the V2 boundary deterministically before any LLM runs:
// - Interactive owner channels enter Lane 1 (priority 0 for DM/approval/cancel, 1 for group/thread).
// - Non-user events (GitHub, Dagu/agent replies, webhooks, cron) BYPASS Lane 1 completely
//   and enter Lane 2 (priority 2 for events, 3 for background cron/dreaming).
func classifyIngressLaneAndPriority(provider, evKind string, isDirect bool, text string) (lane string, priority int) {
	if !isUserInteractiveProvider(provider) ||
		evKind == contracts.EventWebhook ||
		evKind == contracts.EventAgentResult ||
		evKind == contracts.EventCron {
		if provider == "cron" || evKind == contracts.EventCron {
			return contracts.LaneBackend, contracts.PriorityBackground
		}
		return contracts.LaneBackend, contracts.PriorityEvent
	}

	lower := strings.ToLower(strings.TrimSpace(text))
	if evKind == contracts.EventApproval || evKind == contracts.EventCancel ||
		strings.HasPrefix(lower, "approve ") || strings.HasPrefix(lower, "/approve") ||
		strings.HasPrefix(lower, "reject ") || strings.HasPrefix(lower, "/reject") ||
		strings.HasPrefix(lower, "cancel ") || strings.HasPrefix(lower, "/cancel") ||
		strings.HasPrefix(lower, "/status") || strings.HasPrefix(lower, "/help") ||
		lower == "stop" || lower == "cancel" || lower == "status" || lower == "help" {
		return contracts.LaneInteractive, contracts.PriorityUrgent
	}
	if isDirect {
		return contracts.LaneInteractive, contracts.PriorityUrgent
	}
	return contracts.LaneInteractive, contracts.PriorityInteractive
}

// ComputeApprovalBinding binds a human approval to the exact target repo, revisions,
// action name, task revision, and SHA-256 digest of the canonical payload.
func ComputeApprovalBinding(repo, baseSHA, headSHA, action string, payload []byte, taskRevision int) contracts.ApprovalBinding {
	sum := sha256.Sum256(payload)
	return contracts.ApprovalBinding{
		Repo:          strings.TrimSpace(repo),
		BaseSHA:       strings.TrimSpace(baseSHA),
		HeadSHA:       strings.TrimSpace(headSHA),
		Action:        strings.TrimSpace(action),
		PayloadSHA256: hex.EncodeToString(sum[:]),
		PayloadBase64: base64.StdEncoding.EncodeToString(payload),
		TaskRevision:  taskRevision,
	}
}

// VerifyApprovalBinding rejects execution if repository, head revision, action, or payload
// changed after approval (e.g. a force-push to a PR branch).
func VerifyApprovalBinding(approved contracts.ApprovalBinding, repo, currentHeadSHA, action string, payload []byte) error {
	if strings.TrimSpace(approved.Action) == "" || strings.TrimSpace(approved.PayloadSHA256) == "" {
		return errors.New("approval binding is incomplete")
	}
	if strings.TrimSpace(approved.Repo) != strings.TrimSpace(repo) {
		return fmt.Errorf("approval repo mismatch: approved %q, current %q", approved.Repo, repo)
	}
	if strings.TrimSpace(approved.HeadSHA) != strings.TrimSpace(currentHeadSHA) {
		return fmt.Errorf("approval head_sha mismatch: approved %q, current %q", approved.HeadSHA, currentHeadSHA)
	}
	if strings.TrimSpace(approved.Action) != strings.TrimSpace(action) {
		return fmt.Errorf("approval action mismatch: approved %q, current %q", approved.Action, action)
	}
	sum := sha256.Sum256(payload)
	got := hex.EncodeToString(sum[:])
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(approved.PayloadSHA256)), []byte(got)) != 1 {
		return errors.New("approval payload digest mismatch")
	}
	return nil
}
