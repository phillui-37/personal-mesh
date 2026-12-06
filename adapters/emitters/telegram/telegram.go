package telegram

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	// ErrUnauthorizedUser is returned when a Telegram sender is not on the allowlist.
	ErrUnauthorizedUser = errors.New("telegram user not in allowlist")
	// ErrEmptyUpdate is returned when a Telegram update contains no actionable message.
	ErrEmptyUpdate = errors.New("telegram update has no message")
)

// Update models the subset of a Telegram Bot API webhook update needed for signal normalization.
type Update struct {
	UpdateID      int64    `json:"update_id"`
	Message       *Message `json:"message,omitempty"`
	EditedMessage *Message `json:"edited_message,omitempty"`
}

// Message models an inbound Telegram message (free-form natural language, no slash-command lock-in).
type Message struct {
	MessageID      int64     `json:"message_id"`
	Date           int64     `json:"date"`
	From           *User     `json:"from,omitempty"`
	Chat           Chat      `json:"chat"`
	Text           string    `json:"text,omitempty"`
	Caption        string    `json:"caption,omitempty"`
	Document       *Document `json:"document,omitempty"`
	ReplyToMessage *Message  `json:"reply_to_message,omitempty"`
}

// User identifies the Telegram sender.
type User struct {
	ID       int64  `json:"id"`
	IsBot    bool   `json:"is_bot,omitempty"`
	Username string `json:"username,omitempty"`
}

const (
	maxQuotedReplyBytes = 1000
	quotedTruncSuffix   = "…[truncated]"
)

func truncateQuotedUTF8(text string, maxBytes int) string {
	text = strings.TrimSpace(text)
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	if maxBytes <= len(quotedTruncSuffix) {
		end := maxBytes
		for end > 0 && !utf8.RuneStart(text[end]) {
			end--
		}
		return text[:end]
	}
	end := maxBytes - len(quotedTruncSuffix)
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return strings.TrimRight(text[:end], " \t\n\r") + quotedTruncSuffix
}

// extractReplyTo pulls bounded, non-recursive quote-reply context from a Telegram reply_to_message.
func extractReplyTo(reply *Message) (string, map[string]any) {
	if reply == nil {
		return "", nil
	}
	replyToID := ""
	if reply.MessageID > 0 {
		replyToID = strconv.FormatInt(reply.MessageID, 10)
	}
	quotedText := strings.TrimSpace(reply.Text)
	if quotedText == "" {
		quotedText = strings.TrimSpace(reply.Caption)
	}
	if replyToID == "" && quotedText == "" {
		return "", nil
	}
	info := make(map[string]any, 5)
	if reply.MessageID > 0 {
		info["message_id"] = reply.MessageID
	}
	if quotedText != "" {
		info["text"] = truncateQuotedUTF8(quotedText, maxQuotedReplyBytes)
	}
	if reply.From != nil {
		info["from_bot"] = reply.From.IsBot
		if reply.From.ID != 0 {
			info["from_user_id"] = reply.From.ID
		}
		if reply.From.Username != "" {
			info["from_username"] = reply.From.Username
		}
	}
	return replyToID, info
}

// Chat identifies the Telegram chat target for replies.
type Chat struct {
	ID   int64  `json:"id"`
	Type string `json:"type,omitempty"`
}

// Document represents an attached file reference.
type Document struct {
	FileID   string `json:"file_id"`
	FileName string `json:"file_name,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
}

// Adapter normalizes Telegram updates into channel-agnostic contracts.Signal envelopes.
type Adapter struct {
	AllowedUserIDs map[int64]bool
	WebhookSecret  string
}

// NewAdapter builds a Telegram emitter enforcing an explicit user allowlist.
func NewAdapter(allowedUserIDs []int64, webhookSecret string) *Adapter {
	allow := make(map[int64]bool, len(allowedUserIDs))
	for _, id := range allowedUserIDs {
		allow[id] = true
	}
	return &Adapter{
		AllowedUserIDs: allow,
		WebhookSecret:  webhookSecret,
	}
}

// Normalize converts a Telegram Update into a contracts.Signal.
func (a *Adapter) Normalize(update Update) (contracts.Signal, error) {
	if update.UpdateID == 0 {
		return contracts.Signal{}, errors.New("telegram update_id is required")
	}
	msg := update.Message
	edited := false
	if msg == nil {
		msg = update.EditedMessage
		edited = msg != nil
	}
	if msg == nil {
		return contracts.Signal{}, ErrEmptyUpdate
	}
	if msg.From == nil {
		return contracts.Signal{}, ErrUnauthorizedUser
	}
	if len(a.AllowedUserIDs) > 0 && !a.AllowedUserIDs[msg.From.ID] {
		return contracts.Signal{}, fmt.Errorf("%w: %d", ErrUnauthorizedUser, msg.From.ID)
	}

	text := strings.TrimSpace(msg.Text)
	if text == "" {
		text = strings.TrimSpace(msg.Caption)
	}

	emittedAt := time.Now().UTC()
	if msg.Date > 0 {
		emittedAt = time.Unix(msg.Date, 0).UTC()
	}

	payloadMap := map[string]any{
		"message_id": msg.MessageID,
		"chat_id":    msg.Chat.ID,
		"chat_type":  msg.Chat.Type,
		"text":       text,
		"edited":     edited,
	}
	replyToID, replyInfo := extractReplyTo(msg.ReplyToMessage)
	if replyToID != "" {
		payloadMap["reply_to_id"] = replyToID
	}
	if len(replyInfo) > 0 {
		payloadMap["reply_to"] = replyInfo
	}
	if msg.Document != nil {
		payloadMap["attachments"] = []map[string]string{
			{
				"name":      msg.Document.FileName,
				"file_id":   msg.Document.FileID,
				"mime_type": msg.Document.MimeType,
			},
		}
	}
	rawPayload, err := json.Marshal(payloadMap)
	if err != nil {
		return contracts.Signal{}, fmt.Errorf("marshal telegram payload: %w", err)
	}

	actor := "telegram:" + strconv.FormatInt(msg.From.ID, 10)
	if msg.From.Username != "" {
		actor = "telegram:" + msg.From.Username
	}

	return contracts.Signal{
		SchemaVersion: "1",
		Source:        "telegram",
		EventID:       fmt.Sprintf("tg-%d", update.UpdateID),
		EmittedAt:     emittedAt,
		Actor:         actor,
		ReplyTarget: &contracts.ReplyTarget{
			Channel: "telegram",
			Address: strconv.FormatInt(msg.Chat.ID, 10),
		},
		ReplyToID: replyToID,
		Kind:      "message",
		Payload:   rawPayload,
	}, nil
}

// HTTPHandler serves a Telegram webhook endpoint that normalizes updates and submits them to sink.
func (a *Adapter) HTTPHandler(sink emitters.Sink) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if a.WebhookSecret != "" {
			got := r.Header.Get("X-Telegram-Bot-Api-Secret-Token")
			if subtle.ConstantTimeCompare([]byte(got), []byte(a.WebhookSecret)) != 1 {
				http.Error(w, "invalid webhook secret", http.StatusUnauthorized)
				return
			}
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		var upd Update
		if err := json.Unmarshal(body, &upd); err != nil {
			http.Error(w, "invalid update json", http.StatusBadRequest)
			return
		}

		sig, err := a.Normalize(upd)
		if errors.Is(err, ErrUnauthorizedUser) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if errors.Is(err, ErrEmptyUpdate) {
			w.WriteHeader(http.StatusOK)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		inserted, err := sink.Submit(r.Context(), sig)
		if err != nil {
			http.Error(w, "failed to submit signal", http.StatusBadGateway)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"event_id": sig.EventID,
			"inserted": inserted,
		})
	})
}
