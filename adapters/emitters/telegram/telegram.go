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
	UpdateID        int64                   `json:"update_id"`
	Message         *Message                `json:"message,omitempty"`
	EditedMessage   *Message                `json:"edited_message,omitempty"`
	MessageReaction *MessageReactionUpdated `json:"message_reaction,omitempty"`
}

// ReactionType models a single Telegram message reaction entry.
type ReactionType struct {
	Type          string `json:"type"` // "emoji" | "custom_emoji" | "paid"
	Emoji         string `json:"emoji,omitempty"`
	CustomEmojiID string `json:"custom_emoji_id,omitempty"`
}

// MessageReactionUpdated models a Telegram message_reaction update.
type MessageReactionUpdated struct {
	Chat        Chat           `json:"chat"`
	MessageID   int64          `json:"message_id"`
	User        *User          `json:"user,omitempty"`
	ActorChat   *Chat          `json:"actor_chat,omitempty"`
	Date        int64          `json:"date"`
	OldReaction []ReactionType `json:"old_reaction"`
	NewReaction []ReactionType `json:"new_reaction"`
}

func diffAddedReactions(oldList, newList []ReactionType) (addedEmojis []string, allNewEmojis []string, addedCustomIDs []string) {
	oldEmoji := make(map[string]bool, len(oldList))
	oldCustom := make(map[string]bool, len(oldList))
	for _, r := range oldList {
		if r.Type == "emoji" && strings.TrimSpace(r.Emoji) != "" {
			oldEmoji[strings.TrimSpace(r.Emoji)] = true
		} else if r.Type == "custom_emoji" && strings.TrimSpace(r.CustomEmojiID) != "" {
			oldCustom[strings.TrimSpace(r.CustomEmojiID)] = true
		}
	}
	seenAdded := make(map[string]bool)
	seenNew := make(map[string]bool)
	seenCustom := make(map[string]bool)
	for _, r := range newList {
		switch r.Type {
		case "emoji":
			em := strings.TrimSpace(r.Emoji)
			if em == "" {
				continue
			}
			if !seenNew[em] {
				seenNew[em] = true
				allNewEmojis = append(allNewEmojis, em)
			}
			if !oldEmoji[em] && !seenAdded[em] {
				seenAdded[em] = true
				addedEmojis = append(addedEmojis, em)
			}
		case "custom_emoji":
			cid := strings.TrimSpace(r.CustomEmojiID)
			if cid != "" && !oldCustom[cid] && !seenCustom[cid] {
				seenCustom[cid] = true
				addedCustomIDs = append(addedCustomIDs, cid)
			}
		}
	}
	return addedEmojis, allNewEmojis, addedCustomIDs
}

// Message models an inbound Telegram message (free-form natural language, no slash-command lock-in).
type Message struct {
	MessageID      int64       `json:"message_id"`
	Date           int64       `json:"date"`
	From           *User       `json:"from,omitempty"`
	Chat           Chat        `json:"chat"`
	Text           string      `json:"text,omitempty"`
	Caption        string      `json:"caption,omitempty"`
	Document       *Document   `json:"document,omitempty"`
	Photo          []PhotoSize `json:"photo,omitempty"`
	Sticker        *Sticker    `json:"sticker,omitempty"`
	Animation      *Animation  `json:"animation,omitempty"`
	ReplyToMessage *Message    `json:"reply_to_message,omitempty"`
}

// PhotoSize represents one resolution variant of a Telegram photo or thumbnail.
type PhotoSize struct {
	FileID   string `json:"file_id"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	FileSize int64  `json:"file_size,omitempty"`
}

// Sticker represents a Telegram sticker attachment.
type Sticker struct {
	FileID     string     `json:"file_id"`
	Emoji      string     `json:"emoji,omitempty"`
	SetName    string     `json:"set_name,omitempty"`
	IsAnimated bool       `json:"is_animated,omitempty"`
	IsVideo    bool       `json:"is_video,omitempty"`
	Width      int        `json:"width,omitempty"`
	Height     int        `json:"height,omitempty"`
	Thumbnail  *PhotoSize `json:"thumbnail,omitempty"`
}

// Animation represents a Telegram GIF / animation attachment.
type Animation struct {
	FileID    string     `json:"file_id"`
	FileName  string     `json:"file_name,omitempty"`
	MimeType  string     `json:"mime_type,omitempty"`
	Width     int        `json:"width,omitempty"`
	Height    int        `json:"height,omitempty"`
	Thumbnail *PhotoSize `json:"thumbnail,omitempty"`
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
	_, replyMedia, _ := extractMedia(reply)
	if replyToID == "" && quotedText == "" && len(replyMedia) == 0 {
		return "", nil
	}
	info := make(map[string]any, 6)
	if reply.MessageID > 0 {
		info["message_id"] = reply.MessageID
	}
	if quotedText != "" {
		info["text"] = truncateQuotedUTF8(quotedText, maxQuotedReplyBytes)
	}
	if len(replyMedia) > 0 {
		info["media"] = replyMedia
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

func largestPhoto(photos []PhotoSize) *PhotoSize {
	if len(photos) == 0 {
		return nil
	}
	best := &photos[0]
	bestScore := int64(best.Width) * int64(best.Height)
	for i := 1; i < len(photos); i++ {
		p := &photos[i]
		score := int64(p.Width) * int64(p.Height)
		if score > bestScore || (score == bestScore && p.FileSize > best.FileSize) {
			best = p
			bestScore = score
		}
	}
	if strings.TrimSpace(best.FileID) == "" {
		return nil
	}
	return best
}

// extractMedia extracts normalized attachment refs, media metadata, and a fallback text
// placeholder when an inbound Telegram message carries a sticker, photo, animation, or document.
func extractMedia(msg *Message) (attachments []contracts.AttachmentRef, mediaMeta map[string]any, fallbackText string) {
	if msg == nil {
		return nil, nil, ""
	}
	if msg.Document != nil && strings.TrimSpace(msg.Document.FileID) != "" {
		attachments = append(attachments, contracts.AttachmentRef{
			ID:       msg.Document.FileID,
			Filename: msg.Document.FileName,
			MimeType: msg.Document.MimeType,
		})
	}
	if best := largestPhoto(msg.Photo); best != nil {
		attachments = append(attachments, contracts.AttachmentRef{
			ID:        best.FileID,
			Filename:  "photo.jpg",
			MimeType: "image/jpeg",
			Size:     best.FileSize,
		})
		mediaMeta = map[string]any{
			"kind":    "photo",
			"file_id": best.FileID,
			"width":   best.Width,
			"height":  best.Height,
		}
		fallbackText = "[photo]"
		return attachments, mediaMeta, fallbackText
	}
	if msg.Sticker != nil && strings.TrimSpace(msg.Sticker.FileID) != "" {
		st := msg.Sticker
		mime := "image/webp"
		fname := "sticker.webp"
		if st.IsAnimated {
			mime = "application/x-tgsticker"
			fname = "sticker.tgs"
		} else if st.IsVideo {
			mime = "video/webm"
			fname = "sticker.webm"
		}
		attachments = append(attachments, contracts.AttachmentRef{
			ID:       st.FileID,
			Filename: fname,
			MimeType: mime,
		})
		mediaMeta = map[string]any{
			"kind":        "sticker",
			"file_id":     st.FileID,
			"emoji":       st.Emoji,
			"set_name":    st.SetName,
			"is_animated": st.IsAnimated,
			"is_video":    st.IsVideo,
			"width":       st.Width,
			"height":      st.Height,
		}
		if st.Thumbnail != nil && strings.TrimSpace(st.Thumbnail.FileID) != "" {
			mediaMeta["thumbnail_file_id"] = st.Thumbnail.FileID
		}
		switch {
		case strings.TrimSpace(st.Emoji) != "" && strings.TrimSpace(st.SetName) != "":
			fallbackText = fmt.Sprintf("[sticker: %s (pack: %s)]", strings.TrimSpace(st.Emoji), strings.TrimSpace(st.SetName))
		case strings.TrimSpace(st.Emoji) != "":
			fallbackText = fmt.Sprintf("[sticker: %s]", strings.TrimSpace(st.Emoji))
		case strings.TrimSpace(st.SetName) != "":
			fallbackText = fmt.Sprintf("[sticker (pack: %s)]", strings.TrimSpace(st.SetName))
		default:
			fallbackText = "[sticker]"
		}
		return attachments, mediaMeta, fallbackText
	}
	if msg.Animation != nil && strings.TrimSpace(msg.Animation.FileID) != "" {
		anim := msg.Animation
		mime := strings.TrimSpace(anim.MimeType)
		if mime == "" {
			mime = "video/mp4"
		}
		attachments = append(attachments, contracts.AttachmentRef{
			ID:       anim.FileID,
			Filename: anim.FileName,
			MimeType: mime,
		})
		mediaMeta = map[string]any{
			"kind":      "animation",
			"file_id":   anim.FileID,
			"mime_type": mime,
			"width":     anim.Width,
			"height":    anim.Height,
		}
		if anim.Thumbnail != nil && strings.TrimSpace(anim.Thumbnail.FileID) != "" {
			mediaMeta["thumbnail_file_id"] = anim.Thumbnail.FileID
		}
		fallbackText = "[animation]"
		return attachments, mediaMeta, fallbackText
	}
	return attachments, nil, ""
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
	if mr := update.MessageReaction; mr != nil {
		if mr.User == nil {
			return contracts.Signal{}, ErrUnauthorizedUser
		}
		if len(a.AllowedUserIDs) > 0 && !a.AllowedUserIDs[mr.User.ID] {
			return contracts.Signal{}, fmt.Errorf("%w: %d", ErrUnauthorizedUser, mr.User.ID)
		}
		addedEmojis, allNewEmojis, addedCustom := diffAddedReactions(mr.OldReaction, mr.NewReaction)
		if len(addedEmojis) == 0 && len(addedCustom) == 0 {
			return contracts.Signal{}, ErrEmptyUpdate
		}
		emittedAt := time.Now().UTC()
		if mr.Date > 0 {
			emittedAt = time.Unix(mr.Date, 0).UTC()
		}
		text := "[reaction]"
		if len(addedEmojis) > 0 {
			text = fmt.Sprintf("[reaction: %s]", strings.Join(addedEmojis, " "))
		} else if len(addedCustom) > 0 {
			text = "[reaction: custom_emoji]"
		}
		chatAddr := strconv.FormatInt(mr.Chat.ID, 10)
		isDirect := mr.Chat.Type == "" || mr.Chat.Type == "private"
		reactionMeta := map[string]any{
			"message_id":   mr.MessageID,
			"added_emojis": addedEmojis,
			"new_emojis":   allNewEmojis,
		}
		if len(addedCustom) > 0 {
			reactionMeta["added_custom_emoji_ids"] = addedCustom
		}
		payloadMap := map[string]any{
			"provider":        "telegram",
			"account_id":      "default",
			"event_kind":      contracts.EventReaction,
			"conversation_id": fmt.Sprintf("telegram:default:%s", chatAddr),
			"is_direct":       isDirect,
			"text":            text,
			"metadata": map[string]any{
				"message_id": mr.MessageID,
				"chat_id":    mr.Chat.ID,
				"chat_type":  mr.Chat.Type,
				"user_id":    mr.User.ID,
				"username":   mr.User.Username,
				"reaction":   reactionMeta,
			},
		}
		rawPayload, err := json.Marshal(payloadMap)
		if err != nil {
			return contracts.Signal{}, fmt.Errorf("marshal telegram reaction payload: %w", err)
		}
		prio := contracts.PriorityInteractive
		return contracts.Signal{
			SchemaVersion:  "1",
			Source:         "telegram:default",
			EventID:        fmt.Sprintf("tg-%d", update.UpdateID),
			EmittedAt:      emittedAt,
			Actor:          strconv.FormatInt(mr.User.ID, 10),
			ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: chatAddr},
			Kind:           "telegram.reaction",
			Payload:        rawPayload,
			Priority:       &prio,
			Lane:           contracts.LaneInteractive,
			Provider:       "telegram",
			AccountID:      "default",
			ConversationID: fmt.Sprintf("telegram:default:%s", chatAddr),
			ReplyToID:      strconv.FormatInt(mr.MessageID, 10),
			EventKind:      contracts.EventReaction,
			IsDirect:       &isDirect,
		}, nil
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
	attachments, mediaMeta, fallbackText := extractMedia(msg)
	if text == "" && fallbackText != "" {
		text = fallbackText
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
	if len(mediaMeta) > 0 {
		payloadMap["media"] = mediaMeta
	}
	if len(attachments) > 0 {
		attList := make([]map[string]string, 0, len(attachments))
		for _, att := range attachments {
			attList = append(attList, map[string]string{
				"name":      att.Filename,
				"file_id":   att.ID,
				"mime_type": att.MimeType,
			})
		}
		payloadMap["attachments"] = attList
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
