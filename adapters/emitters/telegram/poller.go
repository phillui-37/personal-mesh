package telegram

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// OffsetFilePath returns a bot-namespaced checkpoint path inside stateDir so switching
// Telegram bots or accounts never reuses a higher update_id cursor from another bot.
func OffsetFilePath(stateDir, accountID, token string) string {
	dir := strings.TrimSpace(stateDir)
	if dir == "" {
		return ""
	}
	acct := strings.TrimSpace(accountID)
	if acct == "" {
		acct = "bot"
	}
	var safeAcct strings.Builder
	for _, r := range acct {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			safeAcct.WriteRune(r)
		}
	}
	if safeAcct.Len() == 0 {
		safeAcct.WriteString("bot")
	}
	sum := sha256.Sum256([]byte(acct + ":" + strings.TrimSpace(token)))
	return filepath.Join(dir, fmt.Sprintf("telegram_offset_%s_%s.txt", safeAcct.String(), hex.EncodeToString(sum[:6])))
}

// ChannelIngestor accepts normalized canonical channel messages and returns nil ONLY
// after durable database commit. Poller advances its offset strictly after ingest succeeds.
type ChannelIngestor func(ctx context.Context, msg contracts.ChannelMessage) error

// BotCommand defines one Telegram slash-command entry registered via setMyCommands.
type BotCommand struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

// PollerConfig configures outbound-only Telegram Bot API long-polling (zero inbound ports).
type PollerConfig struct {
	APIBase        string
	Token          string
	AccountID      string
	AllowedUserIDs []int64
	PollTimeout    time.Duration
	OffsetFile     string
	Commands       []BotCommand
	HTTPClient     *http.Client
	Logger         *slog.Logger
}

// Poller fetches Telegram updates via getUpdates long-polling, enforces AllowedUserIDs
// fail-closed, commits each allowed message through ChannelIngestor, and persists the
// durable update offset only after commit.
type Poller struct {
	apiBase    string
	token      string
	accountID  string
	allowed    map[int64]bool
	timeoutSec int
	offsetFile string
	commands   []BotCommand
	client     *http.Client
	logger     *slog.Logger
	ingestor   ChannelIngestor
	offset     int64
}

type getUpdatesResponse struct {
	OK          bool         `json:"ok"`
	Description string       `json:"description,omitempty"`
	Result      []PollUpdate `json:"result"`
}

// PollUpdate extends Update with optional CallbackQuery and MessageReaction updates.
type PollUpdate struct {
	UpdateID        int64                   `json:"update_id"`
	Message         *Message                `json:"message,omitempty"`
	EditedMessage   *Message                `json:"edited_message,omitempty"`
	CallbackQuery   *CallbackQuery          `json:"callback_query,omitempty"`
	MessageReaction *MessageReactionUpdated `json:"message_reaction,omitempty"`
}

// CallbackQuery represents an inline keyboard button press (e.g. approve/reject).
type CallbackQuery struct {
	ID      string   `json:"id"`
	From    *User    `json:"from,omitempty"`
	Message *Message `json:"message,omitempty"`
	Data    string   `json:"data,omitempty"`
}

// NewPoller validates cfg (failing closed if token or AllowedUserIDs are missing).
func NewPoller(cfg PollerConfig, ingestor ChannelIngestor) (*Poller, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("telegram poller token is required")
	}
	if len(cfg.AllowedUserIDs) == 0 {
		return nil, errors.New("telegram poller requires at least one allowed_user_id (fail-closed)")
	}
	if ingestor == nil {
		return nil, errors.New("telegram poller ingestor is required")
	}
	apiBase := strings.TrimRight(strings.TrimSpace(cfg.APIBase), "/")
	if apiBase == "" {
		apiBase = "https://api.telegram.org"
	}
	accountID := strings.TrimSpace(cfg.AccountID)
	if accountID == "" {
		accountID = "bot"
	}
	timeoutSec := int(cfg.PollTimeout.Seconds())
	if timeoutSec <= 0 {
		timeoutSec = 25
	}
	if timeoutSec > 50 {
		timeoutSec = 50
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: time.Duration(timeoutSec+15) * time.Second}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	allowed := make(map[int64]bool, len(cfg.AllowedUserIDs))
	for _, id := range cfg.AllowedUserIDs {
		if id > 0 {
			allowed[id] = true
		}
	}
	if len(allowed) == 0 {
		return nil, errors.New("telegram poller requires positive allowed_user_ids")
	}
	p := &Poller{
		apiBase:    apiBase,
		token:      strings.TrimSpace(cfg.Token),
		accountID:  accountID,
		allowed:    allowed,
		timeoutSec: timeoutSec,
		offsetFile: strings.TrimSpace(cfg.OffsetFile),
		commands:   append([]BotCommand(nil), cfg.Commands...),
		client:     client,
		logger:     logger,
		ingestor:   ingestor,
	}
	if p.offsetFile != "" {
		if raw, err := os.ReadFile(p.offsetFile); err == nil {
			if parsed, perr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); perr == nil && parsed > 0 {
				p.offset = parsed
			}
		}
	}
	return p, nil
}

// Offset returns the next Telegram update_id offset that will be requested.
func (p *Poller) Offset() int64 {
	return p.offset
}

// SyncCommands registers the configured slash commands via Telegram Bot API setMyCommands
// so typing "/" in Telegram shows the interactive command menu.
func (p *Poller) SyncCommands(ctx context.Context) error {
	if len(p.commands) == 0 {
		return nil
	}
	payload, err := json.Marshal(struct {
		Commands []BotCommand `json:"commands"`
	}{Commands: p.commands})
	if err != nil {
		return fmt.Errorf("marshal telegram setMyCommands: %w", err)
	}
	url := fmt.Sprintf("%s/bot%s/setMyCommands", p.apiBase, p.token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build telegram setMyCommands request: %s", p.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("telegram setMyCommands request: %s", p.redact(err.Error()))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read telegram setMyCommands response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram setMyCommands HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		OK          bool   `json:"ok"`
		Description string `json:"description,omitempty"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("decode telegram setMyCommands: %w", err)
	}
	if !parsed.OK {
		return fmt.Errorf("telegram setMyCommands not ok: %s", p.redact(parsed.Description))
	}
	return nil
}

// Run polls Telegram until ctx is cancelled, backing off cleanly on transient network errors.
func (p *Poller) Run(ctx context.Context) error {
	if len(p.commands) > 0 {
		go func() {
			syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := p.SyncCommands(syncCtx); err != nil {
				p.logger.Warn("telegram setMyCommands failed", "error", p.redact(err.Error()))
			} else {
				p.logger.Info("telegram bot commands synced", "count", len(p.commands))
			}
		}()
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := p.PollOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			p.logger.Warn("telegram poll failed", "error", p.redact(err.Error()), "retry_in", backoff.String())
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
	}
}

const telegramAllowedUpdatesParam = "%5B%22message%22%2C%22edited_message%22%2C%22callback_query%22%2C%22message_reaction%22%5D"

// PollOnce performs one getUpdates round-trip, ingests each allowed update durably,
// and advances the persisted offset only through updates that committed cleanly.
func (p *Poller) PollOnce(ctx context.Context) (int, error) {
	url := fmt.Sprintf("%s/bot%s/getUpdates?timeout=%d&allowed_updates=%s", p.apiBase, p.token, p.timeoutSec, telegramAllowedUpdatesParam)
	if p.offset > 0 {
		url += fmt.Sprintf("&offset=%d", p.offset)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("telegram getUpdates request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return 0, fmt.Errorf("read telegram getUpdates response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("telegram getUpdates HTTP %d", resp.StatusCode)
	}
	var parsed getUpdatesResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return 0, fmt.Errorf("decode telegram getUpdates: %w", err)
	}
	if !parsed.OK {
		return 0, fmt.Errorf("telegram getUpdates not ok: %s", parsed.Description)
	}

	ingested := 0
	for _, upd := range parsed.Result {
		if upd.UpdateID <= 0 {
			continue
		}
		msg, ok := p.toChannelMessage(upd)
		if ok {
			if err := p.ingestor(ctx, msg); err != nil {
				// Stop immediately without advancing offset past the uncommitted update (zero loss).
				return ingested, fmt.Errorf("ingest telegram update %d: %w", upd.UpdateID, err)
			}
			ingested++
			if upd.CallbackQuery != nil {
				p.answerCallbackQuery(ctx, upd.CallbackQuery.ID)
			}
		}
		nextOffset := upd.UpdateID + 1
		if nextOffset > p.offset {
			if err := p.saveOffset(nextOffset); err != nil {
				// Do not publish the new in-memory offset if durable persistence failed.
				return ingested, fmt.Errorf("persist telegram offset %d: %w", nextOffset, err)
			}
			p.offset = nextOffset
		}
	}
	return ingested, nil
}

func (p *Poller) toChannelMessage(upd PollUpdate) (contracts.ChannelMessage, bool) {
	if upd.CallbackQuery != nil {
		cq := upd.CallbackQuery
		if cq.From == nil || !p.allowed[cq.From.ID] {
			p.logger.Warn("ignored unauthorized telegram callback", "update_id", upd.UpdateID)
			return contracts.ChannelMessage{}, false
		}
		chatID := cq.From.ID
		isDirect := cq.Message != nil && strings.EqualFold(cq.Message.Chat.Type, "private")
		if cq.Message != nil && cq.Message.Chat.ID != 0 {
			chatID = cq.Message.Chat.ID
		}
		return contracts.ChannelMessage{
			Provider:       "telegram",
			AccountID:      p.accountID,
			SourceEventID:  fmt.Sprintf("tg-%d", upd.UpdateID),
			PrincipalID:    strconv.FormatInt(cq.From.ID, 10),
			EventKind:      contracts.EventApproval,
			ConversationID: fmt.Sprintf("telegram:%s:%d", p.accountID, chatID),
			ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: strconv.FormatInt(chatID, 10)},
			Text:           strings.TrimSpace(cq.Data),
			IsDirect:       isDirect,
			Metadata:       map[string]any{"callback_query_id": cq.ID, "chat_id": chatID, "user_id": cq.From.ID},
			EmittedAt:      time.Now().UTC(),
		}, true
	}

	if upd.MessageReaction != nil {
		mr := upd.MessageReaction
		if mr.User == nil || !p.allowed[mr.User.ID] {
			p.logger.Warn("ignored unauthorized telegram message_reaction", "update_id", upd.UpdateID)
			return contracts.ChannelMessage{}, false
		}
		addedEmojis, allNewEmojis, addedCustom := diffAddedReactions(mr.OldReaction, mr.NewReaction)
		if len(addedEmojis) == 0 && len(addedCustom) == 0 {
			// Reaction removal or non-actionable change: ignore cleanly.
			return contracts.ChannelMessage{}, false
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
		return contracts.ChannelMessage{
			Provider:       "telegram",
			AccountID:      p.accountID,
			SourceEventID:  fmt.Sprintf("tg-%d", upd.UpdateID),
			PrincipalID:    strconv.FormatInt(mr.User.ID, 10),
			EventKind:      contracts.EventReaction,
			ConversationID: fmt.Sprintf("telegram:%s:%s", p.accountID, chatAddr),
			ReplyToID:      strconv.FormatInt(mr.MessageID, 10),
			ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: chatAddr},
			Text:           text,
			IsDirect:       isDirect,
			Metadata: map[string]any{
				"message_id": mr.MessageID,
				"chat_id":    mr.Chat.ID,
				"chat_type":  mr.Chat.Type,
				"user_id":    mr.User.ID,
				"username":   mr.User.Username,
				"reaction":   reactionMeta,
			},
			EmittedAt: emittedAt,
		}, true
	}

	msg := upd.Message
	evKind := contracts.EventMessage
	if msg == nil && upd.EditedMessage != nil {
		msg = upd.EditedMessage
		evKind = contracts.EventEdit
	}
	if msg == nil {
		return contracts.ChannelMessage{}, false
	}
	if msg.From == nil || !p.allowed[msg.From.ID] {
		p.logger.Warn("ignored unauthorized telegram message", "update_id", upd.UpdateID)
		return contracts.ChannelMessage{}, false
	}

	text := strings.TrimSpace(msg.Text)
	if text == "" {
		text = strings.TrimSpace(msg.Caption)
	}
	attachments, mediaMeta, fallbackText := extractMedia(msg)
	if text == "" && fallbackText != "" {
		text = fallbackText
	}
	if text == "" && len(attachments) == 0 {
		return contracts.ChannelMessage{}, false
	}

	emittedAt := time.Now().UTC()
	if msg.Date > 0 {
		emittedAt = time.Unix(msg.Date, 0).UTC()
	}

	chatAddr := strconv.FormatInt(msg.Chat.ID, 10)
	isDirect := msg.Chat.Type == "" || msg.Chat.Type == "private"
	replyToID, replyInfo := extractReplyTo(msg.ReplyToMessage)
	meta := map[string]any{
		"message_id": msg.MessageID,
		"chat_id":    msg.Chat.ID,
		"chat_type":  msg.Chat.Type,
		"user_id":    msg.From.ID,
		"username":   msg.From.Username,
	}
	if len(replyInfo) > 0 {
		meta["reply_to"] = replyInfo
	}
	if len(mediaMeta) > 0 {
		meta["media"] = mediaMeta
	}
	return contracts.ChannelMessage{
		Provider:       "telegram",
		AccountID:      p.accountID,
		SourceEventID:  fmt.Sprintf("tg-%d", upd.UpdateID),
		PrincipalID:    strconv.FormatInt(msg.From.ID, 10),
		EventKind:      evKind,
		ConversationID: fmt.Sprintf("telegram:%s:%s", p.accountID, chatAddr),
		ReplyToID:      replyToID,
		ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: chatAddr},
		Text:           text,
		IsDirect:       isDirect,
		Attachments:    attachments,
		Metadata:       meta,
		EmittedAt:      emittedAt,
	}, true
}

func (p *Poller) answerCallbackQuery(ctx context.Context, callbackQueryID string) {
	if strings.TrimSpace(callbackQueryID) == "" {
		return
	}
	payload, err := json.Marshal(struct {
		CallbackQueryID string `json:"callback_query_id"`
	}{CallbackQueryID: callbackQueryID})
	if err != nil {
		p.logger.Warn("marshal telegram answerCallbackQuery failed", "error", p.redact(err.Error()))
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	endpoint := fmt.Sprintf("%s/bot%s/answerCallbackQuery", p.apiBase, p.token)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		p.logger.Warn("build telegram answerCallbackQuery request failed", "error", p.redact(err.Error()))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		p.logger.Warn("telegram answerCallbackQuery request failed", "error", p.redact(err.Error()))
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		p.logger.Warn("read telegram answerCallbackQuery response failed", "error", p.redact(err.Error()))
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		p.logger.Warn("telegram answerCallbackQuery returned non-2xx", "status", resp.StatusCode, "body", p.redact(strings.TrimSpace(string(body))))
		return
	}
	var parsed struct {
		OK          bool   `json:"ok"`
		Description string `json:"description,omitempty"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		p.logger.Warn("decode telegram answerCallbackQuery response failed", "error", p.redact(err.Error()))
		return
	}
	if !parsed.OK {
		p.logger.Warn("telegram answerCallbackQuery not ok", "description", p.redact(parsed.Description))
		return
	}
}

func (p *Poller) saveOffset(offset int64) error {
	if p.offsetFile == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p.offsetFile), 0700); err != nil {
		return err
	}
	tmp := p.offsetFile + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(offset, 10)+"\n"), 0600); err != nil {
		return err
	}
	return os.Rename(tmp, p.offsetFile)
}

func (p *Poller) redact(s string) string {
	if p.token == "" {
		return s
	}
	return strings.ReplaceAll(s, p.token, "[redacted]")
}
