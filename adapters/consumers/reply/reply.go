package reply

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/adapters/consumers"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	EmailConsumerName = "reply.email"
	TelegramConsumerName = "reply.telegram"
	WebhookConsumerName  = "reply.webhook"
)

// QuietHours defines a daily window (HH:MM to HH:MM) in an IANA timezone (default UTC)
// during which non-urgent replies are deferred or dropped according to QuietPolicy.
type QuietHours struct {
	Start    string // e.g. "23:00"
	End      string // e.g. "07:00"
	Timezone string // IANA timezone, e.g. "Asia/Hong_Kong"; empty defaults to UTC
}

// ActiveAt reports whether timestamp t falls inside the configured quiet hours window.
func (q QuietHours) ActiveAt(t time.Time) (bool, error) {
	if strings.TrimSpace(q.Start) == "" || strings.TrimSpace(q.End) == "" {
		return false, nil
	}
	startMin, err := parseClockMinutes(q.Start)
	if err != nil {
		return false, err
	}
	endMin, err := parseClockMinutes(q.End)
	if err != nil {
		return false, err
	}
	if startMin == endMin {
		return false, nil
	}
	loc := time.UTC
	if tz := strings.TrimSpace(q.Timezone); tz != "" && !strings.EqualFold(tz, "UTC") {
		loaded, lerr := time.LoadLocation(tz)
		if lerr != nil {
			return false, fmt.Errorf("invalid quiet hours timezone %q: %w", tz, lerr)
		}
		loc = loaded
	}
	local := t.In(loc)
	curMin := local.Hour()*60 + local.Minute()
	if startMin < endMin {
		return curMin >= startMin && curMin < endMin, nil
	}
	// Overnight wrap (e.g. 23:00 -> 07:00).
	return curMin >= startMin || curMin < endMin, nil
}

// AllowedTelegramReactionEmojis lists Telegram Bot API's standard reaction emoji whitelist.
var allowedTelegramReactionEmojiSet = map[string]struct{}{
	"👍": {}, "👎": {}, "❤️": {}, "🔥": {}, "🥰": {}, "👏": {}, "😁": {}, "🤔": {},
	"🤯": {}, "😱": {}, "🤬": {}, "😢": {}, "🎉": {}, "🤩": {}, "🤮": {}, "💩": {},
	"🙏": {}, "👌": {}, "🕊": {}, "🤡": {}, "🥱": {}, "🥴": {}, "😍": {}, "🐳": {},
	"❤️‍🔥": {}, "🌚": {}, "🌭": {}, "💯": {}, "🤣": {}, "⚡": {}, "🍌": {}, "🏆": {},
	"💔": {}, "🤨": {}, "😐": {}, "🍓": {}, "🍾": {}, "💋": {}, "🖕": {}, "😈": {},
	"😴": {}, "😭": {}, "🤓": {}, "👻": {}, "👨‍💻": {}, "👀": {}, "🎃": {}, "🙈": {},
	"😇": {}, "😨": {}, "🤝": {}, "✍️": {}, "🤗": {}, "🫡": {}, "🎅": {}, "🎄": {},
	"☃️": {}, "💅": {}, "🤪": {}, "🗿": {}, "🆒": {}, "💘": {}, "🙉": {}, "🦄": {},
	"😘": {}, "💊": {}, "🙊": {}, "😎": {}, "👾": {}, "🤷‍♂️": {}, "🤷": {}, "🤷‍♀️": {},
	"😡": {},
}

// IsAllowedTelegramReactionEmoji reports whether emoji is in Telegram Bot API's standard reaction whitelist.
func IsAllowedTelegramReactionEmoji(emoji string) bool {
	_, ok := allowedTelegramReactionEmojiSet[strings.TrimSpace(emoji)]
	return ok
}

func parseClockMinutes(hhmm string) (int, error) {
	parts := strings.Split(strings.TrimSpace(hhmm), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid HH:MM quiet hours value %q", hhmm)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil || h < 0 || h > 23 {
		return 0, fmt.Errorf("invalid hour in %q", hhmm)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil || m < 0 || m > 59 {
		return 0, fmt.Errorf("invalid minute in %q", hhmm)
	}
	return h*60 + m, nil
}

// Config configures a reply delivery consumer (reply.telegram or reply.webhook).
type Config struct {
	ConsumerName      string
	TelegramAPIBase   string
	TelegramToken     string
	AllowedMediaDir   string
	AllowedStickerDir string
	WebhookURL        string
	WebhookToken      string
	QuietHours        QuietHours
	HTTPClient        *http.Client
	Now               func() time.Time
}

const (
	maxCachedStickerFileIDs = 512
	maxTrackedChunkCursors  = 512
)

var telegramPreWriteRetryDelay = 250 * time.Millisecond

func defaultReplyHTTPClient() *http.Client {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	// Disable keep-alives so low-frequency outbound Telegram POSTs do not reuse
	// idle sockets reset by Telegram's edge or middleboxes, and force HTTP/1.1 ALPN.
	tr.DisableKeepAlives = true
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	tr.Protocols = &protocols
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		tr.TLSClientConfig = tr.TLSClientConfig.Clone()
	}
	tr.TLSClientConfig.NextProtos = []string{"http/1.1"}
	return &http.Client{
		Timeout:   45 * time.Second,
		Transport: tr,
	}
}

// doTelegramPost executes a Telegram Bot API POST request and retries once ONLY when the
// real net/http transport failed strictly before writing any HTTP request headers (e.g. TCP
// dial or TLS handshake reset). Post-write transport errors are never retried so callers
// preserve fail-closed uncertain delivery semantics without duplicating messages.
func (c *Consumer) doTelegramPost(ctx context.Context, endpoint, contentType string, body []byte) (*http.Response, error) {
	for attempt := 0; attempt < 2; attempt++ {
		var traceActive, wroteHeaders atomic.Bool
		traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GetConn:      func(string) { traceActive.Store(true) },
			WroteHeaders: func() { wroteHeaders.Store(true) },
		})
		req, err := http.NewRequestWithContext(traceCtx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", contentType)
		resp, err := c.httpClient.Do(req)
		if err == nil {
			return resp, nil
		}
		if attempt == 0 && traceActive.Load() && !wroteHeaders.Load() && ctx.Err() == nil {
			timer := time.NewTimer(telegramPreWriteRetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, err
			case <-timer.C:
			}
			continue
		}
		return nil, err
	}
	return nil, errors.New("telegram post retry loop exhausted")
}

func sanitizeTransportErr(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	var ue *url.Error
	if errors.As(err, &ue) && strings.Contains(ue.URL, token) {
		cloned := *ue
		cloned.URL = strings.ReplaceAll(cloned.URL, token, "[redacted]")
		return &cloned
	}
	return err
}

// Consumer delivers user-facing replies while honoring quiet-hours / urgency rules.
type Consumer struct {
	name              string
	telegramAPIBase   string
	telegramToken     string
	allowedMediaDir   string
	allowedStickerDir string
	webhookURL        string
	webhookToken      string
	quietMu           sync.RWMutex
	quietHours        QuietHours
	httpClient        *http.Client
	nowFn             func() time.Time
	stickerCacheMu    sync.RWMutex
	stickerFileIDs    map[string]string
	chunkCursorMu     sync.Mutex
	sentChunkCursors  map[string]int
}

// NewConsumer creates a reply consumer adapter.
func NewConsumer(cfg Config) *Consumer {
	name := strings.TrimSpace(cfg.ConsumerName)
	if name == "" {
		if cfg.TelegramToken != "" || cfg.TelegramAPIBase != "" {
			name = TelegramConsumerName
		} else {
			name = WebhookConsumerName
		}
	}
	tgBase := strings.TrimRight(strings.TrimSpace(cfg.TelegramAPIBase), "/")
	if tgBase == "" {
		tgBase = "https://api.telegram.org"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = defaultReplyHTTPClient()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Consumer{
		name:              name,
		telegramAPIBase:   tgBase,
		telegramToken:     cfg.TelegramToken,
		allowedMediaDir:   strings.TrimSpace(cfg.AllowedMediaDir),
		allowedStickerDir: strings.TrimSpace(cfg.AllowedStickerDir),
		webhookURL:        strings.TrimSpace(cfg.WebhookURL),
		webhookToken:      cfg.WebhookToken,
		quietHours:        cfg.QuietHours,
		httpClient:        client,
		nowFn:             nowFn,
		stickerFileIDs:    make(map[string]string),
		sentChunkCursors:  make(map[string]int),
	}
}

func (c *Consumer) Name() string {
	return c.name
}

// UpdateQuietHours hot-reloads the consumer's quiet hours configuration safely.
func (c *Consumer) UpdateQuietHours(q QuietHours) {
	c.quietMu.Lock()
	c.quietHours = q
	c.quietMu.Unlock()
}

func (c *Consumer) currentQuietHours() QuietHours {
	c.quietMu.RLock()
	q := c.quietHours
	c.quietMu.RUnlock()
	return q
}

// InlineButton describes a clickable inline button for EditMessageReplyMarkup.
type InlineButton struct {
	Label string `json:"label"`
	Data  string `json:"data"`
}

// EditMessageReplyMarkup updates or clears (when rows is empty) the inline keyboard on a Telegram message.
func (c *Consumer) EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, rows [][]InlineButton) error {
	if c.name != TelegramConsumerName {
		return nil
	}
	if c.telegramToken == "" {
		return errors.New("telegram bot token is not configured")
	}
	if strings.TrimSpace(chatID) == "" || messageID <= 0 {
		return errors.New("telegram chat_id and positive message_id are required")
	}
	var converted [][]replyButton
	for _, row := range rows {
		var r []replyButton
		for _, btn := range row {
			r = append(r, replyButton{Label: btn.Label, Data: btn.Data})
		}
		if len(r) > 0 {
			converted = append(converted, r)
		}
	}
	keyboard := buildInlineKeyboard(converted)
	if keyboard == nil {
		keyboard = [][]telegramInlineButton{}
	}
	payload := map[string]any{
		"chat_id":      strings.TrimSpace(chatID),
		"message_id":   messageID,
		"reply_markup": map[string]any{"inline_keyboard": keyboard},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/bot%s/editMessageReplyMarkup", c.telegramAPIBase, c.telegramToken)
	resp, err := c.doTelegramPost(ctx, endpoint, "application/json", body)
	if err != nil {
		return fmt.Errorf("edit telegram reply markup: %w", sanitizeTransportErr(err, c.telegramToken))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram editMessageReplyMarkup returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

type replyButton struct {
	Label string `json:"label"`
	Data  string `json:"data"`
}

type replyInput struct {
	Channel           string          `json:"channel"`
	Address           string          `json:"address"`
	Text              string          `json:"text"`
	Urgency           string          `json:"urgency,omitempty"`
	QuietPolicy       string          `json:"quiet_policy,omitempty"` // "" | "defer" | "drop" | "bypass"
	Buttons           [][]replyButton `json:"buttons,omitempty"`
	PhotoPath         string          `json:"photo_path,omitempty"`
	PhotoBase64       string          `json:"photo_base64,omitempty"`
	PhotoFilename     string          `json:"photo_filename,omitempty"`
	PhotoURL          string          `json:"photo_url,omitempty"`
	StickerID         string          `json:"sticker_id,omitempty"`
	StickerPath       string          `json:"sticker_path,omitempty"`
	ReactionEmoji     string          `json:"reaction_emoji,omitempty"`
	ReactionMessageID int64           `json:"reaction_message_id,omitempty"`
	ReactionIsBig     bool            `json:"reaction_is_big,omitempty"`
}

type telegramInlineButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"`
}

func buildInlineKeyboard(rows [][]replyButton) [][]telegramInlineButton {
	if len(rows) == 0 {
		return nil
	}
	var keyboard [][]telegramInlineButton
	for _, row := range rows {
		var builtRow []telegramInlineButton
		for _, btn := range row {
			label := strings.TrimSpace(btn.Label)
			data := strings.TrimSpace(btn.Data)
			if label == "" || data == "" || len(data) > 64 {
				continue
			}
			builtRow = append(builtRow, telegramInlineButton{
				Text:         label,
				CallbackData: data,
			})
		}
		if len(builtRow) > 0 {
			keyboard = append(keyboard, builtRow)
		}
	}
	return keyboard
}

func (in replyInput) hasPhoto() bool {
	return strings.TrimSpace(in.PhotoPath) != "" || strings.TrimSpace(in.PhotoBase64) != "" || strings.TrimSpace(in.PhotoURL) != ""
}

func (in replyInput) hasSticker() bool {
	return strings.TrimSpace(in.StickerPath) != ""
}

func (in replyInput) hasReaction() bool {
	return IsAllowedTelegramReactionEmoji(in.ReactionEmoji) && in.ReactionMessageID > 0
}

func parseTelegramMessageID(respBody []byte) string {
	var parsed struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageID int64 `json:"message_id"`
		} `json:"result"`
	}
	if json.Unmarshal(respBody, &parsed) == nil && parsed.Result.MessageID > 0 {
		return strconv.FormatInt(parsed.Result.MessageID, 10)
	}
	return ""
}

func appendMessageID(ids []string, id string) []string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ids
	}
	for _, existing := range ids {
		if existing == id {
			return ids
		}
	}
	return append(ids, id)
}

func primaryMessageID(ids []string) string {
	if len(ids) == 0 {
		return ""
	}
	return ids[0]
}

func (c *Consumer) Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	intent, err := consumers.ParseWorkIntent(action)
	if err != nil {
		return nil, err
	}

	var in replyInput
	if err := json.Unmarshal(intent.Input, &in); err != nil {
		return nil, fmt.Errorf("decode reply input: %w", err)
	}
	if strings.TrimSpace(in.Text) == "" && !in.hasPhoto() && !in.hasSticker() && !in.hasReaction() {
		return nil, errors.New("reply input text, photo, sticker, or valid reaction is required")
	}

	inQuiet, err := c.currentQuietHours().ActiveAt(c.nowFn())
	if err != nil {
		return nil, err
	}
	quietPolicy := strings.ToLower(strings.TrimSpace(in.QuietPolicy))
	bypass := quietPolicy == "bypass" || strings.EqualFold(strings.TrimSpace(in.Urgency), "urgent")
	if inQuiet && !bypass {
		if quietPolicy == "drop" {
			return &contracts.ConsumerResult{
				ActionID: action.ActionID,
				TaskID:   action.TaskID,
				Status:   "dropped",
				Summary:  "dropped by quiet hours policy",
			}, nil
		}
		return &contracts.ConsumerResult{
			ActionID: action.ActionID,
			TaskID:   action.TaskID,
			Status:   "deferred",
			Summary:  "deferred by quiet hours policy",
		}, nil
	}

	if c.name == TelegramConsumerName {
		return c.sendTelegram(ctx, action, in)
	}
	return c.sendWebhook(ctx, action, in)
}

const maxTelegramTextUTF16 = 4096

func telegramUTF16Len(s string) int {
	total := 0
	for _, r := range s {
		n := utf16.RuneLen(r)
		if n < 1 {
			n = 1
		}
		total += n
	}
	return total
}

// splitTelegramText splits text into chunks that each fit within Telegram's
// UTF-16 code unit limit (4096 for sendMessage), preferring paragraph, newline,
// then space boundaries without splitting UTF-8 runes or emitting empty chunks.
// Runs in O(n) by scanning at most limitUTF16 code units per chunk.
func splitTelegramText(text string, limitUTF16 int) []string {
	if limitUTF16 < 2 || len(text) == 0 {
		return []string{text}
	}
	minCleanUTF16 := limitUTF16 / 4
	var chunks []string
	rem := text
	for len(rem) > 0 {
		if strings.TrimSpace(rem) == "" {
			break
		}
		hardCut := 0
		usedUTF16 := 0
		for idx, r := range rem {
			n := utf16.RuneLen(r)
			if n < 1 {
				n = 1
			}
			if usedUTF16+n > limitUTF16 {
				break
			}
			usedUTF16 += n
			hardCut = idx + utf8.RuneLen(r)
		}
		if hardCut == len(rem) {
			chunks = append(chunks, rem)
			break
		}
		if hardCut == 0 {
			_, size := utf8.DecodeRuneInString(rem)
			hardCut = size
		}

		window := rem[:hardCut]
		cut := hardCut
		nextStart := hardCut

		tryBreak := func(sep string) bool {
			pos := strings.LastIndex(window, sep)
			if pos <= 0 {
				return false
			}
			prefix := window[:pos]
			if telegramUTF16Len(prefix) < minCleanUTF16 || strings.TrimSpace(prefix) == "" {
				return false
			}
			cut = pos
			nextStart = pos + len(sep)
			return true
		}
		if !tryBreak("\n\n") && !tryBreak("\n") {
			tryBreak(" ")
		}

		chunk := rem[:cut]
		if strings.TrimSpace(chunk) != "" {
			chunks = append(chunks, chunk)
		}
		rem = rem[nextStart:]
		rem = strings.TrimLeft(rem, "\n")
	}
	if len(chunks) == 0 {
		return []string{text}
	}
	return chunks
}

func (c *Consumer) getSentChunkCursor(actionID string) int {
	if actionID == "" {
		return 0
	}
	c.chunkCursorMu.Lock()
	idx := c.sentChunkCursors[actionID]
	c.chunkCursorMu.Unlock()
	return idx
}

func (c *Consumer) setSentChunkCursor(actionID string, sentCount int) {
	if actionID == "" || sentCount <= 0 {
		return
	}
	c.chunkCursorMu.Lock()
	if c.sentChunkCursors == nil {
		c.sentChunkCursors = make(map[string]int)
	}
	if len(c.sentChunkCursors) >= maxTrackedChunkCursors {
		c.sentChunkCursors = make(map[string]int)
	}
	c.sentChunkCursors[actionID] = sentCount
	c.chunkCursorMu.Unlock()
}

func (c *Consumer) clearSentChunkCursor(actionID string) {
	if actionID == "" {
		return
	}
	c.chunkCursorMu.Lock()
	delete(c.sentChunkCursors, actionID)
	c.chunkCursorMu.Unlock()
}

func (c *Consumer) sendTelegramReaction(ctx context.Context, chatID string, messageID int64, emoji string, isBig bool) error {
	emoji = strings.TrimSpace(emoji)
	if !IsAllowedTelegramReactionEmoji(emoji) {
		return fmt.Errorf("unsupported telegram reaction emoji %q", emoji)
	}
	if strings.TrimSpace(chatID) == "" || messageID <= 0 {
		return errors.New("telegram chat_id and positive message_id are required for reaction")
	}
	payload := map[string]any{
		"chat_id":    strings.TrimSpace(chatID),
		"message_id": messageID,
		"reaction": []map[string]string{
			{"type": "emoji", "emoji": emoji},
		},
		"is_big": isBig,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/bot%s/setMessageReaction", c.telegramAPIBase, c.telegramToken)
	resp, err := c.doTelegramPost(ctx, endpoint, "application/json", body)
	if err != nil {
		return fmt.Errorf("send telegram reaction: %w", sanitizeTransportErr(err, c.telegramToken))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram setMessageReaction returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

func (c *Consumer) sendTelegram(ctx context.Context, action contracts.OutboxAction, in replyInput) (*contracts.ConsumerResult, error) {
	if c.telegramToken == "" {
		return nil, errors.New("telegram bot token is not configured")
	}
	if strings.TrimSpace(in.Address) == "" {
		return nil, errors.New("telegram chat_id address is required")
	}
	if in.hasPhoto() {
		res, err := c.sendTelegramPhoto(ctx, action, in)
		if err == nil && res != nil && in.hasReaction() {
			if rerr := c.sendTelegramReaction(ctx, in.Address, in.ReactionMessageID, in.ReactionEmoji, in.ReactionIsBig); rerr != nil {
				res.Summary += " (paired reaction skipped: " + rerr.Error() + ")"
			}
		}
		return res, err
	}
	if in.hasSticker() && strings.TrimSpace(in.Text) == "" {
		res, err := c.sendTelegramSticker(ctx, action, in)
		if err == nil && res != nil && in.hasReaction() {
			if rerr := c.sendTelegramReaction(ctx, in.Address, in.ReactionMessageID, in.ReactionEmoji, in.ReactionIsBig); rerr != nil {
				res.Summary += " (paired reaction skipped: " + rerr.Error() + ")"
			}
		}
		return res, err
	}
	if strings.TrimSpace(in.Text) == "" && in.hasReaction() {
		if err := c.sendTelegramReaction(ctx, in.Address, in.ReactionMessageID, in.ReactionEmoji, in.ReactionIsBig); err != nil {
			return nil, err
		}
		return &contracts.ConsumerResult{
			ActionID:      action.ActionID,
			TaskID:        action.TaskID,
			Status:        "succeeded",
			ExternalRunID: action.ActionID,
			Summary:       "delivered telegram reaction",
		}, nil
	}
	endpoint := fmt.Sprintf("%s/bot%s/sendMessage", c.telegramAPIBase, c.telegramToken)
	keyboard := buildInlineKeyboard(in.Buttons)
	chunks := splitTelegramText(in.Text, maxTelegramTextUTF16)
	startIdx := 0
	if len(chunks) > 1 {
		startIdx = c.getSentChunkCursor(action.ActionID)
		if startIdx < 0 || startIdx >= len(chunks) {
			startIdx = 0
		}
	}
	var sentMsgIDs []string
	for i := startIdx; i < len(chunks); i++ {
		chunk := chunks[i]
		payload := map[string]any{
			"chat_id": in.Address,
			"text":    chunk,
		}
		if i == len(chunks)-1 && len(keyboard) > 0 {
			payload["reply_markup"] = map[string]any{
				"inline_keyboard": keyboard,
			}
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		resp, err := c.doTelegramPost(ctx, endpoint, "application/json", body)
		if err != nil {
			return nil, fmt.Errorf("send telegram reply (chunk %d/%d): %w", i+1, len(chunks), sanitizeTransportErr(err, c.telegramToken))
		}
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("telegram sendMessage (chunk %d/%d) returned HTTP %d: %s", i+1, len(chunks), resp.StatusCode, strings.TrimSpace(string(respBody)))
		}
		sentMsgIDs = appendMessageID(sentMsgIDs, parseTelegramMessageID(respBody))
		if len(chunks) > 1 && i+1 < len(chunks) {
			c.setSentChunkCursor(action.ActionID, i+1)
		}
	}
	if len(chunks) > 1 {
		c.clearSentChunkCursor(action.ActionID)
	}
	summary := "delivered telegram reply"
	if len(chunks) > 1 {
		summary = fmt.Sprintf("delivered telegram reply (%d chunks)", len(chunks))
	}
	if in.hasSticker() {
		// Paired sticker delivery is best-effort after text succeeds so outbox retries
		// never resend a duplicate text message.
		if stRes, serr := c.sendTelegramSticker(ctx, action, in); serr != nil {
			summary = "delivered telegram reply (paired sticker skipped: " + serr.Error() + ")"
		} else {
			summary = "delivered telegram reply with sticker"
			if stRes != nil {
				for _, mid := range stRes.ExternalMessageIDs {
					sentMsgIDs = appendMessageID(sentMsgIDs, mid)
				}
				sentMsgIDs = appendMessageID(sentMsgIDs, stRes.ExternalMessageID)
			}
		}
	}
	if in.hasReaction() {
		if rerr := c.sendTelegramReaction(ctx, in.Address, in.ReactionMessageID, in.ReactionEmoji, in.ReactionIsBig); rerr != nil {
			summary += " (paired reaction skipped: " + rerr.Error() + ")"
		}
	}
	return &contracts.ConsumerResult{
		ActionID:           action.ActionID,
		TaskID:             action.TaskID,
		Status:             "succeeded",
		ExternalRunID:      action.ActionID,
		ExternalMessageID:  primaryMessageID(sentMsgIDs),
		ExternalMessageIDs: sentMsgIDs,
		Summary:            summary,
	}, nil
}

const maxTelegramStickerBytes = 512 << 10

func (c *Consumer) getCachedStickerFileID(key string) string {
	if key == "" {
		return ""
	}
	c.stickerCacheMu.RLock()
	id := c.stickerFileIDs[key]
	c.stickerCacheMu.RUnlock()
	return id
}

func (c *Consumer) putCachedStickerFileID(key, fileID string) {
	if key == "" || fileID == "" {
		return
	}
	c.stickerCacheMu.Lock()
	if c.stickerFileIDs == nil {
		c.stickerFileIDs = make(map[string]string)
	}
	if len(c.stickerFileIDs) >= maxCachedStickerFileIDs {
		c.stickerFileIDs = make(map[string]string)
	}
	c.stickerFileIDs[key] = fileID
	c.stickerCacheMu.Unlock()
}

func (c *Consumer) deleteCachedStickerFileID(key string) {
	if key == "" {
		return
	}
	c.stickerCacheMu.Lock()
	delete(c.stickerFileIDs, key)
	c.stickerCacheMu.Unlock()
}

func (c *Consumer) sendTelegramStickerByFileID(ctx context.Context, action contracts.OutboxAction, chatID, fileID string) (*contracts.ConsumerResult, error) {
	body, err := json.Marshal(map[string]any{
		"chat_id": chatID,
		"sticker": fileID,
	})
	if err != nil {
		return nil, err
	}
	endpoint := fmt.Sprintf("%s/bot%s/sendSticker", c.telegramAPIBase, c.telegramToken)
	resp, err := c.doTelegramPost(ctx, endpoint, "application/json", body)
	if err != nil {
		return nil, fmt.Errorf("send telegram sticker file_id: %w", sanitizeTransportErr(err, c.telegramToken))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("telegram sendSticker (file_id) returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var sentIDs []string
	sentIDs = appendMessageID(sentIDs, parseTelegramMessageID(respBody))
	return &contracts.ConsumerResult{
		ActionID:           action.ActionID,
		TaskID:             action.TaskID,
		Status:             "succeeded",
		ExternalRunID:      action.ActionID,
		ExternalMessageID:  primaryMessageID(sentIDs),
		ExternalMessageIDs: sentIDs,
		Summary:            "delivered telegram sticker",
	}, nil
}

func (c *Consumer) sendTelegramSticker(ctx context.Context, action contracts.OutboxAction, in replyInput) (*contracts.ConsumerResult, error) {
	if c.allowedStickerDir == "" {
		return nil, errors.New("sticker_path delivery requires allowed_sticker_dir")
	}
	absDir, err := filepath.Abs(c.allowedStickerDir)
	if err != nil {
		return nil, fmt.Errorf("resolve allowed_sticker_dir: %w", err)
	}
	absSticker, err := filepath.Abs(strings.TrimSpace(in.StickerPath))
	if err != nil {
		return nil, fmt.Errorf("resolve sticker_path: %w", err)
	}
	rel, err := filepath.Rel(absDir, absSticker)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return nil, errors.New("sticker_path is outside allowed_sticker_dir")
	}
	root, err := os.OpenRoot(absDir)
	if err != nil {
		return nil, fmt.Errorf("open allowed_sticker_dir: %w", err)
	}
	defer root.Close()
	f, err := root.Open(rel)
	if err != nil {
		return nil, fmt.Errorf("open sticker_path: %w", err)
	}
	cacheKey := ""
	if info, statErr := f.Stat(); statErr == nil {
		cacheKey = fmt.Sprintf("%s|%d|%d", rel, info.Size(), info.ModTime().UnixNano())
	}
	if cachedID := c.getCachedStickerFileID(cacheKey); cachedID != "" {
		if res, cerr := c.sendTelegramStickerByFileID(ctx, action, in.Address, cachedID); cerr == nil {
			_ = f.Close()
			return res, nil
		}
		c.deleteCachedStickerFileID(cacheKey)
	}
	data, rerr := io.ReadAll(io.LimitReader(f, maxTelegramStickerBytes+1))
	_ = f.Close()
	if rerr != nil {
		return nil, fmt.Errorf("read sticker_path: %w", rerr)
	}
	if len(data) == 0 || len(data) > maxTelegramStickerBytes {
		return nil, errors.New("sticker_path size invalid")
	}

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("chat_id", in.Address); err != nil {
		return nil, err
	}
	part, err := mw.CreateFormFile("sticker", filepath.Base(rel))
	if err != nil {
		return nil, err
	}
	if _, err := part.Write(data); err != nil {
		return nil, err
	}
	if err := mw.Close(); err != nil {
		return nil, err
	}

	endpoint := fmt.Sprintf("%s/bot%s/sendSticker", c.telegramAPIBase, c.telegramToken)
	resp, err := c.doTelegramPost(ctx, endpoint, mw.FormDataContentType(), buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("send telegram sticker: %w", sanitizeTransportErr(err, c.telegramToken))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("telegram sendSticker returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if cacheKey != "" {
		var tgResp struct {
			OK     bool `json:"ok"`
			Result struct {
				Sticker struct {
					FileID string `json:"file_id"`
				} `json:"sticker"`
			} `json:"result"`
		}
		if json.Unmarshal(respBody, &tgResp) == nil && tgResp.OK {
			if fid := strings.TrimSpace(tgResp.Result.Sticker.FileID); fid != "" {
				c.putCachedStickerFileID(cacheKey, fid)
			}
		}
	}
	var sentIDs []string
	sentIDs = appendMessageID(sentIDs, parseTelegramMessageID(respBody))
	return &contracts.ConsumerResult{
		ActionID:           action.ActionID,
		TaskID:             action.TaskID,
		Status:             "succeeded",
		ExternalRunID:      action.ActionID,
		ExternalMessageID:  primaryMessageID(sentIDs),
		ExternalMessageIDs: sentIDs,
		Summary:            "delivered telegram sticker",
	}, nil
}

const maxTelegramPhotoBytes = 10 << 20

func (c *Consumer) sendTelegramPhoto(ctx context.Context, action contracts.OutboxAction, in replyInput) (*contracts.ConsumerResult, error) {
	caption := strings.TrimSpace(in.Text)
	extraText := ""
	if utf8.RuneCountInString(caption) > 1024 {
		extraText = caption
		runes := []rune(caption)
		caption = string(runes[:1020]) + "..."
	}

	var photoBytes []byte
	filename := strings.TrimSpace(in.PhotoFilename)
	if filename == "" {
		filename = "image.png"
	}

	switch {
	case strings.TrimSpace(in.PhotoBase64) != "":
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(in.PhotoBase64))
		if err != nil {
			return nil, fmt.Errorf("decode photo_base64: %w", err)
		}
		if len(decoded) == 0 || len(decoded) > maxTelegramPhotoBytes {
			return nil, errors.New("photo_base64 size invalid")
		}
		photoBytes = decoded
	case strings.TrimSpace(in.PhotoPath) != "":
		if c.allowedMediaDir == "" {
			return nil, errors.New("photo_path delivery requires allowed_media_dir")
		}
		absMedia, err := filepath.Abs(c.allowedMediaDir)
		if err != nil {
			return nil, fmt.Errorf("resolve allowed_media_dir: %w", err)
		}
		absPhoto, err := filepath.Abs(strings.TrimSpace(in.PhotoPath))
		if err != nil {
			return nil, fmt.Errorf("resolve photo_path: %w", err)
		}
		rel, err := filepath.Rel(absMedia, absPhoto)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
			return nil, errors.New("photo_path is outside allowed_media_dir")
		}
		root, err := os.OpenRoot(absMedia)
		if err != nil {
			return nil, fmt.Errorf("open allowed_media_dir: %w", err)
		}
		defer root.Close()
		f, err := root.Open(rel)
		if err != nil {
			return nil, fmt.Errorf("open photo_path: %w", err)
		}
		data, rerr := io.ReadAll(io.LimitReader(f, maxTelegramPhotoBytes+1))
		f.Close()
		if rerr != nil {
			return nil, fmt.Errorf("read photo_path: %w", rerr)
		}
		if len(data) == 0 || len(data) > maxTelegramPhotoBytes {
			return nil, errors.New("photo_path size invalid")
		}
		photoBytes = data
		if in.PhotoFilename == "" {
			filename = filepath.Base(rel)
		}
	case strings.TrimSpace(in.PhotoURL) != "":
		payload := map[string]any{
			"chat_id": in.Address,
			"photo":   strings.TrimSpace(in.PhotoURL),
		}
		if caption != "" {
			payload["caption"] = caption
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		endpoint := fmt.Sprintf("%s/bot%s/sendPhoto", c.telegramAPIBase, c.telegramToken)
		resp, err := c.doTelegramPost(ctx, endpoint, "application/json", body)
		if err != nil {
			return nil, fmt.Errorf("send telegram photo: %w", sanitizeTransportErr(err, c.telegramToken))
		}
		defer resp.Body.Close()
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("telegram sendPhoto returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		}
		if extraText != "" {
			inTextOnly := replyInput{Channel: in.Channel, Address: in.Address, Text: extraText, Urgency: in.Urgency}
			_, _ = c.sendTelegram(ctx, action, inTextOnly)
		}
		return &contracts.ConsumerResult{
			ActionID:      action.ActionID,
			TaskID:        action.TaskID,
			Status:        "succeeded",
			ExternalRunID: action.ActionID,
			Summary:       "delivered telegram photo",
		}, nil
	}

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("chat_id", in.Address); err != nil {
		return nil, err
	}
	if caption != "" {
		if err := mw.WriteField("caption", caption); err != nil {
			return nil, err
		}
	}
	part, err := mw.CreateFormFile("photo", filepath.Base(filename))
	if err != nil {
		return nil, err
	}
	if _, err := part.Write(photoBytes); err != nil {
		return nil, err
	}
	if err := mw.Close(); err != nil {
		return nil, err
	}

	endpoint := fmt.Sprintf("%s/bot%s/sendPhoto", c.telegramAPIBase, c.telegramToken)
	resp, err := c.doTelegramPost(ctx, endpoint, mw.FormDataContentType(), buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("send telegram photo: %w", sanitizeTransportErr(err, c.telegramToken))
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("telegram sendPhoto returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if extraText != "" {
		inTextOnly := replyInput{Channel: in.Channel, Address: in.Address, Text: extraText, Urgency: in.Urgency}
		_, _ = c.sendTelegram(ctx, action, inTextOnly)
	}
	var sentIDs []string
	sentIDs = appendMessageID(sentIDs, parseTelegramMessageID(respBody))
	return &contracts.ConsumerResult{
		ActionID:           action.ActionID,
		TaskID:             action.TaskID,
		Status:             "succeeded",
		ExternalRunID:      action.ActionID,
		ExternalMessageID:  primaryMessageID(sentIDs),
		ExternalMessageIDs: sentIDs,
		Summary:            "delivered telegram photo",
	}, nil
}

func (c *Consumer) sendWebhook(ctx context.Context, action contracts.OutboxAction, in replyInput) (*contracts.ConsumerResult, error) {
	if c.webhookURL == "" {
		return nil, errors.New("reply webhook URL is not configured")
	}
	body, err := json.Marshal(map[string]any{
		"action_id": action.ActionID,
		"task_id":   action.TaskID,
		"channel":   in.Channel,
		"address":   in.Address,
		"text":      in.Text,
		"urgency":   in.Urgency,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhookURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.webhookToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.webhookToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send webhook reply: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("reply webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return &contracts.ConsumerResult{
		ActionID:      action.ActionID,
		TaskID:        action.TaskID,
		Status:        "succeeded",
		ExternalRunID: action.ActionID,
		Summary:       "delivered webhook reply",
	}, nil
}
