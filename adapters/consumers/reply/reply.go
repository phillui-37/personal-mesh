package reply

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/adapters/consumers"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const (
	EmailConsumerName = "reply.email"
	TelegramConsumerName = "reply.telegram"
	WebhookConsumerName  = "reply.webhook"
)

// QuietHours defines a daily UTC window (HH:MM to HH:MM) during which non-urgent replies are deferred.
type QuietHours struct {
	Start string // e.g. "23:00"
	End   string // e.g. "07:00"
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
	utc := t.UTC()
	curMin := utc.Hour()*60 + utc.Minute()
	if startMin < endMin {
		return curMin >= startMin && curMin < endMin, nil
	}
	// Overnight wrap (e.g. 23:00 -> 07:00).
	return curMin >= startMin || curMin < endMin, nil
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
	ConsumerName    string
	TelegramAPIBase string
	TelegramToken   string
	WebhookURL      string
	WebhookToken    string
	QuietHours      QuietHours
	HTTPClient      *http.Client
	Now             func() time.Time
}

// Consumer delivers user-facing replies while honoring quiet-hours / urgency rules.
type Consumer struct {
	name            string
	telegramAPIBase string
	telegramToken   string
	webhookURL      string
	webhookToken    string
	quietHours      QuietHours
	httpClient      *http.Client
	nowFn           func() time.Time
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
		client = &http.Client{Timeout: 15 * time.Second}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Consumer{
		name:            name,
		telegramAPIBase: tgBase,
		telegramToken:   cfg.TelegramToken,
		webhookURL:      strings.TrimSpace(cfg.WebhookURL),
		webhookToken:    cfg.WebhookToken,
		quietHours:      cfg.QuietHours,
		httpClient:      client,
		nowFn:           nowFn,
	}
}

func (c *Consumer) Name() string {
	return c.name
}

type replyInput struct {
	Channel string `json:"channel"`
	Address string `json:"address"`
	Text    string `json:"text"`
	Urgency string `json:"urgency,omitempty"`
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
	if strings.TrimSpace(in.Text) == "" {
		return nil, errors.New("reply input text is required")
	}

	inQuiet, err := c.quietHours.ActiveAt(c.nowFn())
	if err != nil {
		return nil, err
	}
	if inQuiet && !strings.EqualFold(strings.TrimSpace(in.Urgency), "urgent") {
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

func (c *Consumer) sendTelegram(ctx context.Context, action contracts.OutboxAction, in replyInput) (*contracts.ConsumerResult, error) {
	if c.telegramToken == "" {
		return nil, errors.New("telegram bot token is not configured")
	}
	if strings.TrimSpace(in.Address) == "" {
		return nil, errors.New("telegram chat_id address is required")
	}
	body, err := json.Marshal(map[string]any{
		"chat_id": in.Address,
		"text":    in.Text,
	})
	if err != nil {
		return nil, err
	}
	endpoint := fmt.Sprintf("%s/bot%s/sendMessage", c.telegramAPIBase, c.telegramToken)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send telegram reply: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("telegram sendMessage returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return &contracts.ConsumerResult{
		ActionID:      action.ActionID,
		TaskID:        action.TaskID,
		Status:        "succeeded",
		ExternalRunID: action.ActionID,
		Summary:       "delivered telegram reply",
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
