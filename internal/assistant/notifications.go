package assistant

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	NotifyEventCodeWorkDone      = "code_work_done"
	NotifyEventPRMerged          = "pr_merged"
	NotifyEventApprovalRequested = "approval_requested"
)

// NotificationTarget defines one channel-agnostic outbound destination (e.g. telegram, webhook, discord, teams).
type NotificationTarget struct {
	Channel string `json:"channel"`
	Address string `json:"address"`
}

// NotificationsConfig configures deterministic lifecycle event broadcasts across channels.
type NotificationsConfig struct {
	Enabled bool                 `json:"enabled,omitempty"`
	Targets []NotificationTarget `json:"targets,omitempty"`
	Events  []string             `json:"events,omitempty"`
}

// AllowsEvent reports whether cfg is enabled and subscribed to event.
// When Events is omitted/empty, defaults to ["code_work_done", "pr_merged", "approval_requested"].
func (c NotificationsConfig) AllowsEvent(event string) bool {
	if !c.Enabled || len(c.Targets) == 0 {
		return false
	}
	want := strings.ToLower(strings.TrimSpace(event))
	if want == "" {
		return false
	}
	if len(c.Events) == 0 {
		return want == NotifyEventCodeWorkDone || want == NotifyEventPRMerged || want == NotifyEventApprovalRequested
	}
	for _, ev := range c.Events {
		e := strings.ToLower(strings.TrimSpace(ev))
		if e == "*" || e == want {
			return true
		}
	}
	return false
}

// Validate checks channel and address hygiene when notifications are enabled.
func (c NotificationsConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	for i, t := range c.Targets {
		ch := strings.ToLower(strings.TrimSpace(t.Channel))
		if !isSafeNotificationChannel(ch) {
			return fmt.Errorf("notifications.targets[%d].channel %q is invalid", i, t.Channel)
		}
		if strings.TrimSpace(t.Address) == "" {
			return fmt.Errorf("notifications.targets[%d].address is required", i)
		}
	}
	return nil
}

func isSafeNotificationChannel(ch string) bool {
	if ch == "" || len(ch) > 32 {
		return false
	}
	for _, r := range ch {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

// BuildNotificationOutboxActions constructs deduplicated reply.<channel> outbox actions for a lifecycle event.
func BuildNotificationOutboxActions(
	cfg NotificationsConfig,
	event string,
	seq int64,
	taskID string,
	text string,
	urgency string,
	skipTarget *contracts.ReplyTarget,
	now time.Time,
) []contracts.OutboxAction {
	return BuildNotificationOutboxActionsWithButtons(cfg, event, seq, taskID, text, urgency, skipTarget, nil, now)
}

// BuildNotificationOutboxActionsWithButtons constructs deduplicated reply.<channel> outbox actions
// with optional interactive button rows for a lifecycle event.
func BuildNotificationOutboxActionsWithButtons(
	cfg NotificationsConfig,
	event string,
	seq int64,
	taskID string,
	text string,
	urgency string,
	skipTarget *contracts.ReplyTarget,
	buttons [][]ReplyButton,
	now time.Time,
) []contracts.OutboxAction {
	if !cfg.AllowsEvent(event) || strings.TrimSpace(text) == "" || strings.TrimSpace(taskID) == "" {
		return nil
	}
	if strings.TrimSpace(urgency) == "" {
		urgency = "normal"
	}
	seen := make(map[string]bool, len(cfg.Targets)+1)
	if skipTarget != nil {
		skCh := strings.ToLower(strings.TrimSpace(skipTarget.Channel))
		skAddr := strings.TrimSpace(skipTarget.Address)
		if skCh != "" && skAddr != "" {
			seen[skCh+"\x00"+skAddr] = true
		}
	}

	out := make([]contracts.OutboxAction, 0, len(cfg.Targets))
	for i, t := range cfg.Targets {
		ch := strings.ToLower(strings.TrimSpace(t.Channel))
		addr := strings.TrimSpace(t.Address)
		if !isSafeNotificationChannel(ch) || addr == "" {
			continue
		}
		key := ch + "\x00" + addr
		if seen[key] {
			continue
		}
		seen[key] = true

		inputBytes, err := json.Marshal(ReplyPayload{
			Channel: ch,
			Address: addr,
			Text:    text,
			Urgency: urgency,
			Buttons: buttons,
		})
		if err != nil {
			continue
		}
		actionID := fmt.Sprintf("act-notify-%s-%d-%d", strings.ReplaceAll(event, "_", "-"), seq, i)
		consumer := "reply." + ch
		rawIntent, err := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      actionID,
			TaskID:        taskID,
			Consumer:      consumer,
			Operation:     "send",
			Input:         inputBytes,
		})
		if err != nil {
			continue
		}
		out = append(out, contracts.OutboxAction{
			ActionID:  actionID,
			TaskID:    taskID,
			Consumer:  consumer,
			Operation: "send",
			Payload:   rawIntent,
			Status:    contracts.OutboxPending,
			CreatedAt: now,
		})
	}
	return out
}

// SanitizeNotificationLine trims, collapses newlines/control chars, and caps a single-line field for chat notifications.
func SanitizeNotificationLine(s string, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = 140
	}
	var b strings.Builder
	prevSpace := false
	count := 0
	for _, r := range strings.TrimSpace(s) {
		if r == '\r' || r == '\n' || r == '\t' {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
				count++
			}
			continue
		}
		if r < 0x20 || r == 0x7f {
			continue
		}
		if count >= maxRunes {
			b.WriteString("...")
			break
		}
		b.WriteRune(r)
		prevSpace = (r == ' ')
		count++
	}
	return strings.TrimSpace(b.String())
}
