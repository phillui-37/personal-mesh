package assistant_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestNotificationsConfigAndMultiChannelBroadcast(t *testing.T) {
	now := time.Date(2026, 12, 6, 8, 30, 0, 0, time.UTC)
	cfg := assistant.NotificationsConfig{
		Enabled: true,
		Targets: []assistant.NotificationTarget{
			{Channel: "telegram", Address: "100001"},
			{Channel: "discord", Address: "chan-eng"},
			{Channel: "teams", Address: "webhook-ops"},
			{Channel: "telegram", Address: "100001"}, // duplicate target must deduplicate
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if !cfg.AllowsEvent(assistant.NotifyEventCodeWorkDone) || !cfg.AllowsEvent(assistant.NotifyEventPRMerged) {
		t.Fatal("default events must allow code_work_done and pr_merged")
	}
	if cfg.AllowsEvent("unknown_event") {
		t.Fatal("default events must reject unlisted event")
	}

	// Skip telegram:100001 because the task already originated from that exact Telegram chat.
	actions := assistant.BuildNotificationOutboxActions(
		cfg,
		assistant.NotifyEventCodeWorkDone,
		99,
		"task-99",
		"[Code Work completed] Implement #42",
		"normal",
		&contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		now,
	)
	if len(actions) != 2 {
		t.Fatalf("expected 2 deduplicated non-origin actions (discord + teams), got %d: %+v", len(actions), actions)
	}
	if actions[0].Consumer != "reply.discord" || actions[1].Consumer != "reply.teams" {
		t.Fatalf("consumers = [%s, %s], want [reply.discord, reply.teams]", actions[0].Consumer, actions[1].Consumer)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(actions[0].Payload, &intent); err != nil {
		t.Fatalf("unmarshal intent: %v", err)
	}
	if intent.Consumer != "reply.discord" || intent.Operation != "send" || intent.TaskID != "task-99" {
		t.Fatalf("unexpected intent: %+v", intent)
	}

	// Invalid channel name fails validation.
	bad := assistant.NotificationsConfig{
		Enabled: true,
		Targets: []assistant.NotificationTarget{{Channel: "bad/channel", Address: "123"}},
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected invalid channel name to fail validation")
	}

	// SanitizeNotificationLine strips control chars/newlines and caps length.
	san := assistant.SanitizeNotificationLine("line1\nline2\x00\t"+strings.Repeat("a", 50), 20)
	if strings.ContainsAny(san, "\n\r\x00") || !strings.HasSuffix(san, "...") {
		t.Fatalf("unexpected sanitized line: %q", san)
	}
}
