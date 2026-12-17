package reply_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func makeReplyAction(t *testing.T, id string, input map[string]any) contracts.OutboxAction {
	t.Helper()
	inBytes, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	wi, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      id,
		TaskID:        "task-" + id,
		Consumer:      reply.TelegramConsumerName,
		Operation:     "send",
		Input:         inBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return contracts.OutboxAction{
		ActionID:  id,
		TaskID:    "task-" + id,
		Consumer:  reply.TelegramConsumerName,
		Operation: "send",
		Payload:   wi,
		Status:    contracts.OutboxPending,
	}
}

func TestQuietHours_IANATimezoneAndDropPolicy(t *testing.T) {
	var called int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":777}}`))
	}))
	defer srv.Close()

	// 16:00 UTC == 00:00 Asia/Hong_Kong (inside 23:00-07:00 HKT quiet hours, outside UTC 23:00-07:00).
	now := time.Date(2026, 12, 17, 16, 0, 0, 0, time.UTC)
	c := reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: srv.URL,
		TelegramToken:   "tok-test",
		QuietHours:      reply.QuietHours{Start: "23:00", End: "07:00", Timezone: "Asia/Hong_Kong"},
		Now:             func() time.Time { return now },
	})

	dropAct := makeReplyAction(t, "act-drop", map[string]any{
		"channel":      "telegram",
		"address":      "12345",
		"text":         "late night chat",
		"quiet_policy": "drop",
	})
	res, err := c.Dispatch(context.Background(), dropAct)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != "dropped" || called != 0 {
		t.Fatalf("expected dropped with 0 HTTP calls, got status=%q called=%d", res.Status, called)
	}

	bypassAct := makeReplyAction(t, "act-bypass", map[string]any{
		"channel":      "telegram",
		"address":      "12345",
		"text":         "urgent approval",
		"quiet_policy": "bypass",
	})
	res, err = c.Dispatch(context.Background(), bypassAct)
	if err != nil {
		t.Fatalf("unexpected error on bypass: %v", err)
	}
	if res.Status != "succeeded" || called != 1 || res.ExternalMessageID != "777" {
		t.Fatalf("expected bypass delivery with message_id=777, got %+v called=%d", res, called)
	}

	// Hot-reload quiet hours to UTC (16:00 UTC is outside 23:00-07:00 UTC) -> dropAct should now deliver.
	c.UpdateQuietHours(reply.QuietHours{Start: "23:00", End: "07:00", Timezone: "UTC"})
	res, err = c.Dispatch(context.Background(), dropAct)
	if err != nil || res.Status != "succeeded" || called != 2 {
		t.Fatalf("expected delivery after hot-reload to UTC, got res=%+v err=%v called=%d", res, err, called)
	}
}

func TestTelegramReactions_WhitelistReactionOnlyPairedAndEditMarkup(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var lastReactionBody map[string]any
	var lastMarkupBody map[string]any
	msgSeq := 100
	failReaction := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			msgSeq++
			calls = append(calls, "sendMessage")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": msgSeq}})
		case strings.HasSuffix(r.URL.Path, "/setMessageReaction"):
			calls = append(calls, "setMessageReaction")
			_ = json.Unmarshal(body, &lastReactionBody)
			if failReaction {
				http.Error(w, `{"ok":false,"description":"REACTION_INVALID"}`, http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
		case strings.HasSuffix(r.URL.Path, "/editMessageReplyMarkup"):
			calls = append(calls, "editMessageReplyMarkup")
			_ = json.Unmarshal(body, &lastMarkupBody)
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: srv.URL,
		TelegramToken:   "tok-test",
	})

	// 1. Reaction-only delivery succeeds without text.
	reactOnly := makeReplyAction(t, "act-react", map[string]any{
		"channel":             "telegram",
		"address":             "12345",
		"reaction_emoji":      "👍",
		"reaction_message_id": 55,
	})
	res, err := c.Dispatch(context.Background(), reactOnly)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("expected reaction-only success, got res=%+v err=%v", res, err)
	}
	if gotID, _ := lastReactionBody["message_id"].(float64); int64(gotID) != 55 {
		t.Fatalf("expected reaction target message_id=55, got %+v", lastReactionBody)
	}

	// 2. Unsupported reaction emoji with empty text fails closed without HTTP call.
	badReact := makeReplyAction(t, "act-bad-react", map[string]any{
		"channel":             "telegram",
		"address":             "12345",
		"reaction_emoji":      "🦖",
		"reaction_message_id": 55,
	})
	if _, err := c.Dispatch(context.Background(), badReact); err == nil {
		t.Fatal("expected unsupported reaction emoji without text to fail")
	}

	// 3. Text + paired reaction: reaction error is best-effort and never fails delivered text.
	mu.Lock()
	failReaction = true
	mu.Unlock()
	paired := makeReplyAction(t, "act-paired", map[string]any{
		"channel":             "telegram",
		"address":             "12345",
		"text":                "got it",
		"reaction_emoji":      "❤️",
		"reaction_message_id": 56,
	})
	res, err = c.Dispatch(context.Background(), paired)
	if err != nil || res.Status != "succeeded" || len(res.ExternalMessageIDs) != 1 || res.ExternalMessageIDs[0] != "101" {
		t.Fatalf("expected text delivery with captured message_id=101 despite reaction failure, got res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.Summary, "paired reaction skipped") {
		t.Fatalf("expected paired reaction skip note in summary, got %q", res.Summary)
	}

	// 4. EditMessageReplyMarkup clears inline keyboard cleanly.
	if err := c.EditMessageReplyMarkup(context.Background(), "12345", 101, nil); err != nil {
		t.Fatalf("EditMessageReplyMarkup failed: %v", err)
	}
	markup, _ := lastMarkupBody["reply_markup"].(map[string]any)
	kb, _ := markup["inline_keyboard"].([]any)
	if kb == nil || len(kb) != 0 {
		t.Fatalf("expected empty inline_keyboard array, got %+v", lastMarkupBody)
	}
}
