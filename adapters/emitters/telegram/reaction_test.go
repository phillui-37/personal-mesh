package telegram_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/adapters/emitters/telegram"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestPoller_SubscribesAndIngestsAuthorizedMessageReactions(t *testing.T) {
	var seenQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true,
			"result": []map[string]any{
				// 1. Authorized added emoji reaction -> should ingest
				{
					"update_id": 101,
					"message_reaction": map[string]any{
						"chat":         map[string]any{"id": 9001, "type": "private"},
						"message_id":   42,
						"user":         map[string]any{"id": 9001, "username": "owner"},
						"date":         1760000000,
						"old_reaction": []any{},
						"new_reaction": []map[string]any{{"type": "emoji", "emoji": "❤️"}},
					},
				},
				// 2. Reaction removal -> should ignore
				{
					"update_id": 102,
					"message_reaction": map[string]any{
						"chat":         map[string]any{"id": 9001, "type": "private"},
						"message_id":   42,
						"user":         map[string]any{"id": 9001},
						"date":         1760000001,
						"old_reaction": []map[string]any{{"type": "emoji", "emoji": "❤️"}},
						"new_reaction": []any{},
					},
				},
				// 3. Unauthorized user -> should ignore fail-closed
				{
					"update_id": 103,
					"message_reaction": map[string]any{
						"chat":         map[string]any{"id": 9001, "type": "private"},
						"message_id":   42,
						"user":         map[string]any{"id": 9999},
						"date":         1760000002,
						"old_reaction": []any{},
						"new_reaction": []map[string]any{{"type": "emoji", "emoji": "👍"}},
					},
				},
			},
		})
	}))
	defer srv.Close()

	var ingested []contracts.ChannelMessage
	p, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "tok",
		AccountID:      "mybot",
		AllowedUserIDs: []int64{9001},
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		ingested = append(ingested, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	count, err := p.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce failed: %v", err)
	}
	if !strings.Contains(seenQuery, "allowed_updates=") || !strings.Contains(seenQuery, "message_reaction") {
		t.Fatalf("expected getUpdates query to include allowed_updates with message_reaction, got %q", seenQuery)
	}
	if count != 1 || len(ingested) != 1 {
		t.Fatalf("expected exactly 1 ingested reaction, got count=%d len=%d", count, len(ingested))
	}
	got := ingested[0]
	if got.Provider != "telegram" || got.AccountID != "mybot" || got.PrincipalID != "9001" ||
		got.EventKind != contracts.EventReaction || got.ReplyToID != "42" || !got.IsDirect {
		t.Fatalf("unexpected normalized reaction message: %+v", got)
	}
	if got.Text != "[reaction: ❤️]" {
		t.Fatalf("expected text '[reaction: ❤️]', got %q", got.Text)
	}
}

func TestWebhookAdapter_NormalizesMessageReactionWithNumericActor(t *testing.T) {
	adapter := telegram.NewAdapter([]int64{9001}, "sec")
	sig, err := adapter.Normalize(telegram.Update{
		UpdateID: 201,
		MessageReaction: &telegram.MessageReactionUpdated{
			Chat:        telegram.Chat{ID: 9001, Type: "private"},
			MessageID:   88,
			User:        &telegram.User{ID: 9001, Username: "owner"},
			Date:        1760000100,
			NewReaction: []telegram.ReactionType{{Type: "emoji", Emoji: "👍"}},
		},
	})
	if err != nil {
		t.Fatalf("Normalize reaction failed: %v", err)
	}
	if sig.Actor != "9001" || sig.Provider != "telegram" || sig.EventKind != contracts.EventReaction || sig.ReplyToID != "88" {
		t.Fatalf("unexpected webhook reaction signal: %+v", sig)
	}
}
