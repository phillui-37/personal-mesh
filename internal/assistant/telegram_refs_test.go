package assistant

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type captureModelClient struct {
	route    string
	decision TriageDecision
	lastReq  TriageRequest
}

func (c *captureModelClient) CurrentModel() string { return c.route }
func (c *captureModelClient) Triage(_ context.Context, req TriageRequest) (TriageDecision, error) {
	c.lastReq = req
	return c.decision, nil
}

func TestTelegramRefs_ReactionAckReactionOnlyAndLocalOnlyRedaction(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "refs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	refs := NewTelegramMessageRefStore(db)
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// Seed a synthetic proactive task + proactive_turn + local_only Telegram message ref.
	if _, err := db.ExecContext(ctx, `INSERT INTO tasks (id,title,status,pool,created_at,updated_at) VALUES ('task-pro-1','proactive','completed','proactive',$1,$1)`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO proactive_turns (id,task_id,outbox_action_id,owner_id,conversation_id,channel,kind,local_only,text,status,created_at,delivered_at) VALUES ('pro-1','task-pro-1','act-1','owner1','telegram:bot:9001','telegram','proactive_chat',TRUE,'secret diary note','delivered',$1,$1)`, now); err != nil {
		t.Fatal(err)
	}
	if err := refs.Record(ctx, TelegramMessageRef{
		ChatID: 9001, MessageID: 500, OwnerID: "owner1", Direction: "outbound",
		Kind: "proactive_chat", RefID: "pro-1", LocalOnly: true, Snippet: "secret diary note", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Reaction to proactive_chat unlocks acknowledged_at, redacts local_only snippet on external route,
	//    and reaction-only decision bypasses "Noted." fallback.
	extModel := &captureModelClient{
		route:    "cloud/external",
		decision: TriageDecision{Decision: DecisionFastReply, ReplyText: "", ReactionEmoji: "❤️"},
	}
	rec := DefaultReceptionistWithOptions(store, extModel, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner1",
		AllowedTelegramActors: []string{"9001"},
		TelegramRefs:          refs,
	})
	isDirect := true
	reactPayload, _ := json.Marshal(map[string]any{
		"text": "[reaction: 👍]",
		"metadata": map[string]any{
			"chat_id":    9001,
			"message_id": 500,
			"reaction":   map[string]any{"message_id": 500, "added_emojis": []string{"👍"}},
		},
	})
	out, err := rec(ctx, StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-1", Actor: "9001", Provider: "telegram", AccountID: "bot",
			ConversationID: "telegram:bot:9001", EventKind: contracts.EventReaction, Lane: contracts.LaneInteractive,
			IsDirect: &isDirect, ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "9001"},
			Payload: reactPayload,
		},
	})
	if err != nil {
		t.Fatalf("receptionist reaction failed: %v", err)
	}
	if out.Reply == nil || out.Reply.Text != "" || out.Reply.ReactionEmoji != "❤️" || out.Reply.ReactionMessageID != 500 {
		t.Fatalf("expected reaction-only ReplyPayload without 'Noted.', got %+v", out.Reply)
	}
	for _, n := range extModel.lastReq.ContextNotes {
		if strings.Contains(n, "secret diary note") {
			t.Fatalf("expected local_only snippet to be redacted on external route, got %q", n)
		}
	}
	var ackAt *time.Time
	if err := db.QueryRowContext(ctx, `SELECT acknowledged_at FROM proactive_turns WHERE id='pro-1'`).Scan(&ackAt); err != nil {
		t.Fatal(err)
	}
	if ackAt == nil {
		t.Fatal("expected proactive_turns.acknowledged_at to be set after reaction")
	}

	// 2. Quoting a local_only message on an external route redacts metadata.reply_to.text.
	extModel2 := &captureModelClient{
		route:    "cloud/external",
		decision: TriageDecision{Decision: DecisionFastReply, ReplyText: "ok"},
	}
	rec2 := DefaultReceptionistWithOptions(store, extModel2, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner1",
		AllowedTelegramActors: []string{"9001"},
		TelegramRefs:          refs,
	})
	quotePayload, _ := json.Marshal(map[string]any{
		"text": "yeah about that",
		"metadata": map[string]any{
			"chat_id":    9001,
			"message_id": 501,
			"reply_to":   map[string]any{"message_id": 500, "text": "secret diary note", "from_bot": true},
		},
	})
	_, err = rec2(ctx, StoredSignal{
		Seq: 2,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-2", Actor: "9001", Provider: "telegram", AccountID: "bot",
			ConversationID: "telegram:bot:9001", EventKind: contracts.EventMessage, Lane: contracts.LaneInteractive,
			IsDirect: &isDirect, ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "9001"},
			Payload: quotePayload,
		},
	})
	if err != nil {
		t.Fatalf("receptionist quote failed: %v", err)
	}
	if strings.Contains(string(extModel2.lastReq.Signal.Payload), "secret diary note") {
		t.Fatalf("expected quoted local_only reply_to.text to be redacted on external route, got %s", string(extModel2.lastReq.Signal.Payload))
	}
}
