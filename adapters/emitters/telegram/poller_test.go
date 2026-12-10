package telegram_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/adapters/emitters/telegram"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestPollerEnforcesAllowlistAndCommitBeforeOffsetAdvance(t *testing.T) {
	if _, err := telegram.NewPoller(telegram.PollerConfig{Token: "tok"}, func(context.Context, contracts.ChannelMessage) error { return nil }); err == nil {
		t.Fatal("expected NewPoller to fail closed without allowed_user_ids")
	}

	var failSecond atomic.Bool
	failSecond.Store(true)
	var seenOffsets []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenOffsets = append(seenOffsets, r.URL.Query().Get("offset"))
		if r.URL.Query().Get("offset") == "102" {
			fmt.Fprint(w, `{"ok":true,"result":[{"update_id":102,"message":{"message_id":3,"date":1796490002,"from":{"id":100001,"username":"owner"},"chat":{"id":100001,"type":"private"},"text":"second msg"}}]}`)
			return
		}
		fmt.Fprint(w, `{"ok":true,"result":[
			{"update_id":100,"message":{"message_id":1,"date":1796490000,"from":{"id":999999,"username":"stranger"},"chat":{"id":999999,"type":"private"},"text":"untrusted"}},
			{"update_id":101,"message":{"message_id":2,"date":1796490001,"from":{"id":100001,"username":"owner"},"chat":{"id":100001,"type":"private"},"text":"first msg"}},
			{"update_id":102,"message":{"message_id":3,"date":1796490002,"from":{"id":100001,"username":"owner"},"chat":{"id":100001,"type":"private"},"text":"second msg"}}
		]}`)
	}))
	defer srv.Close()

	offsetFile := filepath.Join(t.TempDir(), "tg_offset.txt")
	var received []contracts.ChannelMessage
	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-bot-token",
		AccountID:      "phil-bot",
		AllowedUserIDs: []int64{100001},
		PollTimeout:    time.Second,
		OffsetFile:     offsetFile,
	}, func(ctx context.Context, msg contracts.ChannelMessage) error {
		if msg.SourceEventID == "tg-102" && failSecond.Swap(false) {
			return errors.New("simulated db outage")
		}
		received = append(received, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// First poll: 100 skipped (unauthorized), 101 committed (offset -> 102), 102 fails commit -> offset MUST stay at 102!
	n, err := poller.PollOnce(context.Background())
	if err == nil || n != 1 {
		t.Fatalf("first poll = (%d, %v), want (1, error)", n, err)
	}
	if poller.Offset() != 102 {
		t.Fatalf("offset after failed commit = %d, want 102 (zero-loss)", poller.Offset())
	}

	// Reload poller from offsetFile (simulating process restart) -> resumes at offset 102 and commits tg-102!
	restarted, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-bot-token",
		AccountID:      "phil-bot",
		AllowedUserIDs: []int64{100001},
		PollTimeout:    time.Second,
		OffsetFile:     offsetFile,
	}, func(ctx context.Context, msg contracts.ChannelMessage) error {
		received = append(received, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if restarted.Offset() != 102 {
		t.Fatalf("restarted offset = %d, want 102", restarted.Offset())
	}
	n2, err := restarted.PollOnce(context.Background())
	if err != nil || n2 != 1 || restarted.Offset() != 103 {
		t.Fatalf("second poll = (%d, %v) offset=%d, want (1, nil) offset=103", n2, err, restarted.Offset())
	}
	if len(received) != 2 || received[0].Text != "first msg" || received[1].Text != "second msg" {
		t.Fatalf("received = %+v", received)
	}
}

func TestPollerMarksGroupMessagesAndCallbacksNonDirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":[
			{"update_id":201,"message":{"message_id":1,"date":1796490000,"from":{"id":100001},"chat":{"id":-100,"type":"supergroup"},"text":"group message"}},
			{"update_id":202,"callback_query":{"id":"callback","from":{"id":100001},"message":{"message_id":2,"date":1796490001,"chat":{"id":-100,"type":"group"}},"data":"approve"}}
		]}`)
	}))
	defer server.Close()

	var messages []contracts.ChannelMessage
	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase: server.URL, Token: "token", AccountID: "bot",
		AllowedUserIDs: []int64{100001}, PollTimeout: time.Second,
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		messages = append(messages, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count, err := poller.PollOnce(context.Background()); err != nil || count != 2 {
		t.Fatalf("PollOnce = (%d, %v), want two updates", count, err)
	}
	if len(messages) != 2 || messages[0].IsDirect || messages[1].IsDirect {
		t.Fatalf("group message/callback audience flags = %+v, want both non-direct", messages)
	}
}

func TestOffsetFilePathIsolatesBots(t *testing.T) {
	p1 := telegram.OffsetFilePath("/var/lib/assistant", "bot-a", "111:AAA")
	p2 := telegram.OffsetFilePath("/var/lib/assistant", "bot-a", "222:BBB")
	if p1 == "" || p2 == "" || p1 == p2 {
		t.Fatalf("expected distinct bot-scoped offset paths, got %q and %q", p1, p2)
	}
}

func TestSyncCommandsRegistersSetMyCommands(t *testing.T) {
	var gotPath string
	var gotBody struct {
		Commands []telegram.BotCommand `json:"commands"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode body: %v", err)
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	}))
	defer srv.Close()

	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-token-123",
		AllowedUserIDs: []int64{42},
		Commands: []telegram.BotCommand{
			{Command: "status", Description: "Show active tasks"},
			{Command: "help", Description: "List commands"},
		},
	}, func(context.Context, contracts.ChannelMessage) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := poller.SyncCommands(context.Background()); err != nil {
		t.Fatalf("SyncCommands: %v", err)
	}
	if gotPath != "/botsecret-token-123/setMyCommands" {
		t.Fatalf("path = %q", gotPath)
	}
	if len(gotBody.Commands) != 2 || gotBody.Commands[0].Command != "status" || gotBody.Commands[1].Command != "help" {
		t.Fatalf("commands = %+v", gotBody.Commands)
	}
}

func TestPollerForwardsReplyToMessageContext(t *testing.T) {
	longQuoted := "引用頭段：" + strings.Repeat("界", 500)
	updatePayload, err := json.Marshal(map[string]any{
		"ok": true,
		"result": []map[string]any{
			{
				"update_id": 201,
				"message": map[string]any{
					"message_id": 88,
					"date":       1796490010,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"text":       "<-",
					"reply_to_message": map[string]any{
						"message_id": 77,
						"date":       1796490005,
						"from":       map[string]any{"id": 555000, "is_bot": true, "username": "phil_bot"},
						"chat":       map[string]any{"id": 100001, "type": "private"},
						"text":       "要我做邊個：\n1) approve\n2) issue\n3) 查舊 task",
						"reply_to_message": map[string]any{
							"message_id": 70,
							"text":       "nested should not recurse",
						},
					},
				},
			},
			{
				"update_id": 202,
				"message": map[string]any{
					"message_id": 89,
					"date":       1796490012,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"text":       "呢條",
					"reply_to_message": map[string]any{
						"message_id": 78,
						"date":       1796490011,
						"from":       map[string]any{"id": 555000, "is_bot": true},
						"chat":       map[string]any{"id": 100001, "type": "private"},
						"caption":    longQuoted,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(updatePayload)
	}))
	defer srv.Close()

	var received []contracts.ChannelMessage
	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-bot-token",
		AccountID:      "phil-bot",
		AllowedUserIDs: []int64{100001},
		PollTimeout:    time.Second,
	}, func(ctx context.Context, msg contracts.ChannelMessage) error {
		received = append(received, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	n, err := poller.PollOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("PollOnce = (%d, %v), want (2, nil)", n, err)
	}
	if received[0].ReplyToID != "77" {
		t.Fatalf("received[0].ReplyToID = %q, want 77", received[0].ReplyToID)
	}
	replyInfo, ok := received[0].Metadata["reply_to"].(map[string]any)
	if !ok {
		t.Fatalf("expected metadata.reply_to map, got %+v", received[0].Metadata)
	}
	if replyInfo["from_bot"] != true || replyInfo["from_username"] != "phil_bot" {
		t.Fatalf("unexpected reply_to sender info: %+v", replyInfo)
	}
	if !strings.Contains(fmt.Sprint(replyInfo["text"]), "3) 查舊 task") {
		t.Fatalf("expected quoted menu text, got %+v", replyInfo["text"])
	}
	if _, nested := replyInfo["reply_to"]; nested {
		t.Fatalf("reply_to must not recursively include nested reply_to: %+v", replyInfo)
	}

	if received[1].ReplyToID != "78" {
		t.Fatalf("received[1].ReplyToID = %q, want 78", received[1].ReplyToID)
	}
	replyInfo2, ok := received[1].Metadata["reply_to"].(map[string]any)
	if !ok {
		t.Fatalf("expected metadata.reply_to map on caption reply, got %+v", received[1].Metadata)
	}
	quoted2 := fmt.Sprint(replyInfo2["text"])
	if len(quoted2) > 1000 || !utf8.ValidString(quoted2) || !strings.HasSuffix(quoted2, "…[truncated]") {
		t.Fatalf("expected bounded UTF-8 truncated quoted caption, len=%d val=%q", len(quoted2), quoted2)
	}
}

func TestPollerIngestsStickersPhotosAndAnimations(t *testing.T) {
	updatePayload, err := json.Marshal(map[string]any{
		"ok": true,
		"result": []map[string]any{
			{
				"update_id": 301,
				"message": map[string]any{
					"message_id": 101,
					"date":       1796490100,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"sticker": map[string]any{
						"file_id":  "st-static-1",
						"emoji":    "😼",
						"set_name": "gemini_cat",
						"width":    512,
						"height":   512,
					},
				},
			},
			{
				"update_id": 302,
				"message": map[string]any{
					"message_id": 102,
					"date":       1796490101,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"sticker": map[string]any{
						"file_id":     "st-anim-1",
						"emoji":       "🔥",
						"is_animated": true,
						"thumbnail":   map[string]any{"file_id": "st-thumb-1", "width": 128, "height": 128},
					},
				},
			},
			{
				"update_id": 303,
				"message": map[string]any{
					"message_id": 103,
					"date":       1796490102,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"caption":    "幫我睇下呢張圖",
					"photo": []map[string]any{
						{"file_id": "ph-small", "width": 90, "height": 90, "file_size": 1200},
						{"file_id": "ph-large", "width": 1280, "height": 720, "file_size": 95000},
					},
				},
			},
			{
				"update_id": 304,
				"message": map[string]any{
					"message_id": 104,
					"date":       1796490103,
					"from":       map[string]any{"id": 100001, "username": "owner"},
					"chat":       map[string]any{"id": 100001, "type": "private"},
					"animation": map[string]any{
						"file_id":   "anim-1",
						"mime_type": "video/mp4",
						"thumbnail": map[string]any{"file_id": "anim-thumb-1", "width": 320, "height": 240},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(updatePayload)
	}))
	defer srv.Close()

	var received []contracts.ChannelMessage
	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-bot-token",
		AccountID:      "phil-bot",
		AllowedUserIDs: []int64{100001},
		PollTimeout:    time.Second,
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		received = append(received, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := poller.PollOnce(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("PollOnce = (%d, %v), want (4, nil)", n, err)
	}
	if received[0].Text != "[sticker: 😼 (pack: gemini_cat)]" || len(received[0].Attachments) != 1 || received[0].Attachments[0].ID != "st-static-1" {
		t.Fatalf("unexpected static sticker message: %+v", received[0])
	}
	animMedia, ok := received[1].Metadata["media"].(map[string]any)
	if !ok || animMedia["thumbnail_file_id"] != "st-thumb-1" || animMedia["is_animated"] != true {
		t.Fatalf("unexpected animated sticker metadata: %+v", received[1].Metadata)
	}
	if received[2].Text != "幫我睇下呢張圖" || len(received[2].Attachments) != 1 || received[2].Attachments[0].ID != "ph-large" {
		t.Fatalf("expected largest photo ph-large with caption preserved, got %+v", received[2])
	}
	gifMedia, ok := received[3].Metadata["media"].(map[string]any)
	if !ok || gifMedia["kind"] != "animation" || gifMedia["thumbnail_file_id"] != "anim-thumb-1" || received[3].Text != "[animation]" {
		t.Fatalf("unexpected animation message: %+v", received[3])
	}
}

func TestPollerAnswersAuthorizedCallbackQueryAndIgnoresErrors(t *testing.T) {
	var answerRequests []struct {
		Path            string
		CallbackQueryID string `json:"callback_query_id"`
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/botsecret-bot-token/getUpdates":
			_, _ = fmt.Fprint(w, `{"ok":true,"result":[
				{"update_id":401,"callback_query":{"id":"cq-unauth","from":{"id":999999},"message":{"message_id":10,"chat":{"id":999999,"type":"private"}},"data":"approve:1"}},
				{"update_id":402,"callback_query":{"id":"cq-auth-1","from":{"id":100001},"message":{"message_id":11,"chat":{"id":100001,"type":"private"}},"data":"approve:2"}},
				{"update_id":403,"callback_query":{"id":"   ","from":{"id":100001},"message":{"message_id":12,"chat":{"id":100001,"type":"private"}},"data":"approve:3"}},
				{"update_id":404,"callback_query":{"id":"cq-auth-err","from":{"id":100001},"message":{"message_id":13,"chat":{"id":100001,"type":"private"}},"data":"reject:4"}},
				{"update_id":405,"callback_query":{"id":"cq-auth-notok","from":{"id":100001},"message":{"message_id":14,"chat":{"id":100001,"type":"private"}},"data":"reject:5"}}
			]}`)
		case "/botsecret-bot-token/answerCallbackQuery":
			var body struct {
				CallbackQueryID string `json:"callback_query_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode answerCallbackQuery: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			answerRequests = append(answerRequests, struct {
				Path            string
				CallbackQueryID string `json:"callback_query_id"`
			}{
				Path:            r.URL.Path,
				CallbackQueryID: body.CallbackQueryID,
			})
			switch body.CallbackQueryID {
			case "cq-auth-err":
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = fmt.Fprint(w, `{"ok":false,"description":"simulated 500 with secret-bot-token"}`)
			case "cq-auth-notok":
				_, _ = fmt.Fprint(w, `{"ok":false,"description":"query is too old for secret-bot-token"}`)
			default:
				_, _ = fmt.Fprint(w, `{"ok":true,"result":true}`)
			}
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	offsetFile := filepath.Join(t.TempDir(), "tg_cb_offset.txt")
	var ingested []contracts.ChannelMessage

	poller, err := telegram.NewPoller(telegram.PollerConfig{
		APIBase:        srv.URL,
		Token:          "secret-bot-token",
		AccountID:      "phil-bot",
		AllowedUserIDs: []int64{100001},
		PollTimeout:    time.Second,
		OffsetFile:     offsetFile,
		Logger:         logger,
	}, func(_ context.Context, msg contracts.ChannelMessage) error {
		ingested = append(ingested, msg)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	n, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce error = %v, want nil even when answerCallbackQuery fails", err)
	}
	if n != 4 {
		t.Fatalf("ingested count = %d, want 4 (unauthorized callback skipped)", n)
	}
	if poller.Offset() != 406 {
		t.Fatalf("offset = %d, want 406 (answerCallbackQuery failure must not block offset)", poller.Offset())
	}
	if len(ingested) != 4 || ingested[0].SourceEventID != "tg-402" || ingested[1].SourceEventID != "tg-403" || ingested[2].SourceEventID != "tg-404" || ingested[3].SourceEventID != "tg-405" {
		t.Fatalf("unexpected ingested messages: %+v", ingested)
	}
	if len(answerRequests) != 3 || answerRequests[0].CallbackQueryID != "cq-auth-1" || answerRequests[1].CallbackQueryID != "cq-auth-err" || answerRequests[2].CallbackQueryID != "cq-auth-notok" {
		t.Fatalf("answerRequests = %+v, want [cq-auth-1, cq-auth-err, cq-auth-notok] (unauthorized and empty ID skipped)", answerRequests)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "returned non-2xx") || !strings.Contains(logs, "not ok") {
		t.Fatalf("expected warning logs for non-2xx and not-ok answerCallbackQuery responses, got %q", logs)
	}
	if strings.Contains(logs, "secret-bot-token") {
		t.Fatalf("expected bot token redacted from warning logs, got %q", logs)
	}
}
