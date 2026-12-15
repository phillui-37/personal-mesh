package reply_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestTelegramSendPhotoMultipartAndPathBoundary(t *testing.T) {
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}

	var gotPath, gotChatID, gotCaption, gotFilename string
	var gotFileBytes []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if err := r.ParseMultipartForm(4 << 20); err != nil {
			t.Errorf("ParseMultipartForm: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotChatID = r.FormValue("chat_id")
		gotCaption = r.FormValue("caption")
		f, hdr, err := r.FormFile("photo")
		if err != nil {
			t.Errorf("FormFile(photo): %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		defer f.Close()
		gotFilename = hdr.Filename
		gotFileBytes, _ = io.ReadAll(f)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	mediaDir := t.TempDir()
	imgPath := filepath.Join(mediaDir, "gen-1.png")
	if err := os.WriteFile(imgPath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	outsidePath := filepath.Join(t.TempDir(), "secret.png")
	if err := os.WriteFile(outsidePath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	consumer := reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: srv.URL,
		TelegramToken:   "tok-123",
		AllowedMediaDir: mediaDir,
	})

	makeAction := func(input map[string]any) contracts.OutboxAction {
		inBytes, _ := json.Marshal(input)
		intentBytes, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      "act-photo-1",
			TaskID:        "task-1",
			Consumer:      reply.TelegramConsumerName,
			Operation:     "send",
			Input:         inBytes,
		})
		return contracts.OutboxAction{
			ActionID:  "act-photo-1",
			TaskID:    "task-1",
			Consumer:  reply.TelegramConsumerName,
			Operation: "send",
			Payload:   intentBytes,
		}
	}

	// 1. Valid PhotoPath inside AllowedMediaDir succeeds via sendPhoto multipart.
	res, err := consumer.Dispatch(context.Background(), makeAction(map[string]any{
		"channel":    "telegram",
		"address":    "100001",
		"text":       "畫好啦！",
		"photo_path": imgPath,
	}))
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Dispatch photo_path = (%+v, %v)", res, err)
	}
	if gotPath != "/bottok-123/sendPhoto" || gotChatID != "100001" || gotCaption != "畫好啦！" || gotFilename != "gen-1.png" || !bytes.Equal(gotFileBytes, pngBytes) {
		t.Fatalf("unexpected sendPhoto request: path=%q chat=%q caption=%q file=%q len=%d", gotPath, gotChatID, gotCaption, gotFilename, len(gotFileBytes))
	}

	// 2. Path outside AllowedMediaDir is rejected fail-closed.
	if _, err := consumer.Dispatch(context.Background(), makeAction(map[string]any{
		"channel":    "telegram",
		"address":    "100001",
		"photo_path": outsidePath,
	})); err == nil || !strings.Contains(err.Error(), "outside allowed_media_dir") {
		t.Fatalf("expected outside allowed_media_dir error, got %v", err)
	}

	// 3. PhotoBase64 works without PhotoPath.
	gotFilename = ""
	gotFileBytes = nil
	res2, err := consumer.Dispatch(context.Background(), makeAction(map[string]any{
		"channel":        "telegram",
		"address":        "100001",
		"photo_base64":   base64.StdEncoding.EncodeToString(pngBytes),
		"photo_filename": "inline.png",
	}))
	if err != nil || res2.Status != "succeeded" || gotFilename != "inline.png" || !bytes.Equal(gotFileBytes, pngBytes) {
		t.Fatalf("Dispatch photo_base64 = (%+v, %v) file=%q", res2, err, gotFilename)
	}
}

func TestTelegramSendStickerFileIDCacheAndFallback(t *testing.T) {
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	stickerDir := t.TempDir()
	stickerPath := filepath.Join(stickerDir, "stk_0123456789abcdef.png")
	if err := os.WriteFile(stickerPath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	var calls []string
	var rejectStaleFileID bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ct := r.Header.Get("Content-Type")
		if strings.HasPrefix(ct, "multipart/form-data") {
			if err := r.ParseMultipartForm(4 << 20); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f, _, err := r.FormFile("sticker")
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = f.Close()
			if len(calls) >= 2 {
				calls = append(calls, "multipart:CAAC_test_456")
				_, _ = w.Write([]byte(`{"ok":true,"result":{"sticker":{"file_id":"CAAC_test_456"}}}`))
				return
			}
			calls = append(calls, "multipart:CAAC_test_123")
			_, _ = w.Write([]byte(`{"ok":true,"result":{"sticker":{"file_id":"CAAC_test_123"}}}`))
			return
		}
		if strings.HasPrefix(ct, "application/json") {
			var body struct {
				ChatID  string `json:"chat_id"`
				Sticker string `json:"sticker"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			calls = append(calls, "json:"+body.Sticker)
			if rejectStaleFileID && body.Sticker == "CAAC_test_123" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"ok":false,"description":"Bad Request: wrong file identifier"}`))
				return
			}
			_, _ = w.Write([]byte(`{"ok":true}`))
			return
		}
		w.WriteHeader(http.StatusUnsupportedMediaType)
	}))
	defer srv.Close()

	consumer := reply.NewConsumer(reply.Config{
		ConsumerName:      reply.TelegramConsumerName,
		TelegramAPIBase:   srv.URL,
		TelegramToken:     "tok-123",
		AllowedStickerDir: stickerDir,
	})
	makeStickerAction := func(id string) contracts.OutboxAction {
		inBytes, _ := json.Marshal(map[string]any{
			"channel":      "telegram",
			"address":      "100001",
			"sticker_path": stickerPath,
		})
		intentBytes, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      id,
			TaskID:        "task-" + id,
			Consumer:      reply.TelegramConsumerName,
			Operation:     "send",
			Input:         inBytes,
		})
		return contracts.OutboxAction{
			ActionID:  id,
			TaskID:    "task-" + id,
			Consumer:  reply.TelegramConsumerName,
			Operation: "send",
			Payload:   intentBytes,
		}
	}

	// 1st send uploads multipart and caches CAAC_test_123.
	if res, err := consumer.Dispatch(context.Background(), makeStickerAction("act-1")); err != nil || res.Status != "succeeded" {
		t.Fatalf("1st send = (%+v, %v)", res, err)
	}
	// 2nd send uses JSON file_id without re-uploading.
	if res, err := consumer.Dispatch(context.Background(), makeStickerAction("act-2")); err != nil || res.Status != "succeeded" {
		t.Fatalf("2nd send = (%+v, %v)", res, err)
	}
	// 3rd send fails JSON file_id -> evicts stale entry and transparently falls back to multipart.
	rejectStaleFileID = true
	if res, err := consumer.Dispatch(context.Background(), makeStickerAction("act-3")); err != nil || res.Status != "succeeded" {
		t.Fatalf("3rd send fallback = (%+v, %v)", res, err)
	}
	// 4th send uses refreshed CAAC_test_456 over JSON.
	if res, err := consumer.Dispatch(context.Background(), makeStickerAction("act-4")); err != nil || res.Status != "succeeded" {
		t.Fatalf("4th send refreshed cache = (%+v, %v)", res, err)
	}

	want := []string{
		"multipart:CAAC_test_123",
		"json:CAAC_test_123",
		"json:CAAC_test_123",
		"multipart:CAAC_test_456",
		"json:CAAC_test_456",
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("calls[%d] = %q, want %q (all=%v)", i, calls[i], want[i], calls)
		}
	}
}

func TestTelegramSendMessageInlineKeyboard(t *testing.T) {
	var sentPayloads []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bottok-123/sendMessage" {
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode sendMessage body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		sentPayloads = append(sentPayloads, payload)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	consumer := reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: srv.URL,
		TelegramToken:   "tok-123",
	})

	makeTextAction := func(id string, input map[string]any) contracts.OutboxAction {
		inBytes, _ := json.Marshal(input)
		intentBytes, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      id,
			TaskID:        "task-" + id,
			Consumer:      reply.TelegramConsumerName,
			Operation:     "send",
			Input:         inBytes,
		})
		return contracts.OutboxAction{
			ActionID:  id,
			TaskID:    "task-" + id,
			Consumer:  reply.TelegramConsumerName,
			Operation: "send",
			Payload:   intentBytes,
		}
	}

	// 1. Valid multi-row buttons serialize into reply_markup.inline_keyboard.
	res, err := consumer.Dispatch(context.Background(), makeTextAction("act-btn-valid", map[string]any{
		"channel": "telegram",
		"address": "100001",
		"text":    "Approve issue #42?",
		"buttons": [][]map[string]string{
			{
				{"label": "Approve", "data": "approve:42"},
				{"label": "Reject", "data": "reject:42"},
			},
			{
				{"label": "Details", "data": strings.Repeat("a", 64)},
			},
		},
	}))
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Dispatch valid buttons = (%+v, %v)", res, err)
	}

	// 2. Oversized (>64 byte) callback_data and empty label/data are skipped; empty rows are dropped.
	res2, err := consumer.Dispatch(context.Background(), makeTextAction("act-btn-filter", map[string]any{
		"channel": "telegram",
		"address": "100001",
		"text":    "Filtered buttons",
		"buttons": [][]map[string]string{
			{
				{"label": "", "data": "valid-data"},
				{"label": "   ", "data": "valid-data-2"},
				{"label": "EmptyData", "data": "   "},
				{"label": "TooLong", "data": strings.Repeat("x", 65)},
				{"label": "Keep", "data": "keep:1"},
			},
			{
				{"label": "OnlyInvalid", "data": strings.Repeat("y", 65)},
			},
		},
	}))
	if err != nil || res2.Status != "succeeded" {
		t.Fatalf("Dispatch filtered buttons = (%+v, %v)", res2, err)
	}

	// 3. Normal text-only message and all-invalid buttons both omit reply_markup.
	res3, err := consumer.Dispatch(context.Background(), makeTextAction("act-text-only", map[string]any{
		"channel": "telegram",
		"address": "100001",
		"text":    "Plain text",
	}))
	if err != nil || res3.Status != "succeeded" {
		t.Fatalf("Dispatch text-only = (%+v, %v)", res3, err)
	}
	res4, err := consumer.Dispatch(context.Background(), makeTextAction("act-all-invalid", map[string]any{
		"channel": "telegram",
		"address": "100001",
		"text":    "All invalid buttons",
		"buttons": [][]map[string]string{
			{
				{"label": "", "data": "a"},
				{"label": "TooLong", "data": strings.Repeat("z", 65)},
			},
		},
	}))
	if err != nil || res4.Status != "succeeded" {
		t.Fatalf("Dispatch all-invalid buttons = (%+v, %v)", res4, err)
	}

	if len(sentPayloads) != 4 {
		t.Fatalf("sentPayloads len = %d, want 4", len(sentPayloads))
	}

	// Verify #1 inline_keyboard structure.
	markup1, ok := sentPayloads[0]["reply_markup"].(map[string]any)
	if !ok {
		t.Fatalf("expected reply_markup in payload[0], got %+v", sentPayloads[0])
	}
	kb1, ok := markup1["inline_keyboard"].([]any)
	if !ok || len(kb1) != 2 {
		t.Fatalf("expected 2 keyboard rows, got %+v", markup1["inline_keyboard"])
	}
	row0 := kb1[0].([]any)
	if len(row0) != 2 {
		t.Fatalf("expected 2 buttons in row 0, got %+v", row0)
	}
	btn0 := row0[0].(map[string]any)
	btn1 := row0[1].(map[string]any)
	if btn0["text"] != "Approve" || btn0["callback_data"] != "approve:42" || btn1["text"] != "Reject" || btn1["callback_data"] != "reject:42" {
		t.Fatalf("unexpected row 0 buttons: %+v", row0)
	}
	row1 := kb1[1].([]any)
	if len(row1) != 1 || row1[0].(map[string]any)["callback_data"] != strings.Repeat("a", 64) {
		t.Fatalf("unexpected row 1 buttons (64-byte boundary): %+v", row1)
	}

	// Verify #2 filtered buttons.
	markup2, ok := sentPayloads[1]["reply_markup"].(map[string]any)
	if !ok {
		t.Fatalf("expected reply_markup in payload[1], got %+v", sentPayloads[1])
	}
	kb2, ok := markup2["inline_keyboard"].([]any)
	if !ok || len(kb2) != 1 {
		t.Fatalf("expected 1 filtered keyboard row, got %+v", markup2["inline_keyboard"])
	}
	filteredRow := kb2[0].([]any)
	if len(filteredRow) != 1 || filteredRow[0].(map[string]any)["text"] != "Keep" || filteredRow[0].(map[string]any)["callback_data"] != "keep:1" {
		t.Fatalf("unexpected filtered row: %+v", filteredRow)
	}

	// Verify #3 and #4 omit reply_markup.
	if _, exists := sentPayloads[2]["reply_markup"]; exists {
		t.Fatalf("expected reply_markup omitted on text-only payload, got %+v", sentPayloads[2])
	}
	if _, exists := sentPayloads[3]["reply_markup"]; exists {
		t.Fatalf("expected reply_markup omitted when all buttons invalid, got %+v", sentPayloads[3])
	}
}

func TestTelegramSendMessageSplitsLongTextByUTF16Limit(t *testing.T) {
	utf16Len := func(s string) int {
		n := 0
		for _, r := range s {
			l := utf16.RuneLen(r)
			if l < 1 {
				l = 1
			}
			n += l
		}
		return n
	}

	var sent []map[string]any
	failOnSecond := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bottok-split/sendMessage" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		text, _ := payload["text"].(string)
		if utf16Len(text) > 4096 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: message is too long"}`))
			return
		}
		if strings.TrimSpace(text) == "" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: message text is empty"}`))
			return
		}
		sent = append(sent, payload)
		if failOnSecond && len(sent) == 2 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":500,"description":"boom"}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	consumer := reply.NewConsumer(reply.Config{
		ConsumerName:    reply.TelegramConsumerName,
		TelegramAPIBase: srv.URL,
		TelegramToken:   "tok-split",
	})
	makeAction := func(id, text string, buttons [][]map[string]string) contracts.OutboxAction {
		in := map[string]any{
			"channel": "telegram",
			"address": "100001",
			"text":    text,
		}
		if len(buttons) > 0 {
			in["buttons"] = buttons
		}
		inBytes, _ := json.Marshal(in)
		intentBytes, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      id,
			TaskID:        "task-split",
			Consumer:      reply.TelegramConsumerName,
			Operation:     "send",
			Input:         inBytes,
		})
		return contracts.OutboxAction{
			ActionID:  id,
			TaskID:    "task-split",
			Consumer:  reply.TelegramConsumerName,
			Operation: "send",
			Payload:   intentBytes,
		}
	}

	// 1. Long multiline /tools-like message (>4096 chars) splits cleanly on paragraph/newline
	// boundaries and attaches inline keyboard ONLY to the final chunk.
	var lines []string
	for i := 0; i < 60; i++ {
		lines = append(lines, "- capability-"+strings.Repeat("x", 65))
	}
	longTools := "Assistant Capabilities & Tools (live):\n\n" + strings.Join(lines, "\n")
	if utf16Len(longTools) <= 4096 {
		t.Fatalf("test fixture too short: %d", utf16Len(longTools))
	}
	res, err := consumer.Dispatch(context.Background(), makeAction("act-long-1", longTools, [][]map[string]string{
		{{"label": "Done", "data": "done:1"}},
	}))
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Dispatch long tools = (%+v, %v)", res, err)
	}
	if len(sent) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(sent))
	}
	if _, hasMarkup := sent[0]["reply_markup"]; hasMarkup {
		t.Fatalf("expected reply_markup omitted from non-final chunk: %+v", sent[0])
	}
	if _, hasMarkup := sent[1]["reply_markup"]; !hasMarkup {
		t.Fatalf("expected reply_markup present on final chunk: %+v", sent[1])
	}
	joined := sent[0]["text"].(string) + "\n" + sent[1]["text"].(string)
	if joined != longTools {
		t.Fatalf("chunked content mismatch: got len=%d want len=%d", len(joined), len(longTools))
	}

	// 2. Supplementary-plane emojis count as 2 UTF-16 code units each (2500 emojis = 5000 UTF-16 units).
	sent = nil
	emojiMsg := strings.Repeat("🚀", 2500)
	res2, err := consumer.Dispatch(context.Background(), makeAction("act-emoji-1", emojiMsg, nil))
	if err != nil || res2.Status != "succeeded" || len(sent) != 2 {
		t.Fatalf("Dispatch emojiMsg = (%+v, %v), chunks=%d", res2, err, len(sent))
	}
	if sent[0]["text"].(string)+sent[1]["text"].(string) != emojiMsg {
		t.Fatal("emoji chunks lost runes")
	}

	// 3. Continuous non-whitespace token (5000 chars) hard-splits at 4096 without looping.
	sent = nil
	tokenMsg := strings.Repeat("a", 5000)
	res3, err := consumer.Dispatch(context.Background(), makeAction("act-token-1", tokenMsg, nil))
	if err != nil || res3.Status != "succeeded" || len(sent) != 2 {
		t.Fatalf("Dispatch tokenMsg = (%+v, %v), chunks=%d", res3, err, len(sent))
	}
	if len(sent[0]["text"].(string)) != 4096 || len(sent[1]["text"].(string)) != 904 {
		t.Fatalf("unexpected hard-split sizes: %d, %d", len(sent[0]["text"].(string)), len(sent[1]["text"].(string)))
	}

	// 4. Chunk 2 failure reports the failing chunk index, and retrying the same ActionID
	// resumes from chunk 2 without re-sending chunk 1.
	sent = nil
	failOnSecond = true
	retryAction := makeAction("act-fail-2", tokenMsg, [][]map[string]string{{{"label": "OK", "data": "ok:1"}}})
	if _, err := consumer.Dispatch(context.Background(), retryAction); err == nil || !strings.Contains(err.Error(), "chunk 2/2") {
		t.Fatalf("expected chunk 2/2 error, got %v", err)
	}
	if len(sent) != 2 {
		t.Fatalf("expected 2 attempts on first dispatch (chunk 1 ok + chunk 2 failed), got %d", len(sent))
	}
	failOnSecond = false
	resRetry, err := consumer.Dispatch(context.Background(), retryAction)
	if err != nil || resRetry.Status != "succeeded" {
		t.Fatalf("retry dispatch failed: (%+v, %v)", resRetry, err)
	}
	if len(sent) != 3 {
		t.Fatalf("expected retry to send ONLY chunk 2 (total 3 HTTP posts, not resending chunk 1), got %d", len(sent))
	}
	if len(sent[2]["text"].(string)) != 904 {
		t.Fatalf("expected resumed chunk 2 len=904, got %d", len(sent[2]["text"].(string)))
	}
	if _, hasMarkup := sent[2]["reply_markup"]; !hasMarkup {
		t.Fatalf("expected reply_markup preserved on resumed final chunk: %+v", sent[2])
	}
}
