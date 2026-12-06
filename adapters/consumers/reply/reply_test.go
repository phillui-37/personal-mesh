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
