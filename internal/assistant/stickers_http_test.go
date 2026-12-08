package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"image/color"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func makeMultipartReq(t *testing.T, method, url, fieldName, filename string, data []byte, fields map[string]string) *http.Request {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatal(err)
		}
	}
	part, err := mw.CreateFormFile(fieldName, filename)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(method, url, &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer tok-owner")
	return req
}

func TestStickerHTTPAPILifecycle(t *testing.T) {
	store := NewMemoryStore()
	tokens := map[string]DeviceIdentity{
		"tok-owner": {OwnerID: "owner-1", DeviceID: "dev-1", Role: "user"},
		"tok-other": {OwnerID: "owner-2", DeviceID: "dev-2", Role: "user"},
	}
	srv := NewServerWithOptions(store, NewMemoryLedger(), "", tokens, nil)
	st := NewStickerStore(nil, filepath.Join(t.TempDir(), "stickers"))
	var queuedReq StickerGenRequest
	srv.SetStickerStore(st, "owner-1", func(_ context.Context, req StickerGenRequest) (string, error) {
		queuedReq = req
		return "task-sgen-1", nil
	})

	// Unauthorized other owner rejected.
	reqUnauth := httptest.NewRequest(http.MethodGet, "/v1/stickers", nil)
	reqUnauth.Header.Set("Authorization", "Bearer tok-other")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, reqUnauth)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for other owner, got %d", rec.Code)
	}

	// Update settings: enable stickers + self-gen.
	setReq := httptest.NewRequest(http.MethodPut, "/v1/stickers/settings", bytes.NewBufferString(`{"enabled":true,"self_gen_enabled":true,"target_size":512}`))
	setReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, setReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT settings status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Import single image.
	pngBytes := makeTestPNG(t, 400, 300, color.NRGBA{100, 150, 200, 255})
	impReq := makeMultipartReq(t, http.MethodPost, "/v1/stickers/import", "file", "04 · 哼！.png", pngBytes, map[string]string{
		"pack":       "gemini",
		"tags":       "humph, 哼",
		"short_desc": "傲娇哼一声",
		"auto_tag":   "false",
	})
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, impReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST import status=%d body=%s", rec.Code, rec.Body.String())
	}
	var impRes StickerImportResult
	if err := json.Unmarshal(rec.Body.Bytes(), &impRes); err != nil {
		t.Fatal(err)
	}
	if impRes.Sticker.ID == "" || impRes.Sticker.Pack != "gemini" {
		t.Fatalf("unexpected import response: %+v", impRes)
	}

	// Fetch normalized PNG via image endpoint.
	imgReq := httptest.NewRequest(http.MethodGet, "/v1/stickers/"+impRes.Sticker.ID+"/image", nil)
	imgReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, imgReq)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/png" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("GET image failed: code=%d ct=%q nosniff=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("X-Content-Type-Options"))
	}

	// Import ZIP pack.
	zipBytes := makeTestZIP(t, map[string][]byte{
		"01 · 已拒绝.png": makeTestPNG(t, 300, 300, color.NRGBA{200, 60, 60, 255}),
		"人物参考.png":     makeTestPNG(t, 300, 300, color.NRGBA{50, 50, 50, 255}),
	})
	zipReq := makeMultipartReq(t, http.MethodPost, "/v1/stickers/import-zip", "file", "claude.zip", zipBytes, map[string]string{
		"pack":     "claude",
		"auto_tag": "false",
	})
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, zipReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST import-zip status=%d body=%s", rec.Code, rec.Body.String())
	}
	var zipRep StickerZIPImportReport
	if err := json.Unmarshal(rec.Body.Bytes(), &zipRep); err != nil {
		t.Fatal(err)
	}
	if zipRep.Imported != 1 || len(zipRep.Skipped) != 1 {
		t.Fatalf("unexpected zip report: %+v", zipRep)
	}

	// PATCH metadata.
	patchReq := httptest.NewRequest(http.MethodPatch, "/v1/stickers/"+impRes.Sticker.ID, bytes.NewBufferString(`{"tags":["pout","哼"],"short_desc":"更新后的描述"}`))
	patchReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, patchReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Manual generate endpoint.
	genReq := httptest.NewRequest(http.MethodPost, "/v1/stickers/generate", bytes.NewBufferString(`{"prompt":"cute chibi cat drinking tea","tags":["tea","chill"],"short_desc":"喝茶看戏"}`))
	genReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, genReq)
	if rec.Code != http.StatusAccepted || queuedReq.Prompt != "cute chibi cat drinking tea" || !queuedReq.Manual {
		t.Fatalf("POST generate status=%d queued=%+v body=%s", rec.Code, queuedReq, rec.Body.String())
	}

	// DELETE pack and single sticker.
	delPackReq := httptest.NewRequest(http.MethodDelete, "/v1/stickers/packs/claude", nil)
	delPackReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, delPackReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE pack status=%d body=%s", rec.Code, rec.Body.String())
	}

	delReq := httptest.NewRequest(http.MethodDelete, "/v1/stickers/"+impRes.Sticker.ID, nil)
	delReq.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, delReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE sticker status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestStickerSaveOwnerCommandFromQuotedTelegramSticker(t *testing.T) {
	ctx := context.Background()
	st := NewStickerStore(nil, filepath.Join(t.TempDir(), "stickers"))
	samplePNG := makeTestPNG(t, 256, 256, color.NRGBA{80, 200, 120, 255})

	payload, _ := json.Marshal(map[string]any{
		"text": "/sticker save mypack happy,cute",
		"metadata": map[string]any{
			"reply_to": map[string]any{
				"message_id": 42,
				"media": map[string]any{
					"kind":     "sticker",
					"file_id":  "tg-file-123",
					"emoji":    "😄",
					"set_name": "origpack",
				},
			},
		},
	})
	sig := contracts.Signal{
		Source:   "telegram:bot",
		EventID:  "tg-100",
		Actor:    "12345",
		Kind:     "message",
		IsDirect: boolPointer(true),
		Payload:  payload,
	}

	out := handleStickerOwnerCommand(ctx, sig, "save mypack happy,cute", ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		StickerStore:          st,
		StickerOwnerID:        "owner-1",
		AllowedTelegramActors: []string{"12345"},
		StickerMediaFetcher: func(_ context.Context, fileID string, _ int64) ([]byte, string, error) {
			if fileID != "tg-file-123" {
				t.Fatalf("unexpected file_id %q", fileID)
			}
			return samplePNG, "image/png", nil
		},
	})
	if out.Reply == nil || !strings.Contains(out.Reply.Text, "已收藏表情包") || !strings.Contains(out.Reply.Text, "mypack") {
		t.Fatalf("unexpected command reply: %+v", out.Reply)
	}
	items, _, total, err := st.List(ctx, "owner-1", StickerListFilter{})
	if err != nil || total != 1 || items[0].Source != StickerSourceTelegram || items[0].Pack != "mypack" {
		t.Fatalf("expected 1 saved telegram sticker, got total=%d items=%+v err=%v", total, items, err)
	}
}

func TestOpenAIVisionAnalyzerAutoTagSticker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "```json\n{\"tags\":[\"震惊\",\"shocked\",\"cat\"],\"short_desc\":\"一只震惊瞪大眼的猫猫\"}\n```",
					},
				},
			},
		})
	}))
	defer srv.Close()

	va := NewOpenAIVisionAnalyzer(srv.URL, "tok", VisionConfig{Models: []string{"vision-test"}}, nil)
	pngBytes := makeTestPNG(t, 128, 128, color.NRGBA{10, 10, 10, 255})
	tags, desc, err := va.AutoTagSticker(context.Background(), pngBytes, "猫猫震惊")
	if err != nil {
		t.Fatalf("AutoTagSticker failed: %v", err)
	}
	if len(tags) != 3 || desc != "一只震惊瞪大眼的猫猫" {
		t.Fatalf("unexpected auto-tag result: tags=%v desc=%q", tags, desc)
	}
}
