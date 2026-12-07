package companion

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestCompanionStickersProxyRoutes(t *testing.T) {
	pngStub := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	var lastUploadCT string
	var lastUploadLen int

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dev-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/stickers":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"stickers": []any{}, "packs": []string{}, "total": 0})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/stickers/stk_0123456789abcdef/image":
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(pngStub)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/stickers/import-zip":
			lastUploadCT = r.Header.Get("Content-Type")
			data, _ := io.ReadAll(r.Body)
			lastUploadLen = len(data)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"pack": "gemini", "imported": 2})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	cfg := testConfig()
	cfg.ServerURL = upstream.URL
	store, err := NewLocalStore(filepath.Join(t.TempDir(), "companion"))
	if err != nil {
		t.Fatal(err)
	}
	d := NewDaemon(cfg, store, NewClient(upstream.URL, "dev-token", 5*time.Second, upstream.Client()))
	srv := NewServer(d)

	// 1. GET /local/stickers
	req := httptest.NewRequest(http.MethodGet, "/local/stickers", nil)
	req.Host = "127.0.0.1:18790"
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /local/stickers status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. GET /local/stickers/{id}/image binary proxy
	imgReq := httptest.NewRequest(http.MethodGet, "/local/stickers/stk_0123456789abcdef/image", nil)
	imgReq.Host = "127.0.0.1:18790"
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, imgReq)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/png" || !bytes.Equal(rec.Body.Bytes(), pngStub) {
		t.Fatalf("GET image proxy failed: code=%d ct=%q len=%d", rec.Code, rec.Header().Get("Content-Type"), rec.Body.Len())
	}

	// 3. POST /local/stickers/import-zip multipart stream proxy (requires X-Companion-Upload CSRF header)
	zipReqNoHdr := httptest.NewRequest(http.MethodPost, "/local/stickers/import-zip", bytes.NewBufferString("--boundary\r\nzip-body\r\n--boundary--"))
	zipReqNoHdr.Host = "127.0.0.1:18790"
	zipReqNoHdr.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, zipReqNoHdr)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 without X-Companion-Upload header, got %d", rec.Code)
	}

	zipReq := httptest.NewRequest(http.MethodPost, "/local/stickers/import-zip", bytes.NewBufferString("--boundary\r\nzip-body\r\n--boundary--"))
	zipReq.Host = "127.0.0.1:18790"
	zipReq.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	zipReq.Header.Set("X-Companion-Upload", "1")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, zipReq)
	if rec.Code != http.StatusOK || lastUploadCT != "multipart/form-data; boundary=boundary" || lastUploadLen == 0 {
		t.Fatalf("POST import-zip proxy failed: code=%d ct=%q len=%d body=%s", rec.Code, lastUploadCT, lastUploadLen, rec.Body.String())
	}
}
