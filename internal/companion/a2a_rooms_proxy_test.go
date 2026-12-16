package companion

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestA2ARoomsProxyRoutes(t *testing.T) {
	var seenPaths []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dev-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		seenPaths = append(seenPaths, r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/a2a/rooms":
			_ = json.NewEncoder(w).Encode(map[string]any{"rooms": []any{}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/a2a/rooms":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"room_id": "hive-1", "title": "Hive"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/a2a/rooms/hive-1/messages":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"wake_targets": []string{"codex-pc"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/a2a/rooms/hive-1/sweep":
			_ = json.NewEncoder(w).Encode(map[string]any{"timed_out_count": 0, "watchdog_messages": []any{}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/a2a/rooms/hive-1/close":
			_ = json.NewEncoder(w).Encode(map[string]any{"room_id": "hive-1", "status": "closed"})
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

	// 1. Foreign origin must be rejected by requireLocalGuard.
	evil := httptest.NewRequest(http.MethodPost, "/local/a2a/rooms", bytes.NewBufferString(`{"title":"Evil"}`))
	evil.Host = "127.0.0.1:18090"
	evil.Header.Set("Origin", "https://evil.example")
	evil.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, evil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign origin, got %d", rec.Code)
	}

	// 2. Valid local calls forward cleanly to /v1/a2a/...
	for _, tc := range []struct {
		method string
		path   string
		body   string
		want   int
	}{
		{http.MethodGet, "/local/a2a/rooms?status=open", "", http.StatusOK},
		{http.MethodPost, "/local/a2a/rooms", `{"room_id":"hive-1","title":"Hive"}`, http.StatusCreated},
		{http.MethodPost, "/local/a2a/rooms/hive-1/messages", `{"sender_agent":"super-agent","body":"@codex-pc go"}`, http.StatusCreated},
		{http.MethodPost, "/local/a2a/rooms/hive-1/sweep", `{}`, http.StatusOK},
		{http.MethodPost, "/local/a2a/rooms/hive-1/close", `{}`, http.StatusOK},
	} {
		req := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
		req.Host = "127.0.0.1:18090"
		if tc.method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("%s %s: got %d want %d (%s)", tc.method, tc.path, rec.Code, tc.want, rec.Body.String())
		}
	}
	if len(seenPaths) != 5 {
		t.Fatalf("expected 5 proxied upstream requests, got %d (%v)", len(seenPaths), seenPaths)
	}
}
