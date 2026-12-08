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

func TestIssueTemplatesProxyRoutes(t *testing.T) {
	var seenQueries []string
	var seenMethods []string
	var seenPaths []string
	var seenBodies []string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dev-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		seenMethods = append(seenMethods, r.Method)
		seenPaths = append(seenPaths, r.URL.Path)
		seenQueries = append(seenQueries, r.URL.RawQuery)
		raw, _ := io.ReadAll(r.Body)
		seenBodies = append(seenBodies, string(raw))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/cockpit/github/issue-templates":
			_ = json.NewEncoder(w).Encode(map[string]any{"templates": []any{}, "defaults_seeded": true})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/cockpit/github/issue-templates":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "igt_0123456789abcdef", "slug": "custom"})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/cockpit/github/issue-templates/igt_0123456789abcdef":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "igt_0123456789abcdef", "slug": "custom-v2"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/cockpit/github/issue-templates/igt_0123456789abcdef":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true, "id": "igt_0123456789abcdef"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/cockpit/github/issue-templates/reset-defaults":
			_ = json.NewEncoder(w).Encode(map[string]any{"restored": 3, "templates": []any{}})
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

	// 1. GET forwards query string.
	req := httptest.NewRequest(http.MethodGet, "/local/cockpit/github/issue-templates?repo=example/app&enabled=true", nil)
	req.Host = "127.0.0.1:18090"
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || seenQueries[0] != "repo=example/app&enabled=true" {
		t.Fatalf("GET proxy failed: code=%d queries=%v body=%s", rec.Code, seenQueries, rec.Body.String())
	}

	// 2. Non-JSON Content-Type rejected on POST by requireLocalGuard; valid JSON POST succeeds.
	badPost := httptest.NewRequest(http.MethodPost, "/local/cockpit/github/issue-templates", bytes.NewBufferString(`{"slug":"custom","name":"Custom"}`))
	badPost.Host = "127.0.0.1:18090"
	badPost.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, badPost)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain POST, got %d", rec.Code)
	}

	// Non-loopback origin rejected.
	evilOrigin := httptest.NewRequest(http.MethodPost, "/local/cockpit/github/issue-templates", bytes.NewBufferString(`{"slug":"custom","name":"Custom"}`))
	evilOrigin.Host = "127.0.0.1:18090"
	evilOrigin.Header.Set("Origin", "https://evil.example")
	evilOrigin.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, evilOrigin)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign origin, got %d", rec.Code)
	}

	postReq := httptest.NewRequest(http.MethodPost, "/local/cockpit/github/issue-templates", bytes.NewBufferString(`{"slug":"custom","name":"Custom"}`))
	postReq.Host = "127.0.0.1:18090"
	postReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, postReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST proxy failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. PUT, DELETE, and POST reset-defaults.
	putReq := httptest.NewRequest(http.MethodPut, "/local/cockpit/github/issue-templates/igt_0123456789abcdef", bytes.NewBufferString(`{"slug":"custom-v2","name":"Custom v2"}`))
	putReq.Host = "127.0.0.1:18090"
	putReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, putReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT proxy failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	delReq := httptest.NewRequest(http.MethodDelete, "/local/cockpit/github/issue-templates/igt_0123456789abcdef", nil)
	delReq.Host = "127.0.0.1:18090"
	delReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, delReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE proxy failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	resetReq := httptest.NewRequest(http.MethodPost, "/local/cockpit/github/issue-templates/reset-defaults", bytes.NewBufferString(`{}`))
	resetReq.Host = "127.0.0.1:18090"
	resetReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, resetReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset-defaults proxy failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(seenMethods) != 5 {
		t.Fatalf("expected 5 upstream calls, got %d (%v)", len(seenMethods), seenPaths)
	}
}
