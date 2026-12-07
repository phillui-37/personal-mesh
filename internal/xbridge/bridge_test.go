package xbridge

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/sources"
)

type fakeRunner struct {
	fn func(ctx context.Context, args ...string) ([]byte, error)
}

func (f fakeRunner) Run(ctx context.Context, args ...string) ([]byte, error) {
	return f.fn(ctx, args...)
}

func TestValidateLoopbackListenAddr(t *testing.T) {
	for _, good := range []string{"127.0.0.1:19830", "[::1]:19830", "localhost:19830"} {
		if err := ValidateLoopbackListenAddr(good); err != nil {
			t.Fatalf("expected %q valid, got %v", good, err)
		}
	}
	for _, bad := range []string{"0.0.0.0:19830", ":19830", "192.0.2.5:19830", "example.com:19830"} {
		if err := ValidateLoopbackListenAddr(bad); err == nil {
			t.Fatalf("expected %q rejected", bad)
		}
	}
}

func TestBridgeHealthz(t *testing.T) {
	bOK := New(Options{Runner: fakeRunner{fn: func(_ context.Context, _ ...string) ([]byte, error) {
		return []byte(`{"ok":true,"data":{"running":true,"extensionConnected":true}}`), nil
	}}})
	rr := httptest.NewRecorder()
	bOK.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"ok":true`) {
		t.Fatalf("expected 200 ok, got %d %s", rr.Code, rr.Body.String())
	}

	bDown := New(Options{Runner: fakeRunner{fn: func(_ context.Context, _ ...string) ([]byte, error) {
		return []byte(`{"ok":true,"data":{"running":true,"extensionConnected":false}}`), nil
	}}})
	rr2 := httptest.NewRecorder()
	bDown.ServeHTTP(rr2, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when extension disconnected, got %d", rr2.Code)
	}
}

func TestBridgeUserFeedRSSCacheAndAuthError(t *testing.T) {
	var calls atomic.Int32
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	b := New(Options{
		CacheTTL: 60 * time.Second,
		Now:      func() time.Time { return now },
		Runner: fakeRunner{fn: func(_ context.Context, args ...string) ([]byte, error) {
			calls.Add(1)
			if len(args) >= 3 && args[2] == "needs_auth" {
				return []byte(`{"ok":false,"error":{"code":"AUTH_REQUIRED","message":"Not logged into x.com"}}`), errors.New("exit 77")
			}
			return []byte(`{"ok":true,"data":[{"id":"12345","author":"sampledev","text":"Hello <world> & personal-mesh!","created_at":"Sun Dec 06 01:30:00 +0000 2026","url":"https://x.com/sampledev/status/12345"}]}`), nil
		}},
	})

	// 1. Valid handle returns parseable RSS 2.0 XML compatible with internal/sources.ParseFeed.
	rr := httptest.NewRecorder()
	b.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/twitter/user/sampledev?limit=5", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	items, err := sources.ParseFeed(rr.Body.Bytes(), "http://127.0.0.1:19830/twitter/user/sampledev")
	if err != nil || len(items) != 1 || items[0].ExternalID != "12345" || items[0].PublishedAt.IsZero() {
		t.Fatalf("ParseFeed failed or unexpected items: err=%v items=%+v", err, items)
	}

	// 2. Second request within TTL serves from cache without invoking runner again.
	rrCache := httptest.NewRecorder()
	b.ServeHTTP(rrCache, httptest.NewRequest(http.MethodGet, "/twitter/user/@sampledev?limit=5", nil))
	if rrCache.Code != http.StatusOK || calls.Load() != 1 {
		t.Fatalf("expected cached 200 with 1 runner call, got status=%d calls=%d", rrCache.Code, calls.Load())
	}

	// 3. Invalid handle returns 400.
	rrBad := httptest.NewRecorder()
	b.ServeHTTP(rrBad, httptest.NewRequest(http.MethodGet, "/twitter/user/bad-handle!", nil))
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid handle, got %d", rrBad.Code)
	}

	// 4. AUTH_REQUIRED maps to 401.
	rrAuth := httptest.NewRecorder()
	b.ServeHTTP(rrAuth, httptest.NewRequest(http.MethodGet, "/twitter/user/needs_auth", nil))
	if rrAuth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for AUTH_REQUIRED, got %d %s", rrAuth.Code, rrAuth.Body.String())
	}

	// 5. Higher user-configured limit (e.g. 50) is forwarded up to MaxLimit (100).
	var gotArgs []string
	bHigh := New(Options{
		Runner: fakeRunner{fn: func(_ context.Context, args ...string) ([]byte, error) {
			gotArgs = append([]string(nil), args...)
			return []byte(`{"ok":true,"data":[]}`), nil
		}},
		CacheTTL: 0,
	})
	rrHigh := httptest.NewRecorder()
	bHigh.ServeHTTP(rrHigh, httptest.NewRequest(http.MethodGet, "/twitter/user/sampledev?limit=50", nil))
	if rrHigh.Code != http.StatusOK {
		t.Fatalf("expected 200 for limit=50, got %d", rrHigh.Code)
	}
	if len(gotArgs) < 5 || gotArgs[3] != "--limit" || gotArgs[4] != "50" {
		t.Fatalf("expected --limit 50 passed to opencli, got %v", gotArgs)
	}
}
