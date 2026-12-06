package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/sources"
)

type stubInfoSourcesRunner struct {
	path   string
	ledger *assistant.MemoryLedger
	owner  string
	opts   sources.CrawlOptions
}

func (r *stubInfoSourcesRunner) ListSources() ([]sources.Source, error) {
	return sources.LoadSourcesFile(r.path)
}

func (r *stubInfoSourcesRunner) SaveSources(list []sources.Source) ([]sources.Source, error) {
	return sources.SaveSourcesFile(r.path, list)
}

func (r *stubInfoSourcesRunner) MutateSources(fn func([]sources.Source) ([]sources.Source, error)) ([]sources.Source, error) {
	cur, err := sources.LoadSourcesFile(r.path)
	if err != nil {
		return nil, err
	}
	next, err := fn(cur)
	if err != nil {
		return nil, err
	}
	return sources.SaveSourcesFile(r.path, next)
}

func (r *stubInfoSourcesRunner) CrawlNow(ctx context.Context) (sources.CrawlReport, error) {
	list, err := r.ListSources()
	if err != nil {
		return sources.CrawlReport{}, err
	}
	return sources.CrawlToMemory(ctx, r.ledger, r.owner, list, r.opts)
}

func TestInfoSourcesHTTPEndpointsAndOwnerAuthorization(t *testing.T) {
	feedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Example</title><item><title>Daily Note</title><link>https://example.com/1</link><guid>g1</guid><description>Fresh note for memory.</description></item></channel></rss>`))
	}))
	defer feedSrv.Close()

	ledger := assistant.NewMemoryLedger()
	srv := assistant.NewServerWithOptions(assistant.NewMemoryStore(), ledger, "", map[string]assistant.DeviceIdentity{
		"owner-tok": {OwnerID: "owner-1", DeviceID: "dev-1", Role: "user"},
		"other-tok": {OwnerID: "owner-2", DeviceID: "dev-2", Role: "user"},
	}, nil)
	runner := &stubInfoSourcesRunner{
		path:   filepath.Join(t.TempDir(), "info-sources.json"),
		ledger: ledger,
		owner:  "owner-1",
		opts:   sources.CrawlOptions{HTTPClient: feedSrv.Client(), AllowPrivateHosts: true},
	}
	srv.SetInfoSourcesRunner(runner, "owner-1")

	// Unauthorized owner must fail closed.
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/info-sources", nil)
	reqOther.Header.Set("Authorization", "Bearer other-tok")
	recOther := httptest.NewRecorder()
	srv.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-owner, got %d", recOther.Code)
	}

	// Empty object or null sources must be rejected so registry is never wiped accidentally.
	for _, bad := range []string{`{}`, `{"sources":null}`} {
		reqBad := httptest.NewRequest(http.MethodPut, "/v1/info-sources", bytes.NewBufferString(bad))
		reqBad.Header.Set("Authorization", "Bearer owner-tok")
		recBad := httptest.NewRecorder()
		srv.ServeHTTP(recBad, reqBad)
		if recBad.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d body=%s", bad, recBad.Code, recBad.Body.String())
		}
	}

	// Owner PUT saves sources and returns sha256; stale expected_sha256 must fail with 409 Conflict.
	payload := `{"sources":[{"id":"example-rss","kind":"rss","name":"Example RSS","feed_url":"` + feedSrv.URL + `/feed.xml"}]}`
	reqPut := httptest.NewRequest(http.MethodPut, "/v1/info-sources", bytes.NewBufferString(payload))
	reqPut.Header.Set("Authorization", "Bearer owner-tok")
	recPut := httptest.NewRecorder()
	srv.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /v1/info-sources status=%d body=%s", recPut.Code, recPut.Body.String())
	}
	reqStale := httptest.NewRequest(http.MethodPut, "/v1/info-sources", bytes.NewBufferString(`{"sources":[],"expected_sha256":"stale-sha"}`))
	reqStale.Header.Set("Authorization", "Bearer owner-tok")
	recStale := httptest.NewRecorder()
	srv.ServeHTTP(recStale, reqStale)
	if recStale.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for stale expected_sha256, got %d body=%s", recStale.Code, recStale.Body.String())
	}

	// Owner POST triggers crawl into memory ledger.
	reqCrawl := httptest.NewRequest(http.MethodPost, "/v1/info-sources/crawl", nil)
	reqCrawl.Header.Set("Authorization", "Bearer owner-tok")
	recCrawl := httptest.NewRecorder()
	srv.ServeHTTP(recCrawl, reqCrawl)
	if recCrawl.Code != http.StatusOK {
		t.Fatalf("POST /v1/info-sources/crawl status=%d body=%s", recCrawl.Code, recCrawl.Body.String())
	}
	var rep sources.CrawlReport
	if err := json.Unmarshal(recCrawl.Body.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Added != 1 || rep.SourcesChecked != 1 {
		t.Fatalf("unexpected crawl report: %+v", rep)
	}
}
