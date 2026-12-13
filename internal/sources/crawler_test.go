package sources_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/sources"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestCrawlToMemorySupportsBlogAutoRSSAtomFallbackXAndIdempotency(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/blog-with-rss":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><head><title>Tech Blog</title><link rel="alternate" type="application/rss+xml" href="/feed.xml"></head><body>hello</body></html>`))
		case "/feed.xml":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Tech Blog</title>
<item><title>Go 1.24 Notes</title><link>/posts/go-124</link><guid>post-go-124</guid><description>&lt;p&gt;Pure Go stdlib RSS parsing.&lt;/p&gt;</description><pubDate>Sat, 05 Dec 2026 10:00:00 +0000</pubDate></item>
</channel></rss>`))
		case "/atom.xml":
			w.Header().Set("Content-Type", "application/atom+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom Feed</title>
<entry><id>atom-entry-1</id><title>Atom Systems Post</title><link rel="alternate" href="/atom/1"/><summary>Atom feed entry summary text.</summary><updated>2026-12-06T01:00:00Z</updated></entry>
</feed>`))
		case "/blog-no-rss":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><head><title>Plain Blog</title><meta name="description" content="Fallback HTML extraction works cleanly."></head><body><p>A detailed paragraph about personal AI infrastructure and memory ledgers.</p></body></html>`))
		case "/x-rss/sampledev":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>@sampledev</title>
<item><title>Shipping local-first memory search today</title><link>https://x.com/sampledev/status/1001</link><guid>1001</guid><description>Shipping local-first memory search today with zero cloud lock-in.</description></item>
</channel></rss>`))
		case "/2/" + "users/by/username/apidev":
			if r.Header.Get("Authorization") != "Bearer x-test-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": "42", "username": "apidev"}})
		case "/2/" + "users/42/tweets":
			if r.Header.Get("Authorization") != "Bearer x-test-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "9001", "text": "Daily X API v2 memory update from @apidev", "created_at": "2026-12-06T02:00:00Z"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ledger := assistant.NewMemoryLedger()
	srcs := []sources.Source{
		{ID: "tech-blog", Kind: sources.KindBlog, Name: "Tech Blog", URL: srv.URL + "/blog-with-rss", Tags: []string{"engineering"}},
		{ID: "atom-feed", Kind: sources.KindRSS, Name: "Atom Feed", FeedURL: srv.URL + "/atom.xml"},
		{ID: "plain-blog", Kind: sources.KindBlog, Name: "Plain Blog", URL: srv.URL + "/blog-no-rss"},
		{ID: "x-bridge", Kind: sources.KindX, Name: "@sampledev", Handle: "sampledev", FeedURL: srv.URL + "/x-rss/sampledev", Tags: []string{"ai"}},
		{ID: "x-api", Kind: sources.KindX, Name: "@apidev", Handle: "apidev"},
	}

	opts := sources.CrawlOptions{
		HTTPClient:        srv.Client(),
		XBearerToken:      "x-test-token",
		XAPIBaseURL:       srv.URL,
		AllowPrivateHosts: true,
		Now:               func() time.Time { return now },
	}

	rep1, err := sources.CrawlToMemory(ctx, ledger, "owner-1", srcs, opts)
	if err != nil {
		t.Fatalf("first crawl failed: %v", err)
	}
	if rep1.SourcesChecked != 5 || rep1.Added != 5 || rep1.Deduplicated != 0 || len(rep1.Errors) != 0 {
		t.Fatalf("unexpected first crawl report: %+v", rep1)
	}

	// Re-crawling the exact same items on a later day (advanced clock) must deduplicate cleanly with 0 new claims,
	// including undated items.
	optsDay2 := opts
	optsDay2.Now = func() time.Time { return now.Add(24 * time.Hour) }
	rep2, err := sources.CrawlToMemory(ctx, ledger, "owner-1", srcs, optsDay2)
	if err != nil {
		t.Fatalf("second crawl failed: %v", err)
	}
	if rep2.Added != 0 || rep2.Deduplicated != 5 || len(rep2.Errors) != 0 {
		t.Fatalf("expected full deduplication on second crawl with advanced clock, got %+v", rep2)
	}

	// Verify crawled memories are immediately retrievable by tag and keyword.
	blogMem, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID: "r-blog", OwnerID: "owner-1", Purpose: "assist", ModelRoute: "local", Tags: []string{"source:blog"},
	})
	if err != nil || len(blogMem.Items) != 2 {
		t.Fatalf("expected 2 blog memories, got %d err=%v", len(blogMem.Items), err)
	}
	xMem, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID: "r-x", OwnerID: "owner-1", Purpose: "assist", ModelRoute: "local", Tags: []string{"source:x"},
	})
	if err != nil || len(xMem.Items) != 2 {
		t.Fatalf("expected 2 x memories, got %d err=%v", len(xMem.Items), err)
	}
}

func TestBlocksPrivateLoopbackByDefault(t *testing.T) {
	ledger := assistant.NewMemoryLedger()
	rep, err := sources.CrawlToMemory(context.Background(), ledger, "owner-1", []sources.Source{
		{ID: "ssrf-test", Kind: sources.KindRSS, FeedURL: "http://127.0.0.1:18080/feed.xml"},
	}, sources.CrawlOptions{})
	if err != nil {
		t.Fatalf("unexpected fatal error: %v", err)
	}
	if rep.Added != 0 || len(rep.Errors) != 1 || !strings.Contains(rep.Errors[0].Error, "blocked") {
		t.Fatalf("expected SSRF block error, got %+v", rep)
	}
}

func TestLoadAndSaveSourcesFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "info-sources.json")
	empty, err := sources.LoadSourcesFile(path)
	if err != nil || len(empty) != 0 {
		t.Fatalf("missing file should load empty, got %v %v", empty, err)
	}
	saved, err := sources.SaveSourcesFile(path, []sources.Source{
		{ID: "my-blog", Kind: "blog", URL: "https://example.com/blog"},
		{ID: "my-x", Kind: "x", URL: "https://x.com/example_user"},
	})
	if err != nil {
		t.Fatalf("save failed: %v", err)
	}
	if len(saved) != 2 || saved[1].Handle != "example_user" {
		t.Fatalf("unexpected saved sources: %+v", saved)
	}
	loaded, err := sources.LoadSourcesFile(path)
	if err != nil || len(loaded) != 2 {
		t.Fatalf("reload failed: %+v %v", loaded, err)
	}
}

func TestSecurityAndEmptyFeedRegressions(t *testing.T) {
	ctx := context.Background()

	// 1. Blog fallback strips query tokens/credentials from stored public memory record.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/private-token-blog":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(`<!doctype html><html><head></head><body><p>A blog post body long enough for fallback extraction.</p></body></html>`))
		case "/empty.rss":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Empty RSS</title></channel></rss>`))
		case "/empty.atom":
			w.Header().Set("Content-Type", "application/atom+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"><title>Empty Atom</title></feed>`))
		case "/signed.rss":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Signed RSS</title><item><title>Signed Post</title><link>https://example.com/p1?sig=rss-secret-999</link><guid>sg1</guid><description>Summary text.</description></item></channel></rss>`))
		case "/signed.atom":
			w.Header().Set("Content-Type", "application/atom+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"><title>Signed Atom</title><entry><id>sa1</id><title>Signed Atom Post</title><link rel="alternate" href="https://example.com/a1?sig=atom-secret-888"/><summary>Atom summary.</summary></entry></feed>`))
		case "/2/" + "users/by/username/rediruser":
			http.Redirect(w, r, "https://evil.example.com/steal", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ledger := assistant.NewMemoryLedger()
	rep, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "tok-blog", Kind: sources.KindBlog, Name: "TokBlog", URL: srv.URL + "/private-token-blog?token=super-secret-sub-key"},
		{ID: "empty-rss", Kind: sources.KindRSS, FeedURL: srv.URL + "/empty.rss"},
		{ID: "empty-atom", Kind: sources.KindRSS, FeedURL: srv.URL + "/empty.atom"},
		{ID: "signed-rss", Kind: sources.KindRSS, FeedURL: srv.URL + "/signed.rss"},
		{ID: "signed-atom", Kind: sources.KindRSS, FeedURL: srv.URL + "/signed.atom"},
	}, sources.CrawlOptions{HTTPClient: srv.Client(), AllowPrivateHosts: true})
	if err != nil || len(rep.Errors) != 0 || rep.Added != 3 {
		t.Fatalf("expected 3 added and 0 errors (including empty RSS/Atom), got rep=%+v err=%v", rep, err)
	}
	res, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID: "r-sec", OwnerID: "owner-1", Purpose: "assist", ModelRoute: "local", Tags: []string{"info-source"},
	})
	if err != nil || len(res.Items) != 3 {
		t.Fatalf("retrieve failed: %v %+v", err, res.Items)
	}
	for _, it := range res.Items {
		for _, secret := range []string{"super-secret-sub-key", "rss-secret-999", "atom-secret-888"} {
			if strings.Contains(it.ContentBody, secret) || strings.Contains(it.Subject, secret) {
				t.Fatalf("query token %q leaked into public memory ledger: %+v", secret, it)
			}
		}
	}

	// 2. Bearer X API rejects cleartext HTTP when AllowPrivateHosts is false.
	repHTTP, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-clear", Kind: sources.KindX, Handle: "exampledev"},
	}, sources.CrawlOptions{XBearerToken: "secret-tok", XAPIBaseURL: "http://api.example.com"})
	if err != nil || len(repHTTP.Errors) != 1 || !strings.Contains(repHTTP.Errors[0].Error, "https") {
		t.Fatalf("expected https requirement error for bearer X API, got %+v err=%v", repHTTP, err)
	}

	// 3. Bearer X API refuses cross-origin redirect.
	repRedir, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-redir", Kind: sources.KindX, Handle: "rediruser"},
	}, sources.CrawlOptions{HTTPClient: srv.Client(), XBearerToken: "secret-tok", XAPIBaseURL: srv.URL, AllowPrivateHosts: true})
	if err != nil || len(repRedir.Errors) != 1 || !strings.Contains(repRedir.Errors[0].Error, "redirect") {
		t.Fatalf("expected cross-origin redirect refusal for bearer X API, got %+v err=%v", repRedir, err)
	}
}

func TestLoopbackXFeedBridgeAllowsAdminTemplateAndBlocksRedirectsAndUserSSRF(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/twitter/user/bridge_ok":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>@bridge_ok</title>
<item><title>Loopback OpenCLI X bridge post</title><link>https://x.com/bridge_ok/status/777</link><guid>777</guid><description>Loopback OpenCLI X bridge post body.</description></item>
</channel></rss>`))
		case "/twitter/user/bridge_redir":
			http.Redirect(w, r, "http://127.0.0.1:14300/internal", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ledger := assistant.NewMemoryLedger()
	// AllowPrivateHosts is FALSE (production default):
	// - Admin-configured literal loopback XFeedBaseURL succeeds.
	// - Redirects from the loopback bridge are refused.
	// - User-supplied loopback FeedURL on another source is still blocked.
	rep, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-ok", Kind: sources.KindX, Handle: "bridge_ok"},
		{ID: "x-redir", Kind: sources.KindX, Handle: "bridge_redir"},
		{ID: "user-ssrf", Kind: sources.KindX, Handle: "bridge_ok", FeedURL: srv.URL + "/twitter/user/bridge_ok"},
	}, sources.CrawlOptions{
		XFeedBaseURL: srv.URL + "/twitter/user/{handle}",
	})
	if err != nil {
		t.Fatalf("unexpected fatal error: %v", err)
	}
	if rep.Added != 1 || rep.SourcesChecked != 3 || len(rep.Errors) != 2 {
		t.Fatalf("expected 1 added and 2 errors (redirect + user SSRF), got %+v", rep)
	}
	var sawRedir, sawBlocked bool
	for _, ce := range rep.Errors {
		if ce.SourceID == "x-redir" && strings.Contains(ce.Error, "redirect") {
			sawRedir = true
		}
		if ce.SourceID == "user-ssrf" && strings.Contains(ce.Error, "blocked") {
			sawBlocked = true
		}
	}
	if !sawRedir || !sawBlocked {
		t.Fatalf("expected redirect refusal and user SSRF block, got errors=%+v", rep.Errors)
	}
}

func TestXBridgeForwardsConfiguredMaxItemsLimit(t *testing.T) {
	ctx := context.Background()
	var gotLimit string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotLimit = r.URL.Query().Get("limit")
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>X</title><item><title>Post</title><link>https://x.com/u/status/1</link><guid>1</guid></item></channel></rss>`))
	}))
	defer srv.Close()

	ledger := assistant.NewMemoryLedger()
	rep, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-custom-limit", Kind: sources.KindX, Handle: "sample_user", MaxItems: 35},
	}, sources.CrawlOptions{
		XFeedBaseURL: srv.URL + "/twitter/user/{handle}",
	})
	if err != nil {
		t.Fatalf("CrawlToMemory: %v", err)
	}
	if rep.Added != 1 || gotLimit != "35" {
		t.Fatalf("expected limit=35 forwarded to bridge, got limit=%q rep=%+v", gotLimit, rep)
	}
}

func TestPerSourceFrequencyDueFilteringAndErrorRetryCooldown(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	blogHits := 0
	xHits := 0
	xFail := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/blog"):
			blogHits++
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Blog</title><item><title>Blog Post</title><link>https://example.com/p1</link><guid>blog-1</guid></item></channel></rss>`))
		case strings.HasPrefix(r.URL.Path, "/x/"):
			xHits++
			if xFail {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>X</title><item><title>Tweet</title><link>https://x.com/u/status/1</link><guid>x-1</guid></item></channel></rss>`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Validation: invalid interval_seconds must be rejected.
	if _, err := sources.ValidateSources([]sources.Source{
		{ID: "too-fast", Kind: sources.KindX, Handle: "fast", IntervalSeconds: 60},
	}); err == nil {
		t.Fatal("expected interval_seconds < 300 to fail validation")
	}

	srcs := []sources.Source{
		{ID: "my-blog", Kind: sources.KindRSS, FeedURL: srv.URL + "/blog"}, // defaults to daily (86400s)
		{ID: "my-x", Kind: sources.KindX, Handle: "dev"},                   // defaults to hourly (3600s)
	}
	if srcs[0].EffectiveIntervalSeconds() != sources.DefaultFeedIntervalSeconds {
		t.Fatalf("expected blog default 86400s, got %d", srcs[0].EffectiveIntervalSeconds())
	}
	if srcs[1].EffectiveIntervalSeconds() != sources.DefaultXIntervalSeconds {
		t.Fatalf("expected x default 3600s, got %d", srcs[1].EffectiveIntervalSeconds())
	}

	ledger := assistant.NewMemoryLedger()
	statePath := filepath.Join(t.TempDir(), "info-sources.state.json")
	state := map[string]sources.SourceCrawlState{}

	// T+0: Both never crawled -> both due.
	rep0, err := sources.CrawlToMemory(ctx, ledger, "owner-1", srcs, sources.CrawlOptions{
		HTTPClient:        srv.Client(),
		XFeedBaseURL:      srv.URL + "/x/{handle}",
		AllowPrivateHosts: true,
		OnlyDue:           true,
		State:             state,
		Now:               func() time.Time { return baseTime },
	})
	if err != nil {
		t.Fatalf("T+0 crawl failed: %v", err)
	}
	if rep0.SourcesChecked != 2 || rep0.SourcesSkipped != 0 || rep0.Added != 2 {
		t.Fatalf("T+0 unexpected report: %+v", rep0)
	}
	state = sources.MergeCrawlOutcomes(srcs, state, rep0.SourceOutcomes)
	if err := sources.SaveCrawlStateFile(statePath, state); err != nil {
		t.Fatalf("SaveCrawlStateFile: %v", err)
	}
	reloaded, err := sources.LoadCrawlStateFile(statePath)
	if err != nil || reloaded["my-x"].LastCrawledAt.IsZero() {
		t.Fatalf("LoadCrawlStateFile roundtrip failed: err=%v state=%+v", err, reloaded)
	}

	// T+30m: Neither is due yet.
	if sources.AnySourceDue(srcs, reloaded, baseTime.Add(30*time.Minute)) {
		t.Fatal("expected no sources due at T+30m")
	}

	// T+1h: X is due, blog is skipped; simulate X bridge offline (503).
	xFail = true
	t1h := baseTime.Add(1 * time.Hour)
	rep1, err := sources.CrawlToMemory(ctx, ledger, "owner-1", srcs, sources.CrawlOptions{
		HTTPClient:        srv.Client(),
		XFeedBaseURL:      srv.URL + "/x/{handle}",
		AllowPrivateHosts: true,
		OnlyDue:           true,
		State:             reloaded,
		Now:               func() time.Time { return t1h },
	})
	if err != nil {
		t.Fatalf("T+1h crawl failed: %v", err)
	}
	if rep1.SourcesChecked != 1 || rep1.SourcesSkipped != 1 || len(rep1.Errors) != 1 || blogHits != 1 {
		t.Fatalf("T+1h expected only X checked (and errored), got rep=%+v blogHits=%d", rep1, blogHits)
	}
	reloaded = sources.MergeCrawlOutcomes(srcs, reloaded, rep1.SourceOutcomes)
	if !reloaded["my-x"].LastCrawledAt.Equal(baseTime) || reloaded["my-x"].LastError == "" {
		t.Fatalf("failed crawl must keep previous LastCrawledAt and record LastError, got %+v", reloaded["my-x"])
	}

	// T+1h05m: Within ErrorRetryCooldown (15m) -> must NOT hammer offline bridge.
	if sources.IsSourceDue(srcs[1], reloaded["my-x"], t1h.Add(5*time.Minute)) {
		t.Fatal("expected X source to respect error retry cooldown at T+1h05m")
	}

	// T+1h15m: Cooldown elapsed -> X retries automatically and succeeds once bridge is back.
	xFail = false
	tRetry := t1h.Add(sources.ErrorRetryCooldown)
	if !sources.IsSourceDue(srcs[1], reloaded["my-x"], tRetry) {
		t.Fatal("expected X source to become due again after error retry cooldown")
	}
	repRetry, err := sources.CrawlToMemory(ctx, ledger, "owner-1", srcs, sources.CrawlOptions{
		HTTPClient:        srv.Client(),
		XFeedBaseURL:      srv.URL + "/x/{handle}",
		AllowPrivateHosts: true,
		OnlyDue:           true,
		State:             reloaded,
		Now:               func() time.Time { return tRetry },
	})
	if err != nil || repRetry.SourcesChecked != 1 || len(repRetry.Errors) != 0 {
		t.Fatalf("expected X retry to succeed cleanly, err=%v rep=%+v", err, repRetry)
	}
	reloaded = sources.MergeCrawlOutcomes(srcs, reloaded, repRetry.SourceOutcomes)
	if reloaded["my-x"].LastError != "" || !reloaded["my-x"].LastCrawledAt.Equal(tRetry) {
		t.Fatalf("expected LastError cleared and LastCrawledAt updated on retry success, got %+v", reloaded["my-x"])
	}

	// T+24h: Blog becomes due again.
	if !sources.IsSourceDue(srcs[0], reloaded["my-blog"], baseTime.Add(24*time.Hour)) {
		t.Fatal("expected daily blog to be due at T+24h")
	}
}

func TestXBridgeFallbackChainUsesSecondaryWhenPrimaryUnavailable(t *testing.T) {
	ctx := context.Background()
	var primaryCalls, fallbackCalls int

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls++
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls++
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>@macuser</title><item><title>Served from Mac fallback</title><link>https://x.com/macuser/status/777</link><guid>777</guid><description>Mac bridge succeeded when Windows was offline.</description></item></channel></rss>`))
	}))
	defer fallbackSrv.Close()

	ledger := assistant.NewMemoryLedger()
	rep, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-mac-fallback", Kind: sources.KindX, Handle: "macuser"},
	}, sources.CrawlOptions{
		XFeedBaseURL:      primarySrv.URL + "/twitter/user/{handle}",
		XFeedFallbackURLs: []string{fallbackSrv.URL + "/twitter/user/{handle}"},
	})
	if err != nil {
		t.Fatalf("CrawlToMemory failed: %v", err)
	}
	if rep.Added != 1 || len(rep.Errors) != 0 || primaryCalls != 1 || fallbackCalls != 1 {
		t.Fatalf("expected primary tried once and fallback succeeded, primaryCalls=%d fallbackCalls=%d rep=%+v", primaryCalls, fallbackCalls, rep)
	}

	// When primary is healthy, fallback must not be called.
	var healthyCalls, unusedFallbackCalls int
	healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		healthyCalls++
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>@winuser</title><item><title>Served from Windows primary</title><link>https://x.com/winuser/status/888</link><guid>888</guid></item></channel></rss>`))
	}))
	defer healthySrv.Close()
	unusedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unusedFallbackCalls++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer unusedSrv.Close()

	rep2, err := sources.CrawlToMemory(ctx, ledger, "owner-1", []sources.Source{
		{ID: "x-win-primary", Kind: sources.KindX, Handle: "winuser"},
	}, sources.CrawlOptions{
		XFeedBaseURL:      healthySrv.URL + "/twitter/user/{handle}",
		XFeedFallbackURLs: []string{unusedSrv.URL + "/twitter/user/{handle}"},
	})
	if err != nil || rep2.Added != 1 || healthyCalls != 1 || unusedFallbackCalls != 0 {
		t.Fatalf("expected healthy primary to skip fallback, healthy=%d unused=%d rep=%+v", healthyCalls, unusedFallbackCalls, rep2)
	}
}

func TestParseAndFormatIntervalToken(t *testing.T) {
	cases := map[string]int{
		"":        0,
		"default": 0,
		"hourly":  3600,
		"6h":      21600,
		"daily":   86400,
		"weekly":  604800,
		"30m":     1800,
		"900":     900,
	}
	for tok, want := range cases {
		got, err := sources.ParseIntervalToken(tok)
		if err != nil || got != want {
			t.Fatalf("ParseIntervalToken(%q) = (%d, %v), want (%d, nil)", tok, got, err, want)
		}
	}
	if _, err := sources.ParseIntervalToken("60s"); err == nil {
		t.Fatal("expected 60s to fail min interval check")
	}
	if sources.FormatIntervalHuman(3600) != "hourly" || sources.FormatIntervalHuman(86400) != "daily" || sources.FormatIntervalHuman(21600) != "every 6h" {
		t.Fatalf("unexpected FormatIntervalHuman output")
	}
}
