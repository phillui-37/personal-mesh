package assistant_test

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

func TestSourcesOwnerCommandIMLifecycleAndAuth(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	feedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/feed.xml":
			w.Header().Set("Content-Type", "application/rss+xml")
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Example</title><item><title>IM Added Post</title><link>https://example.com/im-1</link><guid>im-1</guid><description>Crawled via IM command.</description></item></channel></rss>`))
		case "/forbidden.xml":
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer feedSrv.Close()

	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	runner := &stubInfoSourcesRunner{
		path:   filepath.Join(t.TempDir(), "info-sources.json"),
		ledger: ledger,
		owner:  "owner-1",
		opts:   sources.CrawlOptions{HTTPClient: feedSrv.Client(), AllowPrivateHosts: true},
	}

	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		RequireSingleOwner:    true,
		InfoSources:           runner,
		AllowedTelegramActors: []string{"6460"},
	})

	callIM := func(source, actor, text string) string {
		t.Helper()
		payload, _ := json.Marshal(map[string]string{"text": text})
		out, err := rec(ctx, assistant.StoredSignal{
			Seq: 1,
			Signal: contracts.Signal{
				SchemaVersion: "1",
				Source:        source,
				Actor:         actor,
				EventID:       "ev-" + text,
				Kind:          "user.message",
				Lane:          contracts.LaneInteractive,
				Payload:       payload,
			},
		})
		if err != nil {
			t.Fatalf("command %q error: %v", text, err)
		}
		if out.Reply == nil {
			t.Fatalf("command %q produced nil reply", text)
		}
		return out.Reply.Text
	}

	// 1. Untrusted channel or mismatched web owner must fail closed.
	if reply := callIM("webhook:ext", "owner-1", "/sources"); !strings.Contains(reply, "Unauthorized") {
		t.Fatalf("expected Unauthorized for webhook source, got: %s", reply)
	}
	if reply := callIM("web:dev-2", "other-user", "/sources"); !strings.Contains(reply, "Unauthorized") {
		t.Fatalf("expected Unauthorized for wrong web owner, got: %s", reply)
	}
	if reply := callIM("telegram:6460", "", "/sources"); !strings.Contains(reply, "Unauthorized") {
		t.Fatalf("expected Unauthorized for empty telegram actor, got: %s", reply)
	}
	if reply := callIM("telegram:9999", "9999", "/sources"); !strings.Contains(reply, "Unauthorized") {
		t.Fatalf("expected Unauthorized for non-allowlisted telegram actor, got: %s", reply)
	}
	if reply := callIM("web:dev-1", "Owner-1", "/sources"); !strings.Contains(reply, "Unauthorized") {
		t.Fatalf("expected exact case-sensitive owner check to reject Owner-1 for owner-1, got: %s", reply)
	}

	// 2. Telegram owner can add rss, blog, x sources, list (with query redacted), crawl, and remove.
	rAddRSS := callIM("telegram:6460", "6460", "/sources add rss "+feedSrv.URL+"/feed.xml?token=secret123 ai,dev")
	if !strings.Contains(rAddRSS, "Added rss source") {
		t.Fatalf("add rss failed: %s", rAddRSS)
	}
	rAddX := callIM("telegram:6460", "6460", "/sources add x @sampledev ai")
	if !strings.Contains(rAddX, "Added x source `x-sampledev`") {
		t.Fatalf("add x failed: %s", rAddX)
	}

	rList := callIM("web:dev-1", "owner-1", "/sources")
	if !strings.Contains(rList, "x-sampledev (x): @sampledev") || !strings.Contains(rList, "hourly") || strings.Contains(rList, "secret123") {
		t.Fatalf("unexpected list output (or leaked query token): %s", rList)
	}

	rFreq := callIM("telegram:6460", "6460", "/sources freq x-sampledev 6h")
	if !strings.Contains(rFreq, "Updated `x-sampledev` crawl frequency to every 6h.") {
		t.Fatalf("freq update failed: %s", rFreq)
	}
	rFreqBad := callIM("telegram:6460", "6460", "/sources freq x-sampledev 10s")
	if !strings.Contains(rFreqBad, "Invalid frequency") {
		t.Fatalf("expected invalid frequency rejection, got: %s", rFreqBad)
	}
	rFreqReset := callIM("telegram:6460", "6460", "/sources freq x-sampledev default")
	if !strings.Contains(rFreqReset, "hourly (default)") {
		t.Fatalf("expected reset to hourly (default), got: %s", rFreqReset)
	}

	rCrawl := callIM("telegram:6460", "6460", "/sources crawl")
	if !strings.Contains(rCrawl, "added 1 new memory claim(s)") {
		t.Fatalf("expected 1 new memory claim from crawl, got: %s", rCrawl)
	}

	rRm := callIM("telegram:6460", "6460", "/sources remove x-sampledev")
	if !strings.Contains(rRm, "Removed source `x-sampledev`") {
		t.Fatalf("remove failed: %s", rRm)
	}

	// 3. Replaying the same add command must be idempotent (no duplicate source created).
	rDup := callIM("telegram:6460", "6460", "/sources add rss "+feedSrv.URL+"/feed.xml?token=secret123 ai,dev")
	if !strings.Contains(rDup, "already configured") {
		t.Fatalf("expected idempotent already-configured reply on replay, got: %s", rDup)
	}

	// 4. Token-bearing feed returning HTTP 403 must NOT leak query token in crawl error reply.
	_ = callIM("telegram:6460", "6460", "/sources add rss "+feedSrv.URL+"/forbidden.xml?api_key=leak-me-not")
	rErrCrawl := callIM("telegram:6460", "6460", "/sources crawl")
	if !strings.Contains(rErrCrawl, "HTTP 403") || strings.Contains(rErrCrawl, "leak-me-not") {
		t.Fatalf("expected sanitized 403 error without secret token, got: %s", rErrCrawl)
	}

	// 5. Invalid URL parse failure during redaction must not leak query token.
	rInvalidURL := callIM("telegram:6460", "6460", "/sources add rss https://example.org/%zz?token=private-bad-url")
	if strings.Contains(rInvalidURL, "private-bad-url") {
		t.Fatalf("invalid URL error leaked query token: %s", rInvalidURL)
	}

	// 6. X URL add replay derives handle before dedup; case-sensitive RSS paths remain distinct.
	rXURL1 := callIM("telegram:6460", "6460", "/sources add x https://x.com/urlhandle")
	if !strings.Contains(rXURL1, "Added x source") {
		t.Fatalf("add x by URL failed: %s", rXURL1)
	}
	rXURL2 := callIM("telegram:6460", "6460", "/sources add x https://x.com/urlhandle")
	if !strings.Contains(rXURL2, "already configured") {
		t.Fatalf("expected idempotent reply on x URL replay, got: %s", rXURL2)
	}
	rCase1 := callIM("telegram:6460", "6460", "/sources add rss "+feedSrv.URL+"/News.xml")
	rCase2 := callIM("telegram:6460", "6460", "/sources add rss "+feedSrv.URL+"/news.xml")
	if !strings.Contains(rCase1, "Added rss source") || !strings.Contains(rCase2, "Added rss source") {
		t.Fatalf("case-distinct feed paths should both be added: %q | %q", rCase1, rCase2)
	}

	// 7. Explicit InfoSourcesOwnerID mismatch must deny even the fleet owner on web.
	recSeparateOwner := assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
		AuthorizedOwnerID:  "owner-a",
		InfoSourcesOwnerID: "owner-b",
		RequireSingleOwner: true,
		InfoSources:        runner,
	})
	payload, _ := json.Marshal(map[string]string{"text": "/sources"})
	denied, err := recSeparateOwner(ctx, assistant.StoredSignal{
		Seq: 2,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "web:dev-a", Actor: "owner-a", EventID: "ev-wrong-owner",
			Kind: "user.message", Lane: contracts.LaneInteractive, Payload: payload,
		},
	})
	if err != nil || denied.Reply == nil || !strings.Contains(denied.Reply.Text, "Unauthorized") {
		t.Fatalf("expected Unauthorized when InfoSourcesOwnerID != web actor, got %+v err=%v", denied.Reply, err)
	}

	// 8. Multi-owner fleet (AuthorizedOwnerID empty with RequireSingleOwner=true) must deny Telegram even when InfoSourcesOwnerID is set.
	recMultiOwner := assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
		AuthorizedOwnerID:     "",
		InfoSourcesOwnerID:    "owner-b",
		RequireSingleOwner:    true,
		InfoSources:           runner,
		AllowedTelegramActors: []string{"6460"},
	})
	deniedTG, err := recMultiOwner(ctx, assistant.StoredSignal{
		Seq: 3,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "telegram:6460", Actor: "6460", EventID: "ev-multi-tg",
			Kind: "user.message", Lane: contracts.LaneInteractive, Payload: payload,
		},
	})
	if err != nil || deniedTG.Reply == nil || !strings.Contains(deniedTG.Reply.Text, "Unauthorized") {
		t.Fatalf("expected Unauthorized for Telegram in multi-owner fleet, got %+v err=%v", deniedTG.Reply, err)
	}
}
