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
		AuthorizedOwnerID:  "owner-1",
		RequireSingleOwner: true,
		InfoSources:        runner,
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
	if !strings.Contains(rList, "x-sampledev (x): @sampledev") || strings.Contains(rList, "secret123") {
		t.Fatalf("unexpected list output (or leaked query token): %s", rList)
	}

	rCrawl := callIM("telegram:6460", "6460", "/sources crawl")
	if !strings.Contains(rCrawl, "added 1 new memory claim(s)") {
		t.Fatalf("expected 1 new memory claim from crawl, got: %s", rCrawl)
	}

	rRm := callIM("telegram:6460", "6460", "/sources remove x-sampledev")
	if !strings.Contains(rRm, "Removed source `x-sampledev`") {
		t.Fatalf("remove failed: %s", rRm)
	}
}
