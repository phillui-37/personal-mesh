package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

func TestComponentLogsOptInDisabledByDefaultAndIdentityEnforcement(t *testing.T) {
	ctx := context.Background()
	logDB, err := assistant.OpenSQLiteComponentLogDB(ctx, filepath.Join(t.TempDir(), "logs.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteComponentLogDB: %v", err)
	}
	defer logDB.Close()

	deviceTokens := map[string]assistant.DeviceIdentity{
		"tok-owner":  {OwnerID: "owner-1", DeviceID: "macbook", Role: "user"},
		"tok-worker": {OwnerID: "owner-1", DeviceID: "xps-9520", Role: "worker"},
	}
	srv := assistant.NewServerWithOptions(
		assistant.NewMemoryStore(),
		assistant.NewMemoryLedger(),
		"",
		deviceTokens,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	srv.SetComponentLogStore(assistant.NewComponentLogStore(logDB, assistant.DialectSQLite))
	srv.SetCockpit(assistant.CockpitConfig{Enabled: true}, "owner-1", []string{"super-secret-token-value"})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	payload := `{"entries":[{"component":"model-edge","level":"INFO","message":"boot ok"}]}`

	// 1. Disabled by default (opt-in) -> 503 log_ingest_disabled.
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/devices/xps-9520/logs/ingest", strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer tok-worker")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ingest disabled req: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("disabled ingest status=%d, want 503", resp.StatusCode)
	}

	// 2. Enable opt-in ingest live via UpdateCockpitRuntime.
	srv.UpdateCockpitRuntime(assistant.CockpitConfig{
		Enabled: true,
		LogIngest: assistant.LogIngestConfig{
			Enabled:              true,
			MinLevel:             "info",
			RetentionDays:        7,
			MaxEntriesPerSource:  100,
			MaxRequestsPerMinute: 10,
		},
	})

	// 3. Cross-device spoofing rejected (xps-9520 token trying to ingest as macbook) -> 403.
	spoofReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/devices/macbook/logs/ingest", strings.NewReader(payload))
	spoofReq.Header.Set("Authorization", "Bearer tok-worker")
	spoofResp, err := http.DefaultClient.Do(spoofReq)
	if err != nil {
		t.Fatalf("spoof req: %v", err)
	}
	spoofResp.Body.Close()
	if spoofResp.StatusCode != http.StatusForbidden {
		t.Fatalf("spoof status=%d, want 403", spoofResp.StatusCode)
	}

	// 4. Worker token ingesting its own device succeeds, redacts secrets, drops DEBUG below min_level.
	syntheticPAT := "ghp_" + strings.Repeat("a", 20)
	ingestBody := map[string]any{
		"entries": []map[string]any{
			{
				"component":   "model-edge",
				"ts":          time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339),
				"level":       "DEBUG",
				"message":     "verbose debug line",
				"source_file": "/var/log/private/model-edge.log",
			},
			{
				"component":   "model-edge",
				"ts":          time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339),
				"level":       "ERROR",
				"message":     "upstream failed Authorization: Bearer abcdef1234567890 secret=super-secret-token-value",
				"attrs_json":  `{"pat":"` + syntheticPAT + `"}`,
				"source_file": "/var/log/private/model-edge.log",
			},
		},
	}
	raw, _ := json.Marshal(ingestBody)
	okReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/devices/xps-9520/logs/ingest", bytes.NewReader(raw))
	okReq.Header.Set("Authorization", "Bearer tok-worker")
	okResp, err := http.DefaultClient.Do(okReq)
	if err != nil {
		t.Fatalf("ok ingest req: %v", err)
	}
	defer okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(okResp.Body)
		t.Fatalf("ok ingest status=%d body=%s", okResp.StatusCode, string(b))
	}
	var ingestOut assistant.ComponentLogIngestResponse
	if err := json.NewDecoder(okResp.Body).Decode(&ingestOut); err != nil {
		t.Fatalf("decode ingest resp: %v", err)
	}
	if ingestOut.Accepted != 1 || ingestOut.DroppedLevel != 1 {
		t.Fatalf("unexpected ingest counts: %+v", ingestOut)
	}

	// 5. Worker token cannot query Cockpit logs (owner user role only) -> 403.
	wQueryReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/logs/query", nil)
	wQueryReq.Header.Set("Authorization", "Bearer tok-worker")
	wQueryResp, err := http.DefaultClient.Do(wQueryReq)
	if err != nil {
		t.Fatalf("worker query req: %v", err)
	}
	wQueryResp.Body.Close()
	if wQueryResp.StatusCode != http.StatusForbidden {
		t.Fatalf("worker query status=%d, want 403", wQueryResp.StatusCode)
	}

	// 6. Owner queries logs & sources: secrets redacted, host dir stripped to basename.
	qReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/logs/query?device_id=xps-9520&component=model-edge&level=warn&q=upstream", nil)
	qReq.Header.Set("Authorization", "Bearer tok-owner")
	qResp, err := http.DefaultClient.Do(qReq)
	if err != nil {
		t.Fatalf("owner query req: %v", err)
	}
	defer qResp.Body.Close()
	if qResp.StatusCode != http.StatusOK {
		t.Fatalf("owner query status=%d", qResp.StatusCode)
	}
	var qOut assistant.ComponentLogQueryResponse
	if err := json.NewDecoder(qResp.Body).Decode(&qOut); err != nil {
		t.Fatalf("decode query resp: %v", err)
	}
	if len(qOut.Entries) != 1 {
		t.Fatalf("entries=%d, want 1", len(qOut.Entries))
	}
	entry := qOut.Entries[0]
	if strings.Contains(entry.Message, "super-secret-token-value") || strings.Contains(entry.Message, "abcdef1234567890") {
		t.Fatalf("message leaked secret: %q", entry.Message)
	}
	if strings.Contains(entry.AttrsJSON, syntheticPAT) {
		t.Fatalf("attrs_json leaked PAT: %q", entry.AttrsJSON)
	}
	if entry.SourceFile != "model-edge.log" {
		t.Fatalf("source_file=%q, want basename model-edge.log", entry.SourceFile)
	}

	// 7. Sources endpoint lists xps-9520/model-edge as online.
	sReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/logs/sources", nil)
	sReq.Header.Set("Authorization", "Bearer tok-owner")
	sResp, err := http.DefaultClient.Do(sReq)
	if err != nil {
		t.Fatalf("sources req: %v", err)
	}
	defer sResp.Body.Close()
	var sOut assistant.ComponentLogSourcesResponse
	if err := json.NewDecoder(sResp.Body).Decode(&sOut); err != nil {
		t.Fatalf("decode sources: %v", err)
	}
	if !sOut.IngestEnabled || len(sOut.Sources) != 1 || sOut.Sources[0].DeviceID != "xps-9520" || sOut.Sources[0].DeviceStatus != "online" {
		t.Fatalf("unexpected sources response: %+v", sOut)
	}
}

func TestComponentLogStoreRetentionCapPaginationAndOfflineStatus(t *testing.T) {
	ctx := context.Background()
	db, dialect, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	store := assistant.NewComponentLogStore(db, dialect)
	baseTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	// Ingest an old offline device batch (10 days ago) and a recent capped batch.
	oldTime := baseTime.AddDate(0, 0, -10)
	_, err = store.IngestBatch(ctx, "laptop-offline", []assistant.ComponentLogEntry{
		{Component: "companiond", Timestamp: oldTime, Level: "ERROR", Message: "crash before sleep"},
	}, assistant.LogIngestConfig{Enabled: true, MinLevel: "info", MaxEntriesPerSource: 100}, nil, oldTime)
	if err != nil {
		t.Fatalf("ingest old batch: %v", err)
	}

	// Ingest 120 entries with MaxEntriesPerSource=100 -> oldest 20 trimmed immediately.
	entries := make([]assistant.ComponentLogEntry, 0, 120)
	for i := 0; i < 120; i++ {
		entries = append(entries, assistant.ComponentLogEntry{
			Component: "model-hub",
			Timestamp: baseTime.Add(time.Duration(i) * time.Second),
			Level:     "INFO",
			Message:   "tick-" + string(rune('a'+(i%26))),
		})
	}
	ingestResp, err := store.IngestBatch(ctx, "vps-1", entries, assistant.LogIngestConfig{
		Enabled:             true,
		MinLevel:            "info",
		MaxEntriesPerSource: 100,
		MaxBatchEntries:     200,
	}, nil, baseTime.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("ingest capped batch: %v", err)
	}
	if ingestResp.Accepted != 120 || ingestResp.Trimmed != 20 {
		t.Fatalf("expected accepted=120 trimmed=20, got %+v", ingestResp)
	}

	// Verify offline device shows up as "offline" while its logs remain queryable before TTL prune.
	sources, err := store.ListSources(ctx)
	if err != nil {
		t.Fatalf("ListSources: %v", err)
	}
	enriched := assistant.EnrichComponentLogSources(sources, nil, baseTime.Add(3*time.Minute))
	foundOffline := false
	for _, src := range enriched {
		if src.DeviceID == "laptop-offline" {
			foundOffline = true
			if src.DeviceStatus != "offline" {
				t.Fatalf("laptop-offline status=%q, want offline", src.DeviceStatus)
			}
		}
	}
	if !foundOffline {
		t.Fatalf("expected laptop-offline in enriched sources: %+v", enriched)
	}

	// Verify cursor pagination returns non-overlapping pages.
	page1, nextID, hasMore, err := store.Query(ctx, assistant.ComponentLogQueryFilter{
		DeviceID:  "vps-1",
		Component: "model-hub",
		Limit:     40,
	})
	if err != nil || !hasMore || len(page1) != 40 || nextID <= 0 {
		t.Fatalf("page1 err=%v len=%d hasMore=%v nextID=%d", err, len(page1), hasMore, nextID)
	}
	page2, _, _, err := store.Query(ctx, assistant.ComponentLogQueryFilter{
		DeviceID:  "vps-1",
		Component: "model-hub",
		BeforeID:  nextID,
		Limit:     40,
	})
	if err != nil || len(page2) != 40 || page2[0].ID >= page1[len(page1)-1].ID {
		t.Fatalf("page2 pagination mismatch: err=%v len=%d", err, len(page2))
	}

	// RunDBHousekeep prunes the 10-day-old laptop-offline entry with default 7-day retention.
	dryRep, err := assistant.RunDBHousekeep(ctx, db, dialect, assistant.HousekeepConfig{ComponentLogsDays: 7}, true, baseTime.Add(3*time.Minute))
	if err != nil || dryRep.ComponentLogsPruned != 1 {
		t.Fatalf("housekeep dryRun err=%v pruned=%d, want 1", err, dryRep.ComponentLogsPruned)
	}
	hkRep, err := assistant.RunDBHousekeep(ctx, db, dialect, assistant.HousekeepConfig{ComponentLogsDays: 7}, false, baseTime.Add(3*time.Minute))
	if err != nil || hkRep.ComponentLogsPruned != 1 {
		t.Fatalf("housekeep prune err=%v pruned=%d, want 1", err, hkRep.ComponentLogsPruned)
	}
	remainingOld, _, _, err := store.Query(ctx, assistant.ComponentLogQueryFilter{DeviceID: "laptop-offline"})
	if err != nil || len(remainingOld) != 0 {
		t.Fatalf("expected 0 remaining expired logs, got %d (err=%v)", len(remainingOld), err)
	}
}
