package logagent

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

func TestLogWorkerEndToEndOfflineSpoolRotationAndAntiLoop(t *testing.T) {
	ctx := context.Background()
	logDB, err := assistant.OpenSQLiteComponentLogDB(ctx, filepath.Join(t.TempDir(), "logs.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteComponentLogDB: %v", err)
	}
	defer logDB.Close()

	deviceTokens := map[string]assistant.DeviceIdentity{
		"tok-owner": {OwnerID: "owner-1", DeviceID: "macbook", Role: "user"},
		"tok-xps":   {OwnerID: "owner-1", DeviceID: "xps-9520", Role: "worker"},
	}
	srv := assistant.NewServerWithOptions(
		assistant.NewMemoryStore(),
		assistant.NewMemoryLedger(),
		"",
		deviceTokens,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	store := assistant.NewComponentLogStore(logDB, assistant.DialectSQLite)
	srv.SetComponentLogStore(store)
	// Start with log_ingest disabled to test offline/disabled spooling first.
	srv.SetCockpit(assistant.CockpitConfig{Enabled: true}, "owner-1", []string{"edge-local-secret-999"})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	logDir := t.TempDir()
	stateDir := t.TempDir()
	edgeLog := filepath.Join(logDir, "model-edge.log")
	bridgeLog := filepath.Join(logDir, "x-bridge.log")
	missingLog := filepath.Join(logDir, "not-started-yet.log")

	if err := os.WriteFile(edgeLog, []byte(
		`{"time":"2026-12-20T06:00:00Z","level":"INFO","msg":"router booted with edge-local-secret-999","port":14000}`+"\n"+
			`{"time":"2026-12-20T06:00:01Z","level":"DEBUG","msg":"debug should be dropped"}`+"\n"+
			`{"time":"2026-12-20T06:00:02Z","level":"WARN","msg":"internal retry","log_agent_internal":true}`+"\n",
	), 0o600); err != nil {
		t.Fatalf("write edgeLog: %v", err)
	}
	if err := os.WriteFile(bridgeLog, []byte(
		"2026-12-20T06:00:03Z ERROR x-bridge upstream timeout Authorization: Bearer supersecrettoken123\n",
	), 0o600); err != nil {
		t.Fatalf("write bridgeLog: %v", err)
	}

	worker, err := NewWorker(Config{
		Enabled:       true,
		ServerURL:     ts.URL,
		DeviceID:      "xps-9520",
		StateDir:      stateDir,
		MinLevel:      "info",
		MaxSpoolBytes: 128 << 10,
		Sources: map[string]string{
			"model-edge": edgeLog,
			"x-bridge":   bridgeLog,
			"pm-mcp":     missingLog, // dynamic / not running yet -> should not fail
		},
	}, "tok-xps", []string{"edge-local-secret-999"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	now := time.Date(2026, 12, 20, 6, 1, 0, 0, time.UTC)
	worker.clock = func() time.Time { return now }

	// 1. Server has log_ingest disabled -> worker collects & spools locally without crashing.
	st1, err := worker.Tick(ctx)
	if err != nil {
		t.Fatalf("Tick 1: %v", err)
	}
	if st1.Collected != 2 || st1.Sent != 0 || st1.Spooled != 2 {
		t.Fatalf("unexpected Tick 1 stats: %+v", st1)
	}

	// 2. Enable opt-in ingest on server and advance clock past backoff -> spool flushes cleanly!
	srv.UpdateCockpitRuntime(assistant.CockpitConfig{
		Enabled: true,
		LogIngest: assistant.LogIngestConfig{
			Enabled:             true,
			MinLevel:            "info",
			RetentionDays:       7,
			MaxEntriesPerSource: 1000,
		},
	})
	now = now.Add(5 * time.Second)
	st2, err := worker.Tick(ctx)
	if err != nil {
		t.Fatalf("Tick 2: %v", err)
	}
	if st2.Collected != 0 || st2.Sent != 2 || st2.Spooled != 0 {
		t.Fatalf("unexpected Tick 2 stats: %+v", st2)
	}

	// 3. Simulate log rotation (overwrite file with brand-new header) -> worker resets offset and ships new line.
	if err := os.WriteFile(edgeLog, []byte(
		`{"time":"2026-12-20T06:02:00Z","level":"ERROR","msg":"post-rotation crash"}`+"\n",
	), 0o600); err != nil {
		t.Fatalf("rotate edgeLog: %v", err)
	}
	now = now.Add(5 * time.Second)
	st3, err := worker.Tick(ctx)
	if err != nil {
		t.Fatalf("Tick 3: %v", err)
	}
	if st3.Collected != 1 || st3.Sent != 1 || st3.Spooled != 0 {
		t.Fatalf("unexpected Tick 3 stats: %+v", st3)
	}

	// 4. Verify persisted entries are redacted, anti-loop filtered, and complete across both components.
	entries, _, _, err := store.Query(ctx, assistant.ComponentLogQueryFilter{DeviceID: "xps-9520", Limit: 20})
	if err != nil {
		t.Fatalf("store.Query: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 persisted entries, got %d: %+v", len(entries), entries)
	}
	for _, e := range entries {
		if strings.Contains(e.Message, "edge-local-secret-999") || strings.Contains(e.Message, "supersecrettoken123") {
			t.Fatalf("secret leaked in entry: %+v", e)
		}
		if strings.Contains(e.Message, "internal retry") {
			t.Fatalf("anti-loop internal entry should have been skipped: %+v", e)
		}
	}
}
