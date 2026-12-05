package guards

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestStaticGuardToggle(t *testing.T) {
	g := NewStaticGuard(contracts.GuardReady, "")
	st := g.Status(context.Background())
	if st.State != contracts.GuardReady || st.Reason != "" || st.CheckedAt.IsZero() {
		t.Fatalf("unexpected initial status: %+v", st)
	}

	g.Set(contracts.GuardBusy, DefaultGamingGuardReason)
	st = g.Status(context.Background())
	if st.State != contracts.GuardBusy || st.Reason != DefaultGamingGuardReason {
		t.Fatalf("unexpected toggled status: %+v", st)
	}

	payload := GuardBusyErrorPayload(st)
	if payload.Error.Code != "node_guard_busy" || payload.Error.Reason != DefaultGamingGuardReason {
		t.Fatalf("unexpected error payload: %+v", payload)
	}
}

func TestFileGuardJSONAndPlainTextAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "guard.json")
	fixedNow := func() time.Time { return time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC) }

	g := NewFileGuard(path, WithFileClock(fixedNow))
	// Missing file defaults to ready.
	st := g.Status(context.Background())
	if st.State != contracts.GuardReady || !st.CheckedAt.Equal(fixedNow()) {
		t.Fatalf("expected missing file to be ready, got %+v", st)
	}

	// JSON busy state via helper.
	if err := WriteFileGuardState(path, contracts.GuardBusy, DefaultGamingGuardReason); err != nil {
		t.Fatalf("write guard state: %v", err)
	}
	st = g.Status(context.Background())
	if st.State != contracts.GuardBusy || st.Reason != DefaultGamingGuardReason {
		t.Fatalf("expected busy gaming guard, got %+v", st)
	}

	// Plain text state:reason format.
	if err := os.WriteFile(path, []byte("draining:maintenance\n"), 0o600); err != nil {
		t.Fatalf("write plain guard file: %v", err)
	}
	st = g.Status(context.Background())
	if st.State != contracts.GuardDraining || st.Reason != "maintenance" {
		t.Fatalf("expected draining maintenance, got %+v", st)
	}

	// Invalid JSON fails closed as offline.
	if err := os.WriteFile(path, []byte(`{"state":"busy","unknown":true}`), 0o600); err != nil {
		t.Fatalf("write invalid guard file: %v", err)
	}
	st = g.Status(context.Background())
	if st.State != contracts.GuardOffline || st.Reason != "guard_file_invalid" {
		t.Fatalf("expected fail-closed offline on invalid JSON, got %+v", st)
	}

	// Missing state override option.
	gMissingBusy := NewFileGuard(filepath.Join(dir, "absent.json"), WithMissingState(contracts.GuardBusy, "awaiting_init"))
	st = gMissingBusy.Status(context.Background())
	if st.State != contracts.GuardBusy || st.Reason != "awaiting_init" {
		t.Fatalf("expected custom missing state, got %+v", st)
	}
}

func TestFileGuardMissingAndFreshness(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "guard.json")
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	for _, tc := range []struct {
		reason string
		want   string
	}{{"", "guard_file_missing"}, {"custom_missing", "custom_missing"}} {
		st := NewFileGuard(filepath.Join(dir, tc.want), WithFileClock(clock), WithFailClosedOnMissing(tc.reason)).Status(ctx)
		if st.State != contracts.GuardOffline || st.Reason != tc.want {
			t.Fatalf("missing file status = %+v, want offline/%s", st, tc.want)
		}
	}

	g := NewFileGuard(path, WithFileClock(clock), WithMaxAge(15*time.Second))
	write := func(at time.Time) contracts.GuardStatus {
		t.Helper()
		if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", at); err != nil {
			t.Fatal(err)
		}
		return g.Status(ctx)
	}
	if st := write(now); st.State != contracts.GuardReady {
		t.Fatalf("fresh status = %+v", st)
	}
	if st := write(now.Add(-16 * time.Second)); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
		t.Fatalf("stale status = %+v", st)
	}
	if st := write(now.Add(6 * time.Second)); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
		t.Fatalf("future status = %+v", st)
	}
	if st := write(now.Add(5 * time.Second)); st.State != contracts.GuardReady {
		t.Fatalf("within-skew status = %+v", st)
	}
	gZeroSkew := NewFileGuard(path, WithFileClock(clock), WithMaxAge(15*time.Second), WithMaxFutureSkew(0))
	if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if st := gZeroSkew.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
		t.Fatalf("zero-skew status = %+v", st)
	}
	if err := os.WriteFile(path, []byte(`{"state":"ready","updated_at":"0001-01-01T00:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
		t.Fatalf("zero timestamp status = %+v", st)
	}
	if err := os.WriteFile(path, []byte(`{"state":"ready","updated_at":null}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, now, now); err != nil {
		t.Fatal(err)
	}
	if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
		t.Fatalf("null timestamp status = %+v", st)
	}
	for _, content := range []string{
		`{"state":"ready","updated_at":"2026-11-24T14:59:44Z","updated_at":"2026-11-24T15:00:00Z"}`,
		`{"state":"ready","updated_at":"2026-11-24T14:59:44Z","UPDATED_AT":"2026-11-24T15:00:00Z"}`,
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_invalid" {
			t.Fatalf("duplicate timestamp status for %q = %+v, want offline/guard_file_invalid", content, st)
		}
	}
	for _, content := range []string{"ready", `{"state":"ready"}`} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now, now); err != nil {
			t.Fatal(err)
		}
		if st := g.Status(ctx); st.State != contracts.GuardReady {
			t.Fatalf("fresh modtime %q status = %+v", content, st)
		}
		if err := os.Chtimes(path, now.Add(-16*time.Second), now.Add(-16*time.Second)); err != nil {
			t.Fatal(err)
		}
		if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_stale" {
			t.Fatalf("stale modtime %q status = %+v", content, st)
		}
	}
	if err := os.WriteFile(path, []byte(`{"state":"ready"} {"state":"offline"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_invalid" {
		t.Fatalf("trailing token status = %+v", st)
	}
	oversized := append([]byte(`{"state":"ready"}`), bytes.Repeat([]byte(" "), 1<<20)...)
	oversized = append(oversized, []byte(`{"state":"busy"}`)...)
	if err := os.WriteFile(path, oversized, 0o600); err != nil {
		t.Fatal(err)
	}
	if st := g.Status(ctx); st.State != contracts.GuardOffline || st.Reason != "guard_file_invalid" {
		t.Fatalf("oversized file status = %+v", st)
	}
}

func TestFileGuardZeroObservationTimeIsStale(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guard.json")
	if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", time.Time{}); err != nil {
		t.Fatal(err)
	}
	guard := NewFileGuard(path, WithFileClock(func() time.Time {
		return time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	}), WithMaxAge(15*time.Second))
	if status := guard.Status(context.Background()); status.State != contracts.GuardOffline || status.Reason != "guard_file_stale" {
		t.Fatalf("zero observation time status = %+v, want offline/guard_file_stale", status)
	}
}

func TestFileGuardMaxAgeDoesNotSaturateTimestampDifference(t *testing.T) {
	checkedAt := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "guard.json")
	oldTimestamp := checkedAt.Add(-time.Duration(math.MaxInt64)).Add(-time.Nanosecond)
	if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", oldTimestamp); err != nil {
		t.Fatalf("write old guard state: %v", err)
	}
	guard := NewFileGuard(path, WithFileClock(func() time.Time { return checkedAt }), WithMaxAge(time.Duration(math.MaxInt64)))
	if status := guard.Status(context.Background()); status.State != contracts.GuardOffline || status.Reason != "guard_file_stale" {
		t.Fatalf("max-age boundary status = %+v, want offline/guard_file_stale", status)
	}
}

func TestFileGuardInvalidFreshnessConfigFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guard.json")
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", now); err != nil {
		t.Fatal(err)
	}
	clock := WithFileClock(func() time.Time { return now })
	for _, guard := range []*FileGuard{
		NewFileGuard(path, clock, WithMaxAge(-time.Second)),
		NewFileGuard(path, clock, WithMaxAge(15*time.Second), WithMaxFutureSkew(-time.Second)),
		NewFileGuard(path, clock, WithMaxFutureSkew(0)),
	} {
		if status := guard.Status(context.Background()); status.State != contracts.GuardOffline || status.Reason != "guard_config_invalid" {
			t.Fatalf("invalid freshness config status = %+v, want offline/guard_config_invalid", status)
		}
	}
	for _, opts := range [][]FileGuardOption{
		{clock, WithMaxFutureSkew(0), WithMaxAge(15 * time.Second)},
		{clock, WithMaxAge(15 * time.Second), WithMaxFutureSkew(0)},
	} {
		guard := NewFileGuard(path, opts...)
		if status := guard.Status(context.Background()); status.State != contracts.GuardReady {
			t.Fatalf("fresh zero-skew status = %+v, want ready", status)
		}
		if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if status := guard.Status(context.Background()); status.State != contracts.GuardOffline || status.Reason != "guard_file_stale" {
			t.Fatalf("future zero-skew status = %+v, want offline/guard_file_stale", status)
		}
		if err := WriteFileGuardStateAt(path, contracts.GuardReady, "", now); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFileGuardStaleBusyAndLegacyWriter(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "guard.json")
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	guard := NewFileGuard(path, WithFileClock(func() time.Time { return now }), WithMaxAge(time.Second))
	if err := WriteFileGuardStateAt(path, contracts.GuardBusy, "busy", now.Add(-2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if status := guard.Status(ctx); status.State != contracts.GuardOffline || status.Reason != "guard_file_stale" {
		t.Fatalf("stale busy status = %+v", status)
	}
	if err := WriteFileGuardState(path, contracts.GuardReady, ""); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if _, ok := payload["updated_at"]; ok {
		t.Fatalf("legacy writer emitted updated_at: %s", raw)
	}
	if string(raw) != `{"state":"ready"}` {
		t.Fatalf("legacy writer wire format = %s, want {\"state\":\"ready\"}", raw)
	}
	if err := os.Chtimes(path, now, now); err != nil {
		t.Fatal(err)
	}
	if status := guard.Status(ctx); status.State != contracts.GuardReady {
		t.Fatalf("fresh legacy file status = %+v", status)
	}
}

func TestWriteFileGuardStateAcceptsLargeBusyReason(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guard.json")
	if err := WriteFileGuardState(path, contracts.GuardReady, ""); err != nil {
		t.Fatalf("write initial ready state: %v", err)
	}

	largeReason := string(bytes.Repeat([]byte("x"), 1<<20))
	for name, write := range map[string]func() error{
		"legacy": func() error {
			return WriteFileGuardState(path, contracts.GuardBusy, largeReason)
		},
		"timestamped": func() error {
			return WriteFileGuardStateAt(path, contracts.GuardBusy, largeReason, time.Now())
		},
	} {
		if err := write(); err != nil {
			t.Fatalf("%s writer rejected large busy reason: %v", name, err)
		}
		status := NewFileGuard(path).Status(context.Background())
		if status.State != contracts.GuardBusy || status.Reason != largeReason {
			t.Fatalf("%s writer did not activate busy state: state=%s reason length=%d", name, status.State, len(status.Reason))
		}
	}
}

func TestProcessGuardDetectsBlockedProcessAndErrors(t *testing.T) {
	running := []string{"explorer.exe", "lmstudio.exe"}
	var listErr error

	g := NewProcessGuard(
		[]string{"Cyberpunk2077.exe", "eldenring"},
		WithProcessLister(func(context.Context) ([]string, error) {
			return running, listErr
		}),
	)

	// Ready when no blocked process is present.
	st := g.Status(context.Background())
	if st.State != contracts.GuardReady {
		t.Fatalf("expected ready, got %+v", st)
	}

	// Matches case-insensitively with or without .exe suffix or full path.
	running = []string{"explorer.exe", `C:\Games\EldenRing.EXE`}
	st = g.Status(context.Background())
	if st.State != contracts.GuardBusy || st.Reason != DefaultGamingGuardReason {
		t.Fatalf("expected busy with gaming_guard_active, got %+v", st)
	}

	// Fails closed when process probe returns an error.
	listErr = errors.New("permission denied")
	st = g.Status(context.Background())
	if st.State != contracts.GuardOffline || st.Reason != "process_probe_failed" {
		t.Fatalf("expected offline on probe error, got %+v", st)
	}
}

func TestCompositeGuard(t *testing.T) {
	g1 := NewStaticGuard(contracts.GuardReady, "")
	g2 := NewStaticGuard(contracts.GuardBusy, DefaultGamingGuardReason)
	comp := NewCompositeGuard(g1, g2)

	st := comp.Status(context.Background())
	if st.State != contracts.GuardBusy || st.Reason != DefaultGamingGuardReason {
		t.Fatalf("expected busy from composite guard, got %+v", st)
	}

	g2.Set(contracts.GuardReady, "")
	st = comp.Status(context.Background())
	if st.State != contracts.GuardReady {
		t.Fatalf("expected ready when all guards ready, got %+v", st)
	}
}
