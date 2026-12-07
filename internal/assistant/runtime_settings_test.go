package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func newTestRuntimeSettingsBaseConfig(dir string) Config {
	cfg := Config{
		ListenAddr:     "127.0.0.1:18080",
		ModelHubURL:    "http://127.0.0.1:14100",
		DefaultModel:   "pool/local-fast",
		TriageModel:    "pool/local-fast",
		DeepModel:      "pool/local-strong",
		DreamModel:     "pool/local-strong",
		StateDir:       dir,
		LogLevel:       "info",
		PollIntervalMS: 500,
		Cockpit: CockpitConfig{
			Enabled:         true,
			LogDir:          dir,
			AllowedDaguDAGs: []string{"github-issue-fix"},
			ServiceProbes:   map[string]string{"core": "http://127.0.0.1:18080/healthz"},
		},
		CronJobs: []CronJobConfig{
			{Name: "dream_cycle", IntervalSeconds: 3600},
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func TestRuntimeSettingsStoreSQLiteAndAudit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	store := NewRuntimeSettingsStore(db)
	rec, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("initial Load: %v", err)
	}
	if rec.Version != 0 {
		t.Fatalf("initial version = %d, want 0", rec.Version)
	}

	lvl := "debug"
	model := "group/workhorse"
	ov := RuntimeSettingsOverride{
		LogLevel:     &lvl,
		DefaultModel: &model,
	}
	saved, err := store.Save(ctx, "owner-1", ov, []string{"default_model", "log_level"}, "Updated model and log level")
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if saved.Version != 1 {
		t.Fatalf("saved version = %d, want 1", saved.Version)
	}

	reloaded, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("reloaded Load: %v", err)
	}
	if reloaded.Version != 1 || reloaded.Overrides.LogLevel == nil || *reloaded.Overrides.LogLevel != "debug" {
		t.Fatalf("unexpected reloaded record: %+v", reloaded)
	}

	if _, err := store.Reset(ctx, "owner-1"); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	afterReset, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load after reset: %v", err)
	}
	if afterReset.Version != 2 || afterReset.Overrides.LogLevel != nil {
		t.Fatalf("expected cleared overrides at v2, got %+v", afterReset)
	}

	audit, err := store.ListAudit(ctx, 10)
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	if len(audit) != 2 {
		t.Fatalf("audit count = %d, want 2", len(audit))
	}
	if audit[0].Action != "reset" || audit[1].Action != "update" {
		t.Fatalf("unexpected audit actions: %+v", audit)
	}
}

func TestRuntimeSettingsServerOnlyBoundaryAndSSRF(t *testing.T) {
	dir := t.TempDir()
	base := newTestRuntimeSettingsBaseConfig(dir)

	forbiddenPayloads := []string{
		`{"listen_addr":"0.0.0.0:8080"}`,
		`{"allow_non_loopback":true}`,
		`{"database_url_env":"OTHER_DB"}`,
		`{"auth_token_env":"OTHER_AUTH"}`,
		`{"state_dir":"/tmp/evil"}`,
		`{"persona_file":"/etc/passwd"}`,
		`{"device_tokens":[]}`,
		`{"cockpit":{"log_dir":"/etc"}}`,
		`{"web_search":{"magpie_bin":"/bin/sh"}}`,
		`{"image_gen":{"magpie_bin":"/bin/sh"}}`,
		`{"image_gen":{"comfyui_workflow_file":"/etc/passwd"}}`,
		`{"info_sources":{"sources_file":"/etc/passwd"}}`,
	}
	for _, raw := range forbiddenPayloads {
		if _, _, err := ParseRuntimeSettingsOverride([]byte(raw)); err == nil {
			t.Fatalf("expected server-only rejection for %s, got nil", raw)
		} else if !strings.Contains(err.Error(), "server-only") {
			t.Fatalf("expected explicit server-only error for %s, got: %v", raw, err)
		}
	}

	// Unknown field fails closed.
	if _, _, err := ParseRuntimeSettingsOverride([]byte(`{"not_a_real_field":123}`)); err == nil {
		t.Fatal("expected unknown field to be rejected")
	}

	// SSRF / URL / path traversal validation.
	linkLocalMetadataIP := net.IPv4(169, 254, 169, 254).String()
	invalidOverrides := []string{
		`{"consumers":{"reply_webhook_url":"http://` + linkLocalMetadataIP + `/latest/meta-data"}}`,
		`{"consumers":{"reply_webhook_url":"https://user:pass@example.com/hook"}}`,
		`{"info_sources":{"x_feed_base_url":"http://metadata.goog/computeMetadata/v1/"}}`,
		`{"cockpit":{"service_probes":{"remote":"https://example.com/healthz"}}}`,
		`{"cockpit":{"log_files":{"evil":"../secret.log"}}}`,
		`{"consumers":{"quiet_hours_start":"25:99","quiet_hours_end":"08:00"}}`,
		`{"github_webhook":{"allowed_events":["workflow_run_evil"]}}`,
	}
	for _, raw := range invalidOverrides {
		ov, _, err := ParseRuntimeSettingsOverride([]byte(raw))
		if err != nil {
			t.Fatalf("unexpected parse error for %s: %v", raw, err)
		}
		if _, err := ValidateRuntimeSettingsOverride(base, ov, nil); err == nil {
			t.Fatalf("expected validation failure for %s", raw)
		}
	}
}

func TestRuntimeSecretStoreWriteOnlyAndRedaction(t *testing.T) {
	dir := t.TempDir()
	var logBuf bytes.Buffer
	logger := logging.NewJSONLogger(&logBuf, slog.LevelInfo)

	store, err := NewRuntimeSecretStore(dir, func(sec string) {
		logging.AddSecrets(logger, sec)
	})
	if err != nil {
		t.Fatalf("NewRuntimeSecretStore: %v", err)
	}
	if err := store.Set("auth_token_env", "should-fail"); err == nil {
		t.Fatal("expected non-allowlisted secret key to fail")
	}

	secret1 := "synthetic-tg-token-9876543210"
	secret2 := "synthetic-tg-token-rotated-5555"
	if err := store.Set(SecretTelegramBotToken, secret1); err != nil {
		t.Fatalf("Set secret1: %v", err)
	}
	if err := store.Set(SecretTelegramBotToken, secret2); err != nil {
		t.Fatalf("Set secret2: %v", err)
	}

	// Reload from disk verifies owner-only permissions and persistence.
	reloaded, err := NewRuntimeSecretStore(dir, nil)
	if err != nil {
		t.Fatalf("reload RuntimeSecretStore: %v", err)
	}
	if got := reloaded.Get(SecretTelegramBotToken); got != secret2 {
		t.Fatalf("reloaded secret = %q, want %q", got, secret2)
	}

	status := store.Status(map[string]string{SecretXBearerToken: "synthetic-env-bearer-abcd"})
	tgSt := status[SecretTelegramBotToken]
	if !tgSt.Configured || tgSt.Source != "cockpit" || tgSt.MaskedSuffix != "5555" {
		t.Fatalf("unexpected telegram secret status: %+v", tgSt)
	}
	xSt := status[SecretXBearerToken]
	if !xSt.Configured || xSt.Source != "env" || xSt.MaskedSuffix != "abcd" {
		t.Fatalf("unexpected env secret status: %+v", xSt)
	}

	// Delete clears active override but preserves retired secret in redaction list.
	if err := store.Delete(SecretTelegramBotToken); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := store.Get(SecretTelegramBotToken); got != "" {
		t.Fatalf("expected empty secret after delete, got %q", got)
	}
	redactedList := store.RedactionSecrets()
	found1, found2 := false, false
	for _, s := range redactedList {
		if s == secret1 {
			found1 = true
		}
		if s == secret2 {
			found2 = true
		}
	}
	if !found1 || !found2 {
		t.Fatalf("expected both active/retired secrets in RedactionSecrets, got %v", redactedList)
	}

	// Structured logger must scrub newly added secrets and hot-switch level.
	logger.Info("testing secret redaction " + secret1 + " and " + secret2)
	if strings.Contains(logBuf.String(), secret1) || strings.Contains(logBuf.String(), secret2) {
		t.Fatalf("plaintext secret leaked in structured log: %s", logBuf.String())
	}
	if !logging.SetLevel(logger, slog.LevelDebug) {
		t.Fatal("expected logging.SetLevel to succeed")
	}
	logger.Debug("debug-after-hot-reload")
	if !strings.Contains(logBuf.String(), "debug-after-hot-reload") {
		t.Fatalf("expected debug log after hot-reload, got: %s", logBuf.String())
	}
}

func TestRuntimeSettingsHTTPAPI(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	base := newTestRuntimeSettingsBaseConfig(dir)
	rsStore := NewRuntimeSettingsStore(db)
	secStore, err := NewRuntimeSecretStore(dir, nil)
	if err != nil {
		t.Fatalf("NewRuntimeSecretStore: %v", err)
	}

	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "owner-tok", map[string]DeviceIdentity{
		"owner-dev-tok": {OwnerID: "owner-1", DeviceID: "cockpit-1", Role: "user"},
		"other-dev-tok": {OwnerID: "owner-2", DeviceID: "other-1", Role: "user"},
	}, slog.Default())

	var lastApplied Config
	var triggeredCron string
	srv.SetRuntimeSettings(RuntimeSettingsOptions{
		BaseConfig: base,
		Store:      rsStore,
		Secrets:    secStore,
		EnvSecrets: map[string]string{},
		OwnerID:    "owner-1",
		OnApply: func(_ context.Context, eff Config, changed []string) ([]string, []string) {
			lastApplied = eff
			return []string{"log_level", "cockpit"}, nil
		},
		Discover: func(_ context.Context) RuntimeSettingsDiscovery {
			return RuntimeSettingsDiscovery{
				Models:   []string{"group/workhorse", "group/mechanical"},
				DaguDAGs: []string{"github-issue-fix", "xps-release-app"},
			}
		},
		CronTrigger: func(_ context.Context, name string) (bool, error) {
			triggeredCron = name
			return true, nil
		},
	})

	doReq := func(method, target, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// Non-owner is rejected.
	if rec := doReq(http.MethodGet, "/v1/settings", "other-dev-tok", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("non-owner GET /v1/settings = %d, want 403", rec.Code)
	}

	// Server-only field returns 403 Forbidden.
	if rec := doReq(http.MethodPut, "/v1/settings", "owner-dev-tok", `{"listen_addr":"0.0.0.0:1234"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("server-only PUT /v1/settings = %d, want 403 (%s)", rec.Code, rec.Body.String())
	}

	// Valid PUT updates overrides, runs OnApply, and records audit.
	rec := doReq(http.MethodPut, "/v1/settings", "owner-dev-tok", `{"log_level":"debug","cockpit":{"allowed_dagu_dags":["github-issue-fix","xps-release-app"]}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /v1/settings = %d (%s)", rec.Code, rec.Body.String())
	}
	var view RuntimeSettingsView
	if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode view: %v", err)
	}
	if view.Version != 1 || view.Effective.LogLevel != "debug" || lastApplied.LogLevel != "debug" {
		t.Fatalf("unexpected updated view: %+v", view)
	}
	if len(view.HotReloaded) != 2 || len(view.Audit) != 1 {
		t.Fatalf("expected hot_reloaded and audit, got hot=%v audit=%v", view.HotReloaded, view.Audit)
	}

	// Discovery returns sorted models and DAGs.
	discRec := doReq(http.MethodGet, "/v1/settings/discovery", "owner-dev-tok", "")
	if discRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/settings/discovery = %d", discRec.Code)
	}
	var disc RuntimeSettingsDiscovery
	if err := json.Unmarshal(discRec.Body.Bytes(), &disc); err != nil {
		t.Fatalf("decode discovery: %v", err)
	}
	if len(disc.Models) != 2 || len(disc.DaguDAGs) != 2 {
		t.Fatalf("unexpected discovery: %+v", disc)
	}

	// Write-only secret PUT never echoes plaintext secret in response or GET /v1/settings.
	secretVal := "synthetic-webhook-secret-99887766"
	secRec := doReq(http.MethodPut, "/v1/settings/secrets/github_webhook_secret", "owner-dev-tok", `{"value":"`+secretVal+`"}`)
	if secRec.Code != http.StatusOK {
		t.Fatalf("PUT secret = %d (%s)", secRec.Code, secRec.Body.String())
	}
	if strings.Contains(secRec.Body.String(), secretVal) {
		t.Fatalf("PUT secret response leaked plaintext secret: %s", secRec.Body.String())
	}
	getRec := doReq(http.MethodGet, "/v1/settings", "owner-dev-tok", "")
	if strings.Contains(getRec.Body.String(), secretVal) {
		t.Fatalf("GET /v1/settings leaked plaintext secret: %s", getRec.Body.String())
	}

	// Manual cron Run Now.
	cronRec := doReq(http.MethodPost, "/v1/settings/cron/dream_cycle/run", "owner-dev-tok", "")
	if cronRec.Code != http.StatusOK || triggeredCron != "dream_cycle" {
		t.Fatalf("POST cron run = %d triggered=%q body=%s", cronRec.Code, triggeredCron, cronRec.Body.String())
	}

	// Reset clears overrides back to static defaults.
	resetRec := doReq(http.MethodPost, "/v1/settings/reset", "owner-dev-tok", "")
	if resetRec.Code != http.StatusOK {
		t.Fatalf("POST /v1/settings/reset = %d (%s)", resetRec.Code, resetRec.Body.String())
	}
	var resetView RuntimeSettingsView
	if err := json.Unmarshal(resetRec.Body.Bytes(), &resetView); err != nil {
		t.Fatalf("decode reset view: %v", err)
	}
	if resetView.Effective.LogLevel != "info" {
		t.Fatalf("expected log_level reset to info, got %q", resetView.Effective.LogLevel)
	}
}
