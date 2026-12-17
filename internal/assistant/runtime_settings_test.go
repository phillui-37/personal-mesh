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

	"github.com/phillui-37/personal-mesh/pkg/contracts"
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
		`{"consumers":{"reply_webhook_url":"https://hooks.example.com/token-in-path"}}`,
		`{"consumers":{"reply_email_webhook_url":"https://hooks.example.com/email-secret"}}`,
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
		`{"image_gen":{"comfyui_url":"http://` + linkLocalMetadataIP + `/latest/meta-data"}}`,
		`{"image_gen":{"comfyui_url":"https://user:pass@example.com/hook"}}`,
		`{"info_sources":{"x_feed_base_url":"http://metadata.goog/computeMetadata/v1/"}}`,
		`{"info_sources":{"x_feed_fallback_urls":["http://metadata.goog/computeMetadata/v1/"]}}`,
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

func TestSecurityAuditHardeningRegressions(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// High #1: Credentialed route_probe_urls cannot be redirected to a different origin from Cockpit.
	base := newTestRuntimeSettingsBaseConfig(dir)
	base.RouteProbeURLs = map[string]string{"gpu": "https://probe.example.com/healthz"}
	base.RouteProbeTokenEnvs = map[string]string{"gpu": "GPU_PROBE_TOKEN"}

	ovBad, _, err := ParseRuntimeSettingsOverride([]byte(`{"route_probe_urls":{"gpu":"https://attacker.example.net/steal"}}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if _, err := ValidateRuntimeSettingsOverride(base, ovBad, nil); err == nil || !strings.Contains(err.Error(), "origin cannot be changed") {
		t.Fatalf("expected origin-lock rejection for credentialed route probe, got %v", err)
	}
	// Same origin path change is permitted.
	ovSame, _, err := ParseRuntimeSettingsOverride([]byte(`{"route_probe_urls":{"gpu":"https://probe.example.com/ready"}}`))
	if err != nil {
		t.Fatalf("parse same-origin: %v", err)
	}
	if _, err := ValidateRuntimeSettingsOverride(base, ovSame, nil); err != nil {
		t.Fatalf("expected same-origin probe update to succeed, got %v", err)
	}

	// Medium #3: Loopback service probe must NOT follow redirects.
	redirectFollowed := false
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectFollowed = true
		w.WriteHeader(200)
	}))
	defer targetSrv.Close()
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL, http.StatusFound)
	}))
	defer redirSrv.Close()
	ov := ProbeCockpitOverview(ctx, CockpitConfig{
		Enabled:       true,
		ServiceProbes: map[string]string{"redir": redirSrv.URL},
	}, nil)
	if redirectFollowed {
		t.Fatal("loopback service probe followed redirect")
	}
	if len(ov.Services) < 2 || ov.Services[1].HTTPStatus != http.StatusFound {
		t.Fatalf("expected HTTP 302 recorded without following, got %+v", ov.Services)
	}

	// Medium #4: Write-only reply_webhook_url rejects link-local metadata IP and never echoes plaintext.
	secStore, err := NewRuntimeSecretStore(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	linkLocal := net.IPv4(169, 254, 169, 254).String()
	if err := secStore.Set(SecretReplyWebhookURL, "http://"+linkLocal+"/latest/meta-data"); err == nil {
		t.Fatal("expected SSRF rejection for write-only reply_webhook_url")
	}
	if err := secStore.Set(SecretReplyWebhookURL, "https://hooks.example.com/secret-capability-1234"); err != nil {
		t.Fatalf("expected valid reply_webhook_url to store: %v", err)
	}

	// High #2: MemoryQuerySkill tracks live route via ModelRouteFn and immutable per-turn context route.
	ledger := NewMemoryLedger()
	_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "m-restricted-1",
		Actor:             "owner-1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		PermittedRoutes:   []string{"pool/local-fast"},
		Scope:             "core",
		Subject:           "private_note",
		ContentBody:       "local-only-secret-fact",
		SourceType:        "manual",
	})
	if err != nil {
		t.Fatalf("seed claim: %v", err)
	}
	curRoute := "pool/local-fast"
	skill := NewMemoryQuerySkill(SharedMemoryContextConfig{
		Ledger:       ledger,
		OwnerID:      "owner-1",
		ModelRoute:   "pool/local-fast",
		ModelRouteFn: func() string { return curRoute },
	})
	outLocal, err := skill.Execute(ctx, []byte(`{"action":"search","query":"local-only"}`))
	if err != nil || !strings.Contains(outLocal, "local-only-secret-fact") {
		t.Fatalf("expected local route to see claim, got err=%v out=%q", err, outLocal)
	}
	// Hot-switch route to external model: restricted claim must immediately disappear.
	curRoute = "group/external-cloud"
	outExt, err := skill.Execute(ctx, []byte(`{"action":"search","query":"local-only"}`))
	if err != nil || strings.Contains(outExt, "local-only-secret-fact") {
		t.Fatalf("restricted claim leaked after hot-reload to external route: err=%v out=%q", err, outExt)
	}
	// Immutable per-turn context route overrides concurrent changes cleanly.
	turnCtx := WithTurnModelRoute(ctx, "group/external-cloud")
	curRoute = "pool/local-fast"
	outPinned, err := skill.Execute(turnCtx, []byte(`{"action":"search","query":"local-only"}`))
	if err != nil || strings.Contains(outPinned, "local-only-secret-fact") {
		t.Fatalf("expected per-turn pinned route to govern retrieval, got err=%v out=%q", err, outPinned)
	}

	// Low #9: POST /v1/persona/self-evolve/sleep rejects oversized body with 413 without running sleep.
	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "se.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	seStore, err := NewSelfEvolveStore(db, ledger)
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServerWithOptions(NewMemoryStore(), ledger, "tok", nil, slog.Default())
	srv.SetSelfEvolveEngine(NewSelfEvolveEngine(seStore, nil, nil), "owner-1")
	bigBody := `{"persona_id":"` + strings.Repeat("a", 5000) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/persona/self-evolve/sleep", strings.NewReader(bigBody))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized sleep payload = %d, want 413 (%s)", rec.Code, rec.Body.String())
	}
}

func TestReleaseDAGTrustedActorsValidationAndOverrides(t *testing.T) {
	dir := t.TempDir()
	base := newTestRuntimeSettingsBaseConfig(dir)
	base.GitHubWebhook.ReleaseDAGs = map[string]GitHubReleaseDAGConfig{
		"example/reader": {
			DAG:           "xps-release-reader",
			TrustedActors: []string{"github-actions[bot]"},
		},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid trusted_actors config, got: %v", err)
	}

	for _, badActor := range []string{"*", "", "bad/actor", "has space", "-leading", "trailing-", "[bot]"} {
		badCfg := newTestRuntimeSettingsBaseConfig(dir)
		badCfg.GitHubWebhook.ReleaseDAGs = map[string]GitHubReleaseDAGConfig{
			"example/reader": {
				DAG:           "xps-release-reader",
				TrustedActors: []string{badActor},
			},
		}
		if err := badCfg.Validate(); err == nil {
			t.Fatalf("expected Config.Validate() to reject invalid trusted_actors %q", badActor)
		}
	}

	ov := RuntimeSettingsOverride{
		GitHubWebhook: &RuntimeGitHubWebhookOverride{
			ReleaseDAGs: map[string]GitHubReleaseDAGConfig{
				"Example/Reader": {
					DAG:           "xps-release-reader",
					ExtraParams:   map[string]string{"ABIS": "arm64"},
					TrustedActors: []string{" github-actions[bot] ", "GITHUB-ACTIONS[bot]", "release-bot"},
				},
			},
		},
	}
	eff, err := ValidateRuntimeSettingsOverride(newTestRuntimeSettingsBaseConfig(dir), ov, nil)
	if err != nil {
		t.Fatalf("ValidateRuntimeSettingsOverride failed: %v", err)
	}
	san := SanitizeEffectiveConfig(eff)
	got, ok := san.GitHubWebhook.ReleaseDAGs["example/reader"]
	if !ok {
		t.Fatalf("expected normalized example/reader in sanitized release_dags, got %+v", san.GitHubWebhook.ReleaseDAGs)
	}
	if len(got.TrustedActors) != 2 || got.TrustedActors[0] != "github-actions[bot]" || got.TrustedActors[1] != "release-bot" {
		t.Fatalf("expected deduplicated trimmed trusted_actors, got %+v", got.TrustedActors)
	}

	invalidOv := RuntimeSettingsOverride{
		GitHubWebhook: &RuntimeGitHubWebhookOverride{
			ReleaseDAGs: map[string]GitHubReleaseDAGConfig{
				"example/reader": {
					DAG:           "xps-release-reader",
					TrustedActors: []string{"*"},
				},
			},
		},
	}
	if _, err := ValidateRuntimeSettingsOverride(newTestRuntimeSettingsBaseConfig(dir), invalidOv, nil); err == nil {
		t.Fatal("expected ValidateRuntimeSettingsOverride to reject wildcard trusted_actors")
	}
}

func TestGitHubWebhookHoldAllNonOwnerIssuesOverride(t *testing.T) {
	dir := t.TempDir()
	base := newTestRuntimeSettingsBaseConfig(dir)

	ovTrue, keys, err := ParseRuntimeSettingsOverride([]byte(`{"github_webhook":{"hold_all_non_owner_issues":true}}`))
	if err != nil {
		t.Fatalf("ParseRuntimeSettingsOverride failed: %v", err)
	}
	if len(keys) != 1 || keys[0] != "github_webhook" {
		t.Fatalf("unexpected changed keys: %v", keys)
	}

	// Merge preserves existing fields while setting hold_all_non_owner_issues, and allows toggling back to false.
	existing := RuntimeSettingsOverride{
		GitHubWebhook: &RuntimeGitHubWebhookOverride{
			AllowedEvents: &[]string{"issues"},
		},
	}
	mergedTrue := MergeRuntimeSettingsOverride(existing, ovTrue)
	if mergedTrue.GitHubWebhook == nil || mergedTrue.GitHubWebhook.HoldAllNonOwnerIssues == nil || !*mergedTrue.GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatalf("expected HoldAllNonOwnerIssues=true after merge, got %+v", mergedTrue.GitHubWebhook)
	}
	if mergedTrue.GitHubWebhook.AllowedEvents == nil || len(*mergedTrue.GitHubWebhook.AllowedEvents) != 1 {
		t.Fatalf("expected AllowedEvents preserved after merge, got %+v", mergedTrue.GitHubWebhook)
	}

	eff := ApplyRuntimeOverrides(base, mergedTrue)
	if !eff.GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatal("expected ApplyRuntimeOverrides to set GitHubWebhook.HoldAllNonOwnerIssues=true")
	}
	san := SanitizeEffectiveConfig(eff)
	if !san.GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatal("expected SanitizeEffectiveConfig to expose HoldAllNonOwnerIssues=true")
	}

	ovFalse, _, err := ParseRuntimeSettingsOverride([]byte(`{"github_webhook":{"hold_all_non_owner_issues":false}}`))
	if err != nil {
		t.Fatalf("parse false override: %v", err)
	}
	mergedFalse := MergeRuntimeSettingsOverride(mergedTrue, ovFalse)
	if mergedFalse.GitHubWebhook.HoldAllNonOwnerIssues == nil || *mergedFalse.GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatalf("expected HoldAllNonOwnerIssues=false after merge, got %+v", mergedFalse.GitHubWebhook)
	}
	effFalse := ApplyRuntimeOverrides(eff, mergedFalse)
	if effFalse.GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatal("expected false override to clear base HoldAllNonOwnerIssues=true")
	}
	if SanitizeEffectiveConfig(effFalse).GitHubWebhook.HoldAllNonOwnerIssues {
		t.Fatal("expected sanitized HoldAllNonOwnerIssues=false")
	}
}

func TestFallbackModelAndContextFreezeOverrides(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	base := newTestRuntimeSettingsBaseConfig(dir)
	base.FallbackModel = "pool/local-strong"

	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()
	store := NewRuntimeSettingsStore(db)

	patchRaw := []byte(`{"fallback_model":"group/workhorse","memory_disabled":true,"persona_disabled":true,"diary_disabled":true}`)
	ov, keys, err := ParseRuntimeSettingsOverride(patchRaw)
	if err != nil {
		t.Fatalf("ParseRuntimeSettingsOverride: %v", err)
	}
	if len(keys) != 4 {
		t.Fatalf("changed keys = %v, want 4", keys)
	}
	eff, err := ValidateRuntimeSettingsOverride(base, ov, nil)
	if err != nil {
		t.Fatalf("ValidateRuntimeSettingsOverride: %v", err)
	}
	if eff.FallbackModel != "group/workhorse" || !eff.MemoryDisabled || !eff.PersonaDisabled || !eff.DiaryDisabled {
		t.Fatalf("unexpected effective config: %+v", eff)
	}
	san := SanitizeEffectiveConfig(eff)
	if san.FallbackModel != "group/workhorse" || !san.MemoryDisabled || !san.PersonaDisabled || !san.DiaryDisabled {
		t.Fatalf("unexpected sanitized config: %+v", san)
	}

	if _, err := store.Save(ctx, "owner-1", ov, keys, "Enable freeze and fallback"); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Overrides.FallbackModel == nil || *loaded.Overrides.FallbackModel != "group/workhorse" {
		t.Fatalf("expected persisted fallback_model, got %+v", loaded.Overrides.FallbackModel)
	}

	// Clearing fallback_model with empty string must override static base.FallbackModel.
	clearOv, _, err := ParseRuntimeSettingsOverride([]byte(`{"fallback_model":""}`))
	if err != nil {
		t.Fatalf("parse clear fallback: %v", err)
	}
	mergedClear := MergeRuntimeSettingsOverride(loaded.Overrides, clearOv)
	effCleared, err := ValidateRuntimeSettingsOverride(base, mergedClear, nil)
	if err != nil {
		t.Fatalf("ValidateRuntimeSettingsOverride clear: %v", err)
	}
	if effCleared.FallbackModel != "" {
		t.Fatalf("expected cleared fallback_model, got %q", effCleared.FallbackModel)
	}

	// Reject unsafe fallback_model values.
	badOv, _, err := ParseRuntimeSettingsOverride([]byte(`{"fallback_model":"bad model;rm"}`))
	if err != nil {
		t.Fatalf("parse bad fallback: %v", err)
	}
	if _, err := ValidateRuntimeSettingsOverride(base, badOv, nil); err == nil {
		t.Fatal("expected ValidateRuntimeSettingsOverride to reject unsafe fallback_model")
	}

	// Reset restores static defaults.
	if _, err := store.Reset(ctx, "owner-1"); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	afterReset, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load after reset: %v", err)
	}
	effReset := ApplyRuntimeOverrides(base, afterReset.Overrides)
	if effReset.FallbackModel != "pool/local-strong" || effReset.MemoryDisabled || effReset.PersonaDisabled || effReset.DiaryDisabled {
		t.Fatalf("unexpected effective config after reset: %+v", effReset)
	}
}

func TestImageModelRuntimeOverrides(t *testing.T) {
	base := newTestRuntimeSettingsBaseConfig(t.TempDir())
	base.ImageGen.MagpieFallbackModel = "static/backup"
	var saved RuntimeSettingsOverride
	for _, step := range []struct{ patch, primary, fallback string }{
		{`{"image_gen":{"magpie_model":"custom/main"}}`, "custom/main", "static/backup"},
		{`{"image_gen":{"magpie_fallback_model":"pool/backup"}}`, "custom/main", "pool/backup"},
		{`{"image_gen":{"magpie_fallback_model":""}}`, "custom/main", ""},
	} {
		patch, _, err := ParseRuntimeSettingsOverride([]byte(step.patch))
		if err != nil {
			t.Fatal(err)
		}
		saved = MergeRuntimeSettingsOverride(saved, patch)
		eff, err := ValidateRuntimeSettingsOverride(base, saved, nil)
		if err != nil {
			t.Fatal(err)
		}
		img := SanitizeEffectiveConfig(eff).ImageGen
		if img.MagpieModel != step.primary || img.MagpieFallbackModel != step.fallback {
			t.Fatalf("after %s got models %q, %q", step.patch, img.MagpieModel, img.MagpieFallbackModel)
		}
	}
}

func TestProactiveAndQuietHoursTimezoneRuntimeOverrides(t *testing.T) {
	base := newTestRuntimeSettingsBaseConfig(t.TempDir())

	// Reject channel_order when "web" is not the final fallback.
	for _, bad := range []string{
		`{"proactive":{"channel_order":["web","telegram"]}}`,
		`{"proactive":{"channel_order":["telegram"]}}`,
		`{"proactive":{"channel_order":["sms","web"]}}`,
		`{"proactive":{"timezone":"Mars/Olympus"}}`,
		`{"consumers":{"quiet_hours_timezone":"Invalid/Zone"}}`,
		`{"proactive":{"approvals":{"self_evolve_digest_time":"25:99"}}}`,
		`{"proactive":{"approvals":{"approval_ttl_hours":0}}}`,
	} {
		patch, _, err := ParseRuntimeSettingsOverride([]byte(bad))
		if err != nil {
			t.Fatalf("parse %s: %v", bad, err)
		}
		if _, err := ValidateRuntimeSettingsOverride(base, patch, nil); err == nil {
			t.Fatalf("expected validation rejection for %s", bad)
		}
	}

	// Valid patch including explicit reminder_hours: 0 (must not be clobbered by ApplyDefaults).
	validJSON := `{
		"consumers": {"quiet_hours_start":"23:00","quiet_hours_end":"08:00","quiet_hours_timezone":"Asia/Hong_Kong"},
		"proactive": {
			"channel_order": ["telegram","web"],
			"timezone": "Asia/Hong_Kong",
			"approvals": {
				"github_enabled": true,
				"self_evolve_enabled": true,
				"self_evolve_digest_time": "09:30",
				"approval_ttl_hours": 12,
				"reminder_hours": 0,
				"urgent_bypass_quiet": false
			},
			"telegram_reactions": {
				"inbound_enabled": true,
				"outbound_enabled": false
			}
		}
	}`
	patch, _, err := ParseRuntimeSettingsOverride([]byte(validJSON))
	if err != nil {
		t.Fatalf("parse valid proactive settings: %v", err)
	}
	eff, err := ValidateRuntimeSettingsOverride(base, patch, nil)
	if err != nil {
		t.Fatalf("ValidateRuntimeSettingsOverride valid: %v", err)
	}
	san := SanitizeEffectiveConfig(eff)
	if san.Consumers.QuietHoursTimezone != "Asia/Hong_Kong" || san.Proactive.Timezone != "Asia/Hong_Kong" {
		t.Fatalf("unexpected timezone in sanitized config: consumers=%q proactive=%q", san.Consumers.QuietHoursTimezone, san.Proactive.Timezone)
	}
	if len(san.Proactive.ChannelOrder) != 2 || san.Proactive.ChannelOrder[0] != "telegram" || san.Proactive.ChannelOrder[1] != "web" {
		t.Fatalf("unexpected channel_order: %v", san.Proactive.ChannelOrder)
	}
	if san.Proactive.Approvals.ReminderHours != 0 || san.Proactive.Approvals.ApprovalTTLHours != 12 || san.Proactive.Approvals.UrgentBypassQuiet {
		t.Fatalf("unexpected approvals config: %+v", san.Proactive.Approvals)
	}
	if !san.Proactive.TelegramReactions.InboundEnabled || san.Proactive.TelegramReactions.OutboundEnabled {
		t.Fatalf("unexpected telegram_reactions config: %+v", san.Proactive.TelegramReactions)
	}
}
