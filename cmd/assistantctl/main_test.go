package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestConfigValidateShippedExamples(t *testing.T) {
	for _, key := range []string{
		"ASSISTANT_API_TOKEN", "HUB_CLUSTER_TOKEN", "HUB_CLIENT_TOKEN",
		"HUB_TOKEN", "CLOUD_API_KEY", "DATABASE_URL", "COMPANION_AUTH_TOKEN",
		"DAGU_API_TOKEN", "COMFYUI_API_TOKEN", "TELEGRAM_BOT_TOKEN", "WEBHOOK_HMAC_SECRET",
	} {
		t.Setenv(key, "")
		t.Setenv(key+"_FILE", "")
	}
	for _, kind := range []string{"assistant", "hub", "edge", "companion"} {
		t.Run(kind, func(t *testing.T) {
			path := filepath.Join("..", "..", "deploy", "config", kind+".example.json")
			var stdout, stderr bytes.Buffer
			code := run([]string{"config", "validate", "--kind", kind, "--file", path}, &stdout, &stderr)
			if code != 0 || !strings.Contains(stdout.String(), "config valid ("+kind+")") {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
			}
		})
	}
}

func TestConfigValidateCompanion(t *testing.T) {
	const valid = `{"server_url":"http://127.0.0.1:18080","owner_id":"owner","device_id":"device","state_dir":"state"}`
	for _, test := range []struct {
		name, config, wantError string
	}{
		{"defaults", valid, ""},
		{"unknown field", strings.TrimSuffix(valid, "}") + `,"unexpected":true}`, "unknown field"},
		{"non-loopback", strings.TrimSuffix(valid, "}") + `,"listen_addr":"0.0.0.0:18090"}`, "non-loopback"},
		{"missing server URL", strings.Replace(valid, `"server_url":"http://127.0.0.1:18080",`, "", 1), "server_url is required"},
		{"relative server URL", strings.Replace(valid, "http://127.0.0.1:18080", "example", 1), "server_url must be an absolute http or https URL with a hostname"},
		{"unsupported server URL scheme", strings.Replace(valid, "http://", "ftp://", 1), "server_url must be an absolute http or https URL with a hostname"},
		{"server URL without hostname", strings.Replace(valid, "127.0.0.1:18080", ":18080", 1), "server_url must be an absolute http or https URL with a hostname"},
		{"missing owner ID", strings.Replace(valid, `"owner_id":"owner",`, "", 1), "owner_id is required"},
		{"missing device ID", strings.Replace(valid, `"device_id":"device",`, "", 1), "device_id is required"},
		{"missing state directory", strings.Replace(valid, `,"state_dir":"state"`, "", 1), "state_dir is required"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "companion.json")
			if err := os.WriteFile(path, []byte(test.config), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			code := run([]string{"config", "validate", "--kind", "companion", "--file", path}, &stdout, &stderr)
			if test.wantError == "" {
				if code != 0 {
					t.Fatalf("valid config failed: %s", stderr.String())
				}
			} else if code == 0 || !strings.Contains(stderr.String(), test.wantError) {
				t.Fatalf("wanted error containing %q, got exit=%d stderr=%q", test.wantError, code, stderr.String())
			}
		})
	}
}

func TestAssistantctlMemoryAndDreamLifecycle(t *testing.T) {
	dataDir := t.TempDir()

	execCLI := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		return code, out.String(), errBuf.String()
	}

	// 1. memory add
	code, stdout, stderr := execCLI(
		"--data-dir", dataDir,
		"memory", "add",
		"--id", "mem-cli-1",
		"--kind", "preference",
		"--scope", "digest",
		"--statement", "Deliver daily summary at 08:00.",
		"--source", "assistant_inferred",
		"--evidence", "sig-cli-1",
	)
	if code != 0 {
		t.Fatalf("memory add failed (code=%d): stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "added mem-cli-1") {
		t.Fatalf("unexpected memory add output: %s", stdout)
	}

	// 2. memory list with filters + JSON output
	code, stdout, stderr = execCLI(
		"memory", "list",
		"--data-dir", dataDir,
		"--scope", "digest",
		"--status", "active",
		"--json",
	)
	if code != 0 {
		t.Fatalf("memory list failed (code=%d): stderr=%s", code, stderr)
	}
	var listed []contracts.MemoryEntry
	if err := json.Unmarshal([]byte(stdout), &listed); err != nil {
		t.Fatalf("decode memory list JSON: %v\nraw=%s", err, stdout)
	}
	if len(listed) != 1 || listed[0].ID != "mem-cli-1" {
		t.Fatalf("unexpected listed entries: %+v", listed)
	}

	// 3. memory materialize with custom cap
	code, stdout, stderr = execCLI("memory", "materialize", "--data-dir", dataDir, "--max-index-lines", "50")
	if code != 0 {
		t.Fatalf("memory materialize failed (code=%d): stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "materialized workspace") {
		t.Fatalf("unexpected materialize output: %s", stdout)
	}

	// 4. Edit Markdown file as human -> memory sync
	scopePath := filepath.Join(dataDir, "scopes", "digest.md")
	raw, err := os.ReadFile(scopePath)
	if err != nil {
		t.Fatalf("read materialized scope: %v", err)
	}
	edited := strings.Replace(string(raw), "Deliver daily summary at 08:00.", "Deliver daily summary at 08:30.", 1)
	if err := os.WriteFile(scopePath, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = execCLI("memory", "sync", "--data-dir", dataDir)
	if code != 0 {
		t.Fatalf("memory sync failed (code=%d): stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "updated=1") {
		t.Fatalf("expected updated=1 in sync output, got: %s", stdout)
	}

	// 5. dream run (skip without --force, execute with --force)
	signalsPath := filepath.Join(t.TempDir(), "signals.json")
	sigBytes, _ := json.Marshal([]dreaming.EpisodicEvent{
		{
			ID:        "sig-dream-1",
			Kind:      dreaming.SignalTaskOutcome,
			Scope:     "ops",
			MemKind:   contracts.MemoryLesson,
			Text:      "Rotate tokens tomorrow.",
			EmittedAt: time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC),
		},
	})
	if err := os.WriteFile(signalsPath, sigBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr = execCLI("dream", "run", "--data-dir", dataDir, "--signals-file", signalsPath, "--run-id", "run-skip")
	if code != 0 {
		t.Fatalf("dream run (skip) failed: %s", stderr)
	}
	if !strings.Contains(stdout, "status=skipped") {
		t.Fatalf("expected status=skipped, got: %s", stdout)
	}

	code, stdout, stderr = execCLI("dream", "run", "--data-dir", dataDir, "--signals-file", signalsPath, "--force", "--run-id", "run-apply")
	if code != 0 {
		t.Fatalf("dream run (--force) failed: %s", stderr)
	}
	if !strings.Contains(stdout, "status=completed") || !strings.Contains(stdout, "updated=1") {
		t.Fatalf("expected completed dream run with updated=1, got: %s", stdout)
	}

	// Verify normalized date exists in ops scope.
	code, stdout, stderr = execCLI("memory", "list", "--data-dir", dataDir, "--scope", "ops")
	if code != 0 || !strings.Contains(stdout, "2026-11-25") {
		t.Fatalf("expected normalized ops memory, code=%d out=%s err=%s", code, stdout, stderr)
	}

	// 6. dream rollback --run-id run-apply
	code, stdout, stderr = execCLI("dream", "rollback", "--data-dir", dataDir, "--run-id", "run-apply")
	if code != 0 {
		t.Fatalf("dream rollback failed (code=%d): stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "rolled back dream run run-apply") {
		t.Fatalf("unexpected rollback output: %s", stdout)
	}

	reopened, err := memory.NewHybridStore(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if cursor, err := reopened.GetSourceWatermark(context.Background(), "assistantctl"); err != nil || !cursor.IsZero() {
		t.Fatalf("CLI cursor after rollback = %s (%v)", cursor, err)
	}

	code, stdout, stderr = execCLI("memory", "list", "--data-dir", dataDir, "--scope", "ops")
	if code != 0 || !strings.Contains(stdout, "(no memory entries)") {
		t.Fatalf("expected ops memory removed after rollback, code=%d out=%s err=%s", code, stdout, stderr)
	}
}

func TestAssistantctlConfigValidateStrictJSON(t *testing.T) {
	dir := t.TempDir()

	execCLI := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		return code, out.String(), errBuf.String()
	}

	// Valid strict assistant config.
	validPath := filepath.Join(dir, "assistant.json")
	if err := os.WriteFile(validPath, []byte(`{
  "listen_addr": "127.0.0.1:14300",
  "model_hub_url": "http://127.0.0.1:14000/v1",
  "default_model": "pool/local-fast",
  "poll_interval_ms": 500,
  "dispatch_interval_ms": 500
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr := execCLI("config", "validate", "--file", validPath); code != 0 {
		t.Fatalf("expected valid config to pass, code=%d out=%s err=%s", code, stdout, stderr)
	}

	// Unknown field must be rejected.
	unknownFieldPath := filepath.Join(dir, "bad-unknown.json")
	if err := os.WriteFile(unknownFieldPath, []byte(`{"listen_addr":"127.0.0.1:14300","model_hub_url":"http://127.0.0.1:14000/v1","unexpected_key":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := execCLI("config", "validate", "--file", unknownFieldPath); code == 0 || !strings.Contains(stderr, "unknown field") {
		t.Fatalf("expected unknown field rejection, code=%d err=%s", code, stderr)
	}

	// Non-loopback bind without allow_non_loopback opt-in must be rejected.
	nonLoopbackPath := filepath.Join(dir, "bad-bind.json")
	if err := os.WriteFile(nonLoopbackPath, []byte(`{"listen_addr":"0.0.0.0:14300","model_hub_url":"http://127.0.0.1:14000/v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := execCLI("config", "validate", "--file", nonLoopbackPath); code == 0 || !strings.Contains(stderr, "non-loopback") {
		t.Fatalf("expected non-loopback rejection, code=%d err=%s", code, stderr)
	}

	// Valid hub and edge configs (canonical schemas).
	hubPath := filepath.Join(dir, "hub.json")
	if err := os.WriteFile(hubPath, []byte(`{"listen_addr":"127.0.0.1:14100","connect_timeout_ms":1500,"ttft_timeout_ms":60000}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := execCLI("config", "validate", "--kind", "hub", "--file", hubPath); code != 0 {
		t.Fatalf("expected valid hub config to pass, err=%s", stderr)
	}

	edgePath := filepath.Join(dir, "edge.json")
	if err := os.WriteFile(edgePath, []byte(`{"node_id":"node-local-1","router_listen_addr":"127.0.0.1:14000","max_inflight":1,"heartbeat_interval_ms":10000}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := execCLI("config", "validate", "--kind", "edge", "--file", edgePath); code != 0 {
		t.Fatalf("expected valid edge config to pass, err=%s", stderr)
	}

	// Validate the repository's deploy/config/*.example.json files directly.
	for _, tc := range []struct {
		kind string
		rel  string
	}{
		{"hub", filepath.Join("..", "..", "deploy", "config", "hub.example.json")},
		{"edge", filepath.Join("..", "..", "deploy", "config", "edge.example.json")},
		{"assistant", filepath.Join("..", "..", "deploy", "config", "assistant.example.json")},
	} {
		if code, _, stderr := execCLI("config", "validate", "--kind", tc.kind, "--file", tc.rel); code != 0 {
			t.Fatalf("example config %s (%s) failed validation: %s", tc.rel, tc.kind, stderr)
		}
	}
}

func TestAssistantctlConfigValidateIngressModelAllowlist(t *testing.T) {
	for _, tc := range []struct {
		name, fields, wantError string
	}{
		{"valid", `"ingress_allowed_models":["model"]`, ""},
		{"malformed UTF-8", "\"ingress_allowed_models\":[\"model-\xff\"]", "invalid Unicode"},
		{"unpaired high surrogate", `"ingress_allowed_models":["model-\uD800"]`, "invalid Unicode"},
		{"unpaired low surrogate", `"ingress_allowed_models":["model-\uDC00"]`, "invalid Unicode"},
		{"escaped replacement character", `"ingress_allowed_models":["model-\uFFFD"]`, ""},
		{"literal replacement character", `"ingress_allowed_models":["model-�"]`, ""},
		{"surrogate pair", `"ingress_allowed_models":["model-\uD83D\uDE00"]`, ""},
		{"deny all", `"ingress_allowed_models":[]`, ""},
		{"null", `"ingress_allowed_models":null`, "cannot be null"},
		{"padded", `"ingress_allowed_models":[" model "]`, "whitespace"},
		{"duplicate", `"ingress_allowed_models":["model","model"]`, "duplicates"},
		{"duplicate key", `"ingress_allowed_models":[],"ingress_allowed_models":["model"]`, "duplicate config key"},
		{"uppercase key", `"INGRESS_ALLOWED_MODELS":[]`, "must be spelled"},
		{"mixed-case key", `"Ingress_Allowed_Models":[]`, "must be spelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "edge.json")
			raw := `{"node_id":"test-node",` + tc.fields + `}`
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			code := run([]string{"config", "validate", "--kind", "edge", "--file", path}, &stdout, &stderr)
			if tc.wantError == "" {
				if code != 0 {
					t.Fatalf("expected valid config, got code %d: %s", code, &stderr)
				}
			} else if code == 0 || !strings.Contains(stderr.String(), "ingress_allowed_models") || !strings.Contains(stderr.String(), tc.wantError) {
				t.Fatalf("expected allowlist error containing %q, got code %d: %s", tc.wantError, code, &stderr)
			}
		})
	}
}

func TestForcedCLIDreamPreservesDaemonCandidates(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := memory.NewHybridStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	initial := now.Add(-time.Hour)
	if err := store.SetWatermark(ctx, initial); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"dream", "run", "--data-dir", dir, "--force"}, &stdout, &stderr); code != 0 {
		t.Fatalf("forced run: %d (%s)", code, stderr.String())
	}
	cliWatermark, err := store.GetSourceWatermark(ctx, "assistantctl")
	if err != nil || cliWatermark.Before(now) {
		t.Fatalf("CLI watermark = %s (%v)", cliWatermark, err)
	}
	source := dreaming.NewStaticEpisodicSource(dreaming.EpisodicEvent{
		ID: "working-memory-pending", Scope: dreaming.WorkingMemoryScopePrefix + "-conversation",
		Kind: dreaming.SignalWorkingMemoryCandidate, Text: "Layout uses a grid.", EmittedAt: now.Add(-time.Minute),
	})
	daemon, err := dreaming.NewEngine(store, source, dreaming.NewRuleConsolidator(), dreaming.EngineConfig{MinSignals: 1})
	if err != nil {
		t.Fatal(err)
	}
	result, err := daemon.Run(ctx, dreaming.RunOptions{})
	if err != nil || !result.Run.WatermarkFrom.Equal(initial) || result.Run.SignalsScanned != 1 || result.Run.EntriesUpdated != 1 {
		t.Fatalf("daemon skipped pending candidate: %+v (%v)", result.Run, err)
	}
}
