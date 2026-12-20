package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAssistantctlLogWorkerDisabledOptInAndConfigValidate(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "log-worker.json")
	raw := `{
  "enabled": false,
  "server_url": "http://127.0.0.1:14300",
  "auth_token_env": "TEST_LOG_WORKER_TOKEN",
  "device_id": "node-1",
  "state_dir": "` + filepath.ToSlash(filepath.Join(dir, "state")) + `",
  "sources": {
    "model-edge": "` + filepath.ToSlash(filepath.Join(dir, "edge.log")) + `"
  }
}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if code := run([]string{"config", "validate", "--kind", "log-worker", "--file", cfgPath}, &stdout, &stderr); code != 0 {
		t.Fatalf("config validate failed code=%d stderr=%s", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"log-worker", "--config", cfgPath, "--once"}, &stdout, &stderr); code != 0 {
		t.Fatalf("log-worker disabled failed code=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "disabled") {
		t.Fatalf("expected opt-in disabled notice, got: %q", stdout.String())
	}
	_ = json.Valid
}
