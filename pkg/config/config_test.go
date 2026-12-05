package config

import (
	"os"
	"path/filepath"
	"testing"
)

type sampleConfig struct {
	ListenAddr string `json:"listen_addr"`
	MaxWorkers int    `json:"max_workers"`
}

func TestDecodeStrictJSONRejectsUnknownFields(t *testing.T) {
	if _, err := DecodeStrictJSON[sampleConfig]([]byte(`{"listen_addr":"127.0.0.1:4000","unknown":true}`)); err == nil {
		t.Fatal("expected error for unknown field, got nil")
	}
	cfg, err := DecodeStrictJSON[sampleConfig]([]byte(`{"listen_addr":"127.0.0.1:4000","max_workers":2}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ListenAddr != "127.0.0.1:4000" || cfg.MaxWorkers != 2 {
		t.Fatalf("unexpected decoded config: %+v", cfg)
	}
}

func TestResolveSecretFileFirstPrecedence(t *testing.T) {
	dir := t.TempDir()
	secFile := filepath.Join(dir, "hub.token")
	if err := os.WriteFile(secFile, []byte("file-secret-value\n"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}
	t.Setenv("TEST_HUB_TOKEN", "env-secret-value")
	t.Setenv("TEST_HUB_TOKEN_FILE", secFile)

	got, err := ResolveSecret("TEST_HUB_TOKEN", true)
	if err != nil {
		t.Fatalf("ResolveSecret failed: %v", err)
	}
	if got != "file-secret-value" {
		t.Fatalf("expected file secret precedence, got %q", got)
	}
}

func TestResolveSecretRequiredMissing(t *testing.T) {
	t.Setenv("TEST_MISSING_SECRET", "")
	t.Setenv("TEST_MISSING_SECRET_FILE", "")
	if _, err := ResolveSecret("TEST_MISSING_SECRET", true); err == nil {
		t.Fatal("expected error when required secret is missing")
	}
}

func TestValidateBindAddr(t *testing.T) {
	if err := ValidateBindAddr("127.0.0.1:14000", false); err != nil {
		t.Fatalf("expected loopback bind to pass: %v", err)
	}
	if err := ValidateBindAddr("0.0.0.0:14000", false); err == nil {
		t.Fatal("expected 0.0.0.0 bind to be rejected without opt-in")
	}
	if err := ValidateBindAddr("0.0.0.0:14000", true); err != nil {
		t.Fatalf("expected 0.0.0.0 bind with opt-in to pass: %v", err)
	}
}
