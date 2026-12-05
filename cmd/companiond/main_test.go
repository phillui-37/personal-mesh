package main

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/config"
)

func TestStartupRejectsDifferentStateProfile(t *testing.T) {
	dir := t.TempDir()
	profile := companion.StateProfile{ServerURL: "http://127.0.0.1:18080", OwnerID: "owner", DeviceID: "device"}
	if _, err := companion.NewScopedLocalStore(dir, profile); err != nil {
		t.Fatal(err)
	}
	// Reserve the address so a regression fails promptly at Listen.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("COMPANION_AUTH_TOKEN", "test-token")
	for _, field := range []string{"server_url", "owner_id", "device_id"} {
		t.Run(field, func(t *testing.T) {
			cfg := companion.Config{ServerURL: profile.ServerURL, OwnerID: profile.OwnerID, DeviceID: profile.DeviceID, StateDir: dir, ListenAddr: listener.Addr().String()}
			switch field {
			case "server_url":
				cfg.ServerURL = "http://127.0.0.1:18081"
			case "owner_id":
				cfg.OwnerID = "other"
			case "device_id":
				cfg.DeviceID = "other"
			}
			data, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := run([]string{"-config", path}); !errors.Is(err, companion.ErrStateProfileMismatch) {
				t.Fatalf("startup error = %v", err)
			}
		})
	}
}

func TestStartupAdoptLegacyStateFlag(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "outbox.json"), []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	// Reserve the address so successful adoption stops promptly at net.Listen.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("COMPANION_AUTH_TOKEN", "test-token")

	cfg := companion.Config{
		ServerURL: "http://127.0.0.1:18080", OwnerID: "owner", DeviceID: "device",
		StateDir: dir, ListenAddr: listener.Addr().String(),
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(cfgPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-config", cfgPath}); !errors.Is(err, companion.ErrUnscopedLegacyState) {
		t.Fatalf("expected ErrUnscopedLegacyState without flag, got %v", err)
	}
	// With -adopt-legacy-state, binding succeeds (and run fails later at busy ListenAddr).
	err = run([]string{"-config", cfgPath, "-adopt-legacy-state"})
	if err == nil || errors.Is(err, companion.ErrUnscopedLegacyState) || errors.Is(err, companion.ErrStateProfileMismatch) {
		t.Fatalf("expected bind to succeed before listen failure, got %v", err)
	}
	// Verify profile.json is now bound and refuses a different profile even with -adopt-legacy-state.
	cfg.ServerURL = "http://127.0.0.1:18081"
	otherData, _ := json.Marshal(cfg)
	otherPath := filepath.Join(t.TempDir(), "other.json")
	if err := os.WriteFile(otherPath, otherData, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-config", otherPath, "-adopt-legacy-state"}); !errors.Is(err, companion.ErrStateProfileMismatch) {
		t.Fatalf("expected ErrStateProfileMismatch on bound dir, got %v", err)
	}
}

func TestConfigStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := []byte(
		`{"server_url":"http://127.0.0.1:18080","owner_id":"owner-example","device_id":"device-example","state_dir":"./state"}`,
	)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.LoadStrictJSON[companion.Config](path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddr != "127.0.0.1:18090" {
		t.Fatalf("listen addr %q", cfg.ListenAddr)
	}
}
