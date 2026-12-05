package companion

import (
	"strings"
	"testing"
)

func TestConfigValidateEnforcesLoopbackAndRemoteHTTPS(t *testing.T) {
	base := func() Config {
		cfg := Config{
			ServerURL: "http://127.0.0.1:14300",
			OwnerID:   "owner-1",
			DeviceID:  "dev-1",
			StateDir:  "./state",
		}
		cfg.ApplyDefaults()
		return cfg
	}

	// Valid loopback HTTP (local tunnel) and remote HTTPS.
	if err := base().Validate(); err != nil {
		t.Fatalf("expected loopback HTTP server_url to be valid: %v", err)
	}
	localhostCfg := base()
	localhostCfg.ServerURL = "http://localhost:14300"
	if err := localhostCfg.Validate(); err != nil {
		t.Fatalf("expected localhost HTTP server_url to be valid: %v", err)
	}
	remoteHTTPS := base()
	remoteHTTPS.ServerURL = "https://mesh.example.com"
	if err := remoteHTTPS.Validate(); err != nil {
		t.Fatalf("expected remote HTTPS server_url to be valid: %v", err)
	}

	// Reject allow_non_loopback unconditionally.
	nonLoopbackFlag := base()
	nonLoopbackFlag.AllowNonLoopback = true
	if err := nonLoopbackFlag.Validate(); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("expected allow_non_loopback rejection, got: %v", err)
	}

	// Reject non-loopback listen address.
	nonLoopbackAddr := base()
	nonLoopbackAddr.ListenAddr = "0.0.0.0:18090"
	if err := nonLoopbackAddr.Validate(); err == nil {
		t.Fatal("expected non-loopback listen_addr rejection")
	}

	// Reject plaintext HTTP to non-loopback server_url.
	remoteHTTP := base()
	remoteHTTP.ServerURL = "http://mesh.example.com:14300"
	if err := remoteHTTP.Validate(); err == nil || !strings.Contains(err.Error(), "https") {
		t.Fatalf("expected non-loopback HTTP rejection, got: %v", err)
	}
}
