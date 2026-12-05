package hub

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClusterTokenRingRotationAndReload(t *testing.T) {
	ring := NewClusterTokenRing("tok1", "tok0", "tok1")
	if got := ring.Accepted(); !reflect.DeepEqual(got, []string{"tok1", "tok0"}) {
		t.Fatalf("unexpected accepted tokens %v", got)
	}
	if err := ring.Rotate("tok2", true); err != nil {
		t.Fatal(err)
	}
	if ring.Primary() != "tok2" || !reflect.DeepEqual(ring.Accepted(), []string{"tok2", "tok1"}) {
		t.Fatalf("rotation did not preserve overlap: %q %v", ring.Primary(), ring.Accepted())
	}
	ring.DropPrevious()
	if !reflect.DeepEqual(ring.Accepted(), []string{"tok2"}) {
		t.Fatalf("previous token not dropped: %v", ring.Accepted())
	}
	if err := ring.Rotate("tok2", true); err != nil || len(ring.Accepted()) != 1 {
		t.Fatalf("same-token rotation must not create overlap: %v %v", ring.Accepted(), err)
	}
	for _, invalid := range []string{"", "abc", " padded", "padded ", "bad\nvalue", "bad\x00value"} {
		if err := ring.Rotate(invalid, true); err == nil {
			t.Fatalf("expected invalid token %q to fail", invalid)
		}
	}

	path := filepath.Join(t.TempDir(), "cluster-token")
	if err := os.WriteFile(path, []byte("tok3\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if token, err := ring.ReloadFromFile(path, true); err != nil || token != "tok3" {
		t.Fatalf("reload: %q %v", token, err)
	}
	if !reflect.DeepEqual(ring.Accepted(), []string{"tok3", "tok2"}) {
		t.Fatalf("reload overlap missing: %v", ring.Accepted())
	}
}

func TestClusterTokenMinimumLengthAndFileLineEnding(t *testing.T) {
	if err := ValidateClusterToken("abc"); err == nil {
		t.Fatal("three-byte token accepted")
	}
	if err := ValidateClusterToken("abcd"); err != nil {
		t.Fatalf("four-byte token rejected: %v", err)
	}
	for name, value := range map[string]string{"lf": "tok4\n", "crlf": "tok4\r\n"} {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		if token, err := ReadClusterTokenFile(path); err != nil || token != "tok4" {
			t.Fatalf("%s: %q %v", name, token, err)
		}
	}
	for name, value := range map[string]string{"cr": "tok4\r", "double-lf": "tok4\n\n"} {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadClusterTokenFile(path); err == nil {
			t.Fatalf("%s control character accepted", name)
		}
	}
}

func TestNewHTTPTransportClonesTLS(t *testing.T) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	transport := NewHTTPTransportWithTLS(0, 0, tlsCfg)
	if transport.TLSClientConfig == nil || transport.TLSClientConfig == tlsCfg {
		t.Fatal("transport must clone supplied TLS config")
	}
	if transport.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatal("transport lost TLS minimum version")
	}
}

func TestClusterTokenFileBounds(t *testing.T) {
	dir := t.TempDir()
	ring := NewClusterTokenRing("tok1")
	if _, err := ring.ReloadFromFile(filepath.Join(dir, "missing"), false); err == nil {
		t.Fatal("expected missing file error")
	}
	for name, value := range map[string]string{
		"empty": "\r\n", "control": "bad\nvalue", "space": " token",
		"oversized": strings.Repeat("a", maxClusterTokenFileBytes+1),
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ring.ReloadFromFile(path, false); err == nil {
			t.Fatalf("expected %s token file to fail", name)
		}
		if ring.Primary() != "tok1" {
			t.Fatal("failed reload changed primary")
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestHubRejectsCleartextCloudDispatch(t *testing.T) {
	var outbound atomic.Int32
	srv, err := NewServer(Config{
		ListenAddr:     "127.0.0.1:14100",
		CloudProviders: map[string]CloudProvider{"remote": {BaseURL: "https://api.example.invalid/v1"}},
		Pools:          map[string]PoolConfig{"pool/cloud-test": {CloudTargets: []PoolTarget{{Provider: "remote", Model: "model"}}}},
	}, ResolvedSecrets{
		ClusterToken: "tok1",
		CloudAPIKeys: map[string]string{"remote": "cloud-secret-key"},
	}, nil, WithCloudTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		outbound.Add(1)
		return nil, http.ErrUseLastResponse
	})))
	if err != nil {
		t.Fatal(err)
	}
	// Simulate an insecure non-loopback HTTP endpoint bypassing startup validation.
	srv.cfg.CloudProviders["remote"] = CloudProvider{BaseURL: "http://192.0.2.70:443"}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"pool/cloud-test","messages":[]}`))
	req.Header.Set("Authorization", "Bearer tok1")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 for cleartext cloud dispatch, got %d: %s", rec.Code, rec.Body.String())
	}
	if outbound.Load() != 0 {
		t.Fatalf("cleartext cloud dispatch made %d outbound requests", outbound.Load())
	}
}
