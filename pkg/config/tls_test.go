package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type tlsTestMaterial struct {
	caPath, certPath, keyPath string
}

func writeTestCertificate(t *testing.T, dir string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, server bool, name string) tlsTestMaterial {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	material := tlsTestMaterial{certPath: filepath.Join(dir, name+"-cert.pem"), keyPath: filepath.Join(dir, name+"-key.pem")}
	writeTestPEM(t, material.certPath, "CERTIFICATE", der)
	writeTestPEM(t, material.keyPath, "EC PRIVATE KEY", keyDER)
	return material
}

func newTestCA(t *testing.T, dir string) (*x509.Certificate, *ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ca.pem")
	writeTestPEM(t, path, "CERTIFICATE", der)
	return ca, key, path
}

func writeTestPEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTLSConfigStructuralValidation(t *testing.T) {
	var absent *TLSConfig
	if absent.ValidateServer() != nil || absent.ValidateClient() != nil || absent.ServerEnabled() || absent.ClientEnabled() {
		t.Fatal("nil TLS config must be disabled and valid")
	}
	for _, test := range []struct {
		name   string
		cfg    TLSConfig
		client bool
	}{
		{"surrounding whitespace", TLSConfig{CAFile: " ca.pem "}, false},
		{"control character", TLSConfig{CertFile: "bad\npath", KeyFile: "key.pem"}, false},
		{"unpaired cert", TLSConfig{CertFile: "cert.pem"}, false},
		{"unpaired key", TLSConfig{KeyFile: "key.pem"}, true},
		{"invalid minimum", TLSConfig{MinVersion: "1.1"}, true},
		{"server minimum without keypair", TLSConfig{MinVersion: "1.3"}, false},
		{"CA without server keypair", TLSConfig{CAFile: "ca.pem"}, false},
		{"client cert requirement without CA", TLSConfig{CertFile: "cert.pem", KeyFile: "key.pem", RequireClientCert: true}, false},
		{"client cert requirement on client", TLSConfig{RequireClientCert: true}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var err error
			if test.client {
				err = test.cfg.ValidateClient()
			} else {
				err = test.cfg.ValidateServer()
			}
			if err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
	if err := (&TLSConfig{CAFile: "ca.pem", CertFile: "cert.pem", KeyFile: "key.pem", RequireClientCert: true, MinVersion: "1.3"}).ValidateServer(); err != nil {
		t.Fatalf("valid server config rejected: %v", err)
	}
	if err := (&TLSConfig{CertFile: "cert.pem", KeyFile: "key.pem", MinVersion: "1.2"}).ValidateClient(); err != nil {
		t.Fatalf("valid client config rejected: %v", err)
	}
}

func TestTLSBuildersAndMutualAuthentication(t *testing.T) {
	dir := t.TempDir()
	ca, caKey, caPath := newTestCA(t, dir)
	server := writeTestCertificate(t, dir, ca, caKey, true, "server")
	client := writeTestCertificate(t, dir, ca, caKey, false, "client")
	serverTLS, err := (&TLSConfig{CAFile: caPath, CertFile: server.certPath, KeyFile: server.keyPath, RequireClientCert: true}).BuildServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	if serverTLS.MinVersion != tls.VersionTLS13 || serverTLS.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatal("unexpected server TLS policy")
	}
	clientTLS, err := (&TLSConfig{CAFile: caPath, CertFile: client.certPath, KeyFile: client.keyPath, MinVersion: "1.2"}).BuildClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	if clientTLS.MinVersion != tls.VersionTLS12 || clientTLS.InsecureSkipVerify {
		t.Fatal("unexpected client TLS policy")
	}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	ts.TLS = serverTLS
	ts.StartTLS()
	defer ts.Close()
	resp, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}}).Get(ts.URL)
	if err != nil {
		t.Fatalf("mutual TLS handshake: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	noCert, err := (&TLSConfig{CAFile: caPath}).BuildClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: noCert}}).Get(ts.URL); err == nil {
		resp.Body.Close()
		t.Fatal("server accepted client without certificate")
	}

	empty, err := (&TLSConfig{}).BuildClientTLSConfig()
	if err != nil || empty != nil {
		t.Fatalf("disabled client TLS should return nil, nil: %v %v", empty, err)
	}
	minimumOnly, err := (&TLSConfig{MinVersion: "1.3"}).BuildClientTLSConfig()
	if err != nil || minimumOnly == nil || minimumOnly.MinVersion != tls.VersionTLS13 {
		t.Fatalf("minimum-only client TLS was not enabled: %v %v", minimumOnly, err)
	}
}

func TestTLSCABundleRejectsCorruptBlocks(t *testing.T) {
	dir := t.TempDir()
	_, _, caPath := newTestCA(t, dir)
	valid, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not-a-certificate")})
	malformedBlock := "-----BEGIN CERTIFICATE-----\n@@@not-base64@@@\n-----END CERTIFICATE-----\n"
	cases := map[string][]byte{
		"corrupt certificate":                append(append([]byte{}, valid...), corrupt...),
		"trailing garbage":                   append(append([]byte{}, valid...), []byte("trailing garbage")...),
		"leading garbage":                    append([]byte("leading garbage\n"), valid...),
		"malformed PEM before valid cert":    append([]byte(malformedBlock), valid...),
		"unterminated PEM before valid cert": append([]byte("-----BEGIN CERTIFICATE-----\nAAAA\n"), valid...),
	}
	for name, content := range cases {
		path := filepath.Join(dir, strings.ReplaceAll(name, " ", "-")+".pem")
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := (&TLSConfig{CAFile: path}).BuildClientTLSConfig(); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestTLSBuildersFailClosed(t *testing.T) {
	dir := t.TempDir()
	ca, caKey, caPath := newTestCA(t, dir)
	server := writeTestCertificate(t, dir, ca, caKey, true, "server")
	client := writeTestCertificate(t, dir, ca, caKey, false, "client")
	corrupt := filepath.Join(dir, "corrupt.pem")
	if err := os.WriteFile(corrupt, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		cfg    TLSConfig
		server bool
	}{
		{"missing CA client", TLSConfig{CAFile: filepath.Join(dir, "missing.pem")}, false},
		{"corrupt CA client", TLSConfig{CAFile: corrupt}, false},
		{"missing keypair client", TLSConfig{CAFile: caPath, CertFile: filepath.Join(dir, "missing-cert.pem"), KeyFile: client.keyPath}, false},
		{"corrupt CA server", TLSConfig{CAFile: corrupt, CertFile: server.certPath, KeyFile: server.keyPath}, true},
		{"missing keypair server", TLSConfig{CertFile: filepath.Join(dir, "missing-cert.pem"), KeyFile: server.keyPath}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var err error
			if test.server {
				_, err = test.cfg.BuildServerTLSConfig()
			} else {
				_, err = test.cfg.BuildClientTLSConfig()
			}
			if err == nil {
				t.Fatal("expected builder error")
			}
		})
	}
	oversized := filepath.Join(dir, "oversized.pem")
	if err := os.WriteFile(oversized, make([]byte, maxTLSCABytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (&TLSConfig{CAFile: oversized}).BuildClientTLSConfig(); err == nil {
		t.Fatal("expected oversized CA error")
	}
	if cfg, err := (&TLSConfig{}).BuildServerTLSConfig(); err != nil || cfg != nil {
		t.Fatalf("disabled server TLS should return nil, nil: %v %v", cfg, err)
	}
}
