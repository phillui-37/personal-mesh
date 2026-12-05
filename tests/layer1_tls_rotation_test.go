package tests

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

type layer1CA struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	path        string
}

type layer1Keypair struct {
	certPath string
	keyPath  string
}

var layer1CertSerial atomic.Int64

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func newLayer1CA(t *testing.T, dir, name string) layer1CA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(layer1CertSerial.Add(1)),
		Subject:               pkix.Name{CommonName: name},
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
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name+"-ca.pem")
	writeLayer1PEM(t, path, "CERTIFICATE", der)
	return layer1CA{certificate: certificate, key: key, path: path}
}

func (ca layer1CA) issue(t *testing.T, dir, name string, server bool) layer1Keypair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(layer1CertSerial.Add(1)),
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
	der, err := x509.CreateCertificate(rand.Reader, template, ca.certificate, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keypair := layer1Keypair{certPath: filepath.Join(dir, name+"-cert.pem"), keyPath: filepath.Join(dir, name+"-key.pem")}
	writeLayer1PEM(t, keypair.certPath, "CERTIFICATE", der)
	writeLayer1PEM(t, keypair.keyPath, "EC PRIVATE KEY", keyDER)
	return keypair
}

func writeLayer1PEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func layer1ClientTLS(t *testing.T, ca layer1CA, keypair *layer1Keypair) *tls.Config {
	t.Helper()
	cfg := &config.TLSConfig{CAFile: ca.path}
	if keypair != nil {
		cfg.CertFile = keypair.certPath
		cfg.KeyFile = keypair.keyPath
	}
	clientTLS, err := cfg.BuildClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	return clientTLS
}

func layer1Inference(t *testing.T, client *http.Client, endpoint, model string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, endpoint+"/v1/chat/completions", strings.NewReader(`{"model":`+fmt.Sprintf("%q", model)+`,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("inference request: %v", err)
	}
	return resp
}

func requireLayer1Inference(t *testing.T, client *http.Client, endpoint, model, transport string) {
	t.Helper()
	resp := layer1Inference(t, client, endpoint, model)
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "layer1-backend") {
		t.Fatalf("expected successful inference, status=%d body=%s", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Transport") != transport {
		t.Fatalf("expected transport %q, got %q", transport, resp.Header.Get("X-Transport"))
	}
}

func TestLayer1MTLSAndRotatingBearerToken(t *testing.T) {
	ctx := context.Background()
	const tok1 = "layer1-test-token-one"
	const tok2 = "layer1-test-token-two"
	dir := t.TempDir()
	internalCA := newLayer1CA(t, dir, "internal")
	rogueCA := newLayer1CA(t, dir, "rogue")
	hubLeaf := internalCA.issue(t, dir, "hub-server", true)
	targetLeaf := internalCA.issue(t, dir, "target-server", true)
	clientLeaf := internalCA.issue(t, dir, "trusted-client", false)
	rogueLeaf := rogueCA.issue(t, dir, "rogue-client", false)

	var hubLogs, targetLogs, callerLogs bytes.Buffer
	hubLogger := logging.NewJSONLogger(&hubLogs, slog.LevelInfo, tok1)
	targetLogger := logging.NewJSONLogger(&targetLogs, slog.LevelInfo, tok1)
	callerLogger := logging.NewJSONLogger(&callerLogs, slog.LevelInfo, tok1)

	hubCfg := hub.Config{
		ListenAddr: "127.0.0.1:14100",
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {Nodes: []hub.PoolTarget{{NodeID: "node-target", Model: "qwen2.5"}}},
			"pool/local-relay": {Nodes: []hub.PoolTarget{{NodeID: "node-target", Model: "qwen2.5"}, {NodeID: "cleartext-peer", Model: "qwen2.5"}}},
		},
		TLS:       &config.TLSConfig{CAFile: internalCA.path, CertFile: hubLeaf.certPath, KeyFile: hubLeaf.keyPath, RequireClientCert: true},
		ClientTLS: &config.TLSConfig{CAFile: internalCA.path, CertFile: clientLeaf.certPath, KeyFile: clientLeaf.keyPath},
	}
	hubSecrets := hub.ResolvedSecrets{ClusterToken: tok1, ClientToken: "layer1-client-credential"}
	hubServer, err := hub.NewServer(hubCfg, hubSecrets, hubLogger)
	if err != nil {
		t.Fatal(err)
	}
	var relayHits atomic.Int32
	hubTLS := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			relayHits.Add(1)
		}
		hubServer.Handler().ServeHTTP(w, r)
	}))
	hubTLS.TLS, err = hubCfg.TLS.BuildServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	hubTLS.StartTLS()
	defer hubTLS.Close()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hub.WriteJSON(w, http.StatusOK, map[string]any{"id": "layer1-backend", "usage": map[string]int{"prompt_tokens": 1, "completion_tokens": 1}})
	}))
	defer backend.Close()

	targetCfg := edge.Config{
		NodeID: "node-target", LANGroup: "test-lan", HubURL: hubTLS.URL, LocalBackendURL: backend.URL,
		Models: []contracts.ModelInfo{{ID: "qwen2.5", HotLoaded: true}},
		IngressTLS: &config.TLSConfig{CAFile: internalCA.path, CertFile: targetLeaf.certPath, KeyFile: targetLeaf.keyPath, RequireClientCert: true},
		ClientTLS: &config.TLSConfig{CAFile: internalCA.path, CertFile: clientLeaf.certPath, KeyFile: clientLeaf.keyPath},
	}
	targetTLS := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	targetTLS.TLS, err = targetCfg.IngressTLS.BuildServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	targetTLS.StartTLS()
	defer targetTLS.Close()
	targetCfg.LANEndpoint = targetTLS.URL
	targetCfg.RelayEndpoint = targetTLS.URL
	target, err := edge.NewNode(targetCfg, edge.ResolvedSecrets{ClusterToken: tok1}, targetLogger)
	if err != nil {
		t.Fatal(err)
	}
	targetTLS.Config.Handler = target.IngressHandler()

	trustedHTTP := &http.Client{Transport: &http.Transport{TLSClientConfig: layer1ClientTLS(t, internalCA, &clientLeaf)}}
	noCertHTTP := &http.Client{Transport: &http.Transport{TLSClientConfig: layer1ClientTLS(t, internalCA, nil)}}
	rogueCertHTTP := &http.Client{Transport: &http.Transport{TLSClientConfig: layer1ClientTLS(t, internalCA, &rogueLeaf)}}
	rogueCertificate, err := tls.LoadX509KeyPair(rogueLeaf.certPath, rogueLeaf.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	rogueCertHTTP.Transport.(*http.Transport).TLSClientConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &rogueCertificate, nil
	}
	for _, endpoint := range []string{hubTLS.URL, targetTLS.URL} {
		if resp, err := noCertHTTP.Get(endpoint + "/healthz"); err == nil {
			resp.Body.Close()
			t.Fatalf("client without certificate unexpectedly reached %s", endpoint)
		}
		req, _ := http.NewRequest(http.MethodGet, endpoint+"/v1/models", nil)
		req.Header.Set("Authorization", "Bearer "+tok1)
		if resp, err := rogueCertHTTP.Do(req); err == nil {
			resp.Body.Close()
			t.Fatalf("rogue certificate unexpectedly accepted by %s", endpoint)
		}
	}
	rogueNode, err := edge.NewNode(edge.Config{
		NodeID: "rogue-node", HubURL: hubTLS.URL,
		ClientTLS: &config.TLSConfig{CAFile: rogueCA.path, CertFile: clientLeaf.certPath, KeyFile: clientLeaf.keyPath},
	}, edge.ResolvedSecrets{ClusterToken: tok1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := rogueNode.SyncOnce(ctx); err == nil {
		t.Fatal("rogue CA edge unexpectedly synced with hub")
	}

	if err := target.SyncOnce(ctx); err != nil {
		t.Fatalf("target sync: %v", err)
	}
	callerCfg := edge.Config{
		NodeID: "node-caller", LANGroup: "test-lan", HubURL: hubTLS.URL,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {Nodes: []hub.PoolTarget{{NodeID: "node-target", Model: "qwen2.5"}}},
		},
		ClientTLS: &config.TLSConfig{CAFile: internalCA.path, CertFile: clientLeaf.certPath, KeyFile: clientLeaf.keyPath},
	}
	caller, err := edge.NewNode(callerCfg, edge.ResolvedSecrets{ClusterToken: tok1}, callerLogger)
	if err != nil {
		t.Fatal(err)
	}
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatalf("caller sync: %v", err)
	}
	callerRouter := httptest.NewServer(caller.RouterHandler())
	defer callerRouter.Close()
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-fast", "lan")
	if relayHits.Load() != 0 {
		t.Fatal("direct mTLS LAN inference used hub relay")
	}

	hubTokenFile := filepath.Join(dir, "hub-token")
	targetTokenFile := filepath.Join(dir, "target-token")
	callerTokenFile := filepath.Join(dir, "caller-token")
	for _, path := range []string{hubTokenFile, targetTokenFile} {
		if err := os.WriteFile(path, []byte(tok2+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := hubServer.ReloadClusterTokenFile(hubTokenFile, true); err != nil {
		t.Fatal(err)
	}
	if err := target.ReloadClusterTokenFile(targetTokenFile, true); err != nil {
		t.Fatal(err)
	}
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatalf("old primary during overlap: %v", err)
	}
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-fast", "lan")
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-relay", "relay")

	hubLogger.Info("rotation_probe", "detail", tok1+" "+tok2)
	auditRequest, _ := http.NewRequest(http.MethodPost, hubTLS.URL+"/v1/chat/completions", strings.NewReader(`{"model":"missing-node/model","messages":[]}`))
	auditRequest.Header.Set("Authorization", "Bearer "+tok2)
	auditRequest.Header.Set("X-Request-ID", "request-"+tok1)
	auditRequest.Header.Set("X-Caller-ID", "caller-"+tok2)
	auditResponse, err := trustedHTTP.Do(auditRequest)
	if err != nil {
		t.Fatal(err)
	}
	auditResponse.Body.Close()
	if auditResponse.StatusCode != http.StatusNotFound {
		t.Fatalf("redaction audit request failed: %d", auditResponse.StatusCode)
	}

	if err := os.WriteFile(callerTokenFile, []byte(tok2+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := caller.ReloadClusterTokenFile(callerTokenFile, true); err != nil {
		t.Fatal(err)
	}
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatalf("new primary sync: %v", err)
	}
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-fast", "lan")
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-relay", "relay")

	hubServer.DropPreviousClusterToken()
	target.DropPreviousClusterToken()
	for _, endpoint := range []string{hubTLS.URL, targetTLS.URL} {
		req, _ := http.NewRequest(http.MethodGet, endpoint+"/v1/models", nil)
		req.Header.Set("Authorization", "Bearer "+tok1)
		resp, err := trustedHTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("old token accepted by %s: %d", endpoint, resp.StatusCode)
		}
	}
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatalf("tok2 rejected after cutover: %v", err)
	}
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-relay", "relay")

	peerRecord, err := json.Marshal(contracts.NodeRecord{
		NodeID: "cleartext-peer", LANGroup: "test-lan", LANEndpoint: "http://192.0.2.50:14200", RelayEndpoint: targetTLS.URL,
		GuardState: contracts.GuardReady, MaxInflight: 1, Models: []contracts.ModelInfo{{ID: "qwen2.5", HotLoaded: true}},
		LastSeenAt: time.Now().UTC(), TTLSeconds: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	peerRequest, _ := http.NewRequest(http.MethodPost, hubTLS.URL+"/v1/nodes/heartbeat", bytes.NewReader(peerRecord))
	peerRequest.Header.Set("Authorization", "Bearer "+tok2)
	peerRequest.Header.Set("Content-Type", "application/json")
	peerResponse, err := trustedHTTP.Do(peerRequest)
	if err != nil {
		t.Fatal(err)
	}
	peerResponse.Body.Close()
	if peerResponse.StatusCode != http.StatusOK {
		t.Fatalf("register cleartext peer: %d", peerResponse.StatusCode)
	}
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	callerCfg.Pools["pool/local-relay"] = hub.PoolConfig{Nodes: []hub.PoolTarget{{NodeID: "cleartext-peer", Model: "qwen2.5"}}}
	var lanAttempts atomic.Int32
	recordingLAN := roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		lanAttempts.Add(1)
		return http.DefaultTransport.RoundTrip(request)
	})
	caller, err = edge.NewNode(callerCfg, edge.ResolvedSecrets{ClusterToken: tok2}, callerLogger, edge.WithLANTransport(recordingLAN))
	if err != nil {
		t.Fatal(err)
	}
	callerRouter.Config.Handler = caller.RouterHandler()
	if err := caller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	beforeRelay := relayHits.Load()
	requireLayer1Inference(t, http.DefaultClient, callerRouter.URL, "pool/local-relay", "relay")
	if relayHits.Load() != beforeRelay+1 {
		t.Fatal("cleartext LAN peer was not routed through hub relay")
	}
	if lanAttempts.Load() != 0 {
		t.Fatal("cleartext non-loopback LAN request was attempted")
	}

	for name, logs := range map[string]string{"hub": hubLogs.String(), "target": targetLogs.String(), "caller": callerLogs.String()} {
		if strings.Contains(logs, tok1) || strings.Contains(logs, tok2) {
			t.Fatalf("cluster token leaked into %s logs", name)
		}
	}
	if !strings.Contains(hubLogs.String(), logging.RedactedValue) {
		t.Fatal("rotation probe was not actively redacted")
	}

	// Verify overlapping rotated tokens (new token prefixed by retired token) leave zero suffix in logs.
	overlapBase := "overlap-cluster-secret"
	overlapNext := overlapBase + "-next"
	var overlapBuf bytes.Buffer
	overlapLogger := logging.NewJSONLogger(&overlapBuf, slog.LevelInfo, overlapBase)
	overlapHub, err := hub.NewServer(hub.Config{ListenAddr: "127.0.0.1:14100"}, hub.ResolvedSecrets{ClusterToken: overlapBase}, overlapLogger)
	if err != nil {
		t.Fatal(err)
	}
	if err := overlapHub.RotateClusterToken(overlapNext, true); err != nil {
		t.Fatal(err)
	}
	overlapLogger.Info("overlap_probe", slog.String("pair", overlapBase+" "+overlapNext))
	var overlapRecord struct {
		Pair string `json:"pair"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(overlapBuf.Bytes()), &overlapRecord); err != nil {
		t.Fatalf("decode overlap log: %v (%s)", err, overlapBuf.String())
	}
	if overlapRecord.Pair != "[REDACTED] [REDACTED]" {
		t.Fatalf("overlapping tokens were not exactly redacted: got %q", overlapRecord.Pair)
	}
}

func TestLayer1TLSConfigValidation(t *testing.T) {
	validHub := []byte(`{"listen_addr":"127.0.0.1:14100","tls":{"ca_file":"ca.pem","cert_file":"server.pem","key_file":"server-key.pem","require_client_cert":true},"client_tls":{"ca_file":"ca.pem","cert_file":"client.pem","key_file":"client-key.pem"},"cluster_previous_token_env":"HUB_PREVIOUS_CLUSTER_TOKEN"}`)
	if _, err := hub.DecodeConfig(validHub); err != nil {
		t.Fatalf("valid hub TLS config: %v", err)
	}
	validEdge := []byte(`{"node_id":"node-target","lan_endpoint":"https://127.0.0.1:14200","ingress_listen_addr":"0.0.0.0:14200","allow_non_loopback_ingress":true,"ingress_tls":{"ca_file":"ca.pem","cert_file":"server.pem","key_file":"server-key.pem","require_client_cert":true},"client_tls":{"ca_file":"ca.pem"},"cluster_previous_token_env":"EDGE_PREVIOUS_CLUSTER_TOKEN"}`)
	if _, err := edge.DecodeConfig(validEdge); err != nil {
		t.Fatalf("valid edge TLS config: %v", err)
	}
	for _, test := range []struct {
		name string
		raw  string
		hub  bool
	}{
		{"hub unpaired", `{"listen_addr":"127.0.0.1:14100","tls":{"cert_file":"server.pem"}}`, true},
		{"hub mTLS missing CA", `{"listen_addr":"127.0.0.1:14100","tls":{"cert_file":"server.pem","key_file":"server-key.pem","require_client_cert":true}}`, true},
		{"hub client require cert", `{"listen_addr":"127.0.0.1:14100","client_tls":{"require_client_cert":true}}`, true},
		{"hub invalid version", `{"listen_addr":"127.0.0.1:14100","tls":{"cert_file":"cert.pem","key_file":"key.pem","min_version":"1.0"}}`, true},
		{"hub invalid previous env", `{"listen_addr":"127.0.0.1:14100","cluster_previous_token_env":"BAD ENV"}`, true},
		{"hub previous env equals", `{"listen_addr":"127.0.0.1:14100","cluster_previous_token_env":"BAD=ENV"}`, true},
		{"hub cleartext cloud provider", `{"listen_addr":"127.0.0.1:14100","cloud_providers":{"remote":{"base_url":"http://api.example.invalid/v1"}}}`, true},
		{"edge invalid version", `{"node_id":"node-target","client_tls":{"min_version":"1.1"}}`, false},
		{"edge unpaired", `{"node_id":"node-target","ingress_tls":{"key_file":"key.pem"}}`, false},
		{"edge mTLS missing CA", `{"node_id":"node-target","ingress_tls":{"cert_file":"cert.pem","key_file":"key.pem","require_client_cert":true}}`, false},
		{"edge client require cert", `{"node_id":"node-target","client_tls":{"require_client_cert":true}}`, false},
		{"edge invalid previous env", `{"node_id":"node-target","cluster_previous_token_env":"BAD ENV"}`, false},
		{"edge previous env equals", `{"node_id":"node-target","cluster_previous_token_env":"BAD=ENV"}`, false},
		{"edge cleartext hub", `{"node_id":"node-target","hub_url":"http://192.0.2.60:14100"}`, false},
		{"edge cleartext LAN", `{"node_id":"node-target","lan_endpoint":"http://192.0.2.50:14200"}`, false},
		{"edge plaintext ingress", `{"node_id":"node-target","ingress_listen_addr":"0.0.0.0:14200","allow_non_loopback_ingress":true}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var err error
			if test.hub {
				_, err = hub.DecodeConfig([]byte(test.raw))
			} else {
				_, err = edge.DecodeConfig([]byte(test.raw))
			}
			if err == nil {
				t.Fatal("expected config validation error")
			}
		})
	}
	for _, raw := range []string{
		`{"node_id":"node-target","lan_endpoint":"http://192.0.2.50:14200","allow_insecure_lan_http":true}`,
		`{"node_id":"node-target","hub_url":"http://192.0.2.60:14100","allow_insecure_lan_http":true}`,
		`{"node_id":"node-target","ingress_listen_addr":"0.0.0.0:14200","allow_non_loopback_ingress":true,"allow_insecure_lan_http":true}`,
	} {
		if _, err := edge.DecodeConfig([]byte(raw)); err != nil {
			t.Fatalf("explicit cleartext opt-in rejected: %v", err)
		}
	}
}

func TestLayer1PreviousTokenResolutionAndRedaction(t *testing.T) {
	t.Setenv("HUB_CLUSTER_TOKEN_FILE", "")
	t.Setenv("HUB_CLUSTER_TOKEN", "primary-test-token")
	t.Setenv("TEST_PREVIOUS_CLUSTER_TOKEN", "previous-test-token")
	hubCfg, err := hub.DecodeConfig([]byte(`{"listen_addr":"127.0.0.1:14100","cluster_previous_token_env":"TEST_PREVIOUS_CLUSTER_TOKEN"}`))
	if err != nil {
		t.Fatal(err)
	}
	hubSecrets, err := hubCfg.ResolveSecrets()
	if err != nil {
		t.Fatal(err)
	}
	if hubSecrets.PreviousClusterToken != "previous-test-token" {
		t.Fatal("hub previous token was not resolved")
	}
	edgeCfg, err := edge.DecodeConfig([]byte(`{"node_id":"node-target","cluster_previous_token_env":"TEST_PREVIOUS_CLUSTER_TOKEN"}`))
	if err != nil {
		t.Fatal(err)
	}
	edgeSecrets, err := edgeCfg.ResolveSecrets()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(edgeSecrets.All())
	if err != nil || !strings.Contains(string(encoded), "previous-test-token") {
		t.Fatalf("previous token not registered for redaction: %s %v", encoded, err)
	}
}

func TestLayer1RetiredClusterTokenWithoutClientToken(t *testing.T) {
	server, err := hub.NewServer(hub.Config{ListenAddr: "127.0.0.1:14100"}, hub.ResolvedSecrets{ClusterToken: "tok1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.RotateClusterToken("tok2", true); err != nil {
		t.Fatal(err)
	}
	server.DropPreviousClusterToken()
	for _, path := range []string{"/v1/models", "/v1/chat/completions"} {
		for _, token := range []string{"tok1", "tok2"} {
			request := httptest.NewRequest(http.MethodGet, path, nil)
			if path == "/v1/chat/completions" {
				request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"model":"pool/local-test","messages":[]}`))
			}
			request.Header.Set("Authorization", "Bearer "+token)
			response := httptest.NewRecorder()
			server.Handler().ServeHTTP(response, request)
			if token == "tok1" && response.Code != http.StatusUnauthorized {
				t.Fatalf("retired token accepted on %s: %d", path, response.Code)
			}
			if token == "tok2" && response.Code == http.StatusUnauthorized {
				t.Fatalf("active token rejected on %s", path)
			}
		}
	}
}

func TestLayer1HubRefusesInsecureRelay(t *testing.T) {
	var attempts atomic.Int32
	server, err := hub.NewServer(hub.Config{ListenAddr: "127.0.0.1:14100"}, hub.ResolvedSecrets{ClusterToken: "tok1"}, nil, hub.WithRelayTransport(roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		attempts.Add(1)
		return nil, fmt.Errorf("unexpected outbound request")
	})))
	if err != nil {
		t.Fatal(err)
	}
	record, _ := json.Marshal(contracts.NodeRecord{NodeID: "insecure-node", RelayEndpoint: "http://192.0.2.50:14200", Models: []contracts.ModelInfo{{ID: "model", HotLoaded: true}}})
	request := httptest.NewRequest(http.MethodPost, "/v1/nodes/heartbeat", bytes.NewReader(record))
	request.Header.Set("Authorization", "Bearer tok1")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "invalid_heartbeat") {
		t.Fatalf("insecure heartbeat accepted: %d %s", response.Code, response.Body.String())
	}
	if _, err := server.Registry().UpsertHeartbeat(contracts.NodeRecord{NodeID: "insecure-node", RelayEndpoint: "http://192.0.2.50:14200", GuardState: contracts.GuardReady, Models: []contracts.ModelInfo{{ID: "model", HotLoaded: true}}}); err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"insecure-node/model","messages":[]}`))
	request.Header.Set("Authorization", "Bearer tok1")
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadGateway || !strings.Contains(response.Body.String(), "insecure_relay_endpoint") {
		t.Fatalf("insecure relay was not rejected: %d %s", response.Code, response.Body.String())
	}
	if attempts.Load() != 0 {
		t.Fatal("hub attempted an insecure relay request")
	}
}

func TestLayer1StartupClusterTokenFilesFailClosed(t *testing.T) {
	t.Setenv("HUB_CLUSTER_TOKEN", "valid-primary")
	t.Setenv("HUB_CLUSTER_TOKEN_FILE", "")
	for _, oversized := range []bool{false, true} {
		name := "short"
		contents := "abc\n"
		if oversized {
			name = "oversized"
			contents = strings.Repeat("a", 64<<10+1)
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, previous := range []bool{false, true} {
				envKey := "TEST_CLUSTER_TOKEN"
				if previous {
					envKey = "TEST_PREVIOUS_CLUSTER_TOKEN"
				}
				t.Setenv(envKey+"_FILE", path)
				if previous {
					t.Setenv("TEST_CLUSTER_TOKEN_FILE", "")
					t.Setenv("TEST_CLUSTER_TOKEN", "valid-primary")
				}
				hubCfg := hub.Config{ListenAddr: "127.0.0.1:14100", ClusterTokenEnv: "TEST_CLUSTER_TOKEN"}
				edgeCfg := edge.Config{NodeID: "node-target", ClusterTokenEnv: "TEST_CLUSTER_TOKEN"}
				if previous {
					hubCfg.ClusterPreviousTokenEnv = envKey
					edgeCfg.ClusterPreviousTokenEnv = envKey
				}
				if _, err := hubCfg.ResolveSecrets(); err == nil {
					t.Fatal("hub accepted invalid startup token file")
				}
				if _, err := edgeCfg.ResolveSecrets(); err == nil {
					t.Fatal("edge accepted invalid startup token file")
				}
			}
		})
	}
}

func TestLayer1CloudUsesIndependentTLSClient(t *testing.T) {
	dir := t.TempDir()
	internalCA := newLayer1CA(t, dir, "relay-internal")
	cloudCA := newLayer1CA(t, dir, "cloud-independent")
	clientLeaf := internalCA.issue(t, dir, "cluster-client", false)
	cloudLeaf := cloudCA.issue(t, dir, "cloud-server", true)
	cloudCertificate, err := tls.LoadX509KeyPair(cloudLeaf.certPath, cloudLeaf.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	var cloudRequests atomic.Int32
	cloud := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		cloudRequests.Add(1)
		if len(request.TLS.PeerCertificates) != 0 {
			t.Error("cluster client certificate presented to cloud")
		}
		hub.WriteJSON(w, http.StatusOK, map[string]any{"id": "layer1-backend"})
	}))
	cloud.TLS = &tls.Config{Certificates: []tls.Certificate{cloudCertificate}, ClientAuth: tls.RequestClientCert, MinVersion: tls.VersionTLS13}
	cloud.StartTLS()
	defer cloud.Close()
	cloudPool := x509.NewCertPool()
	cloudPool.AddCert(cloudCA.certificate)
	server, err := hub.NewServer(hub.Config{
		ListenAddr: "127.0.0.1:14100",
		ClientTLS: &config.TLSConfig{CAFile: internalCA.path, CertFile: clientLeaf.certPath, KeyFile: clientLeaf.keyPath},
		CloudProviders: map[string]hub.CloudProvider{"independent": {BaseURL: cloud.URL, APIKeyEnv: "TEST_CLOUD_KEY"}},
		Pools: map[string]hub.PoolConfig{"pool/cloud-test": {CloudTargets: []hub.PoolTarget{{Provider: "independent", Model: "model"}}}},
	}, hub.ResolvedSecrets{ClusterToken: "tok1", CloudAPIKeys: map[string]string{"independent": "cloud-key"}}, nil, hub.WithCloudTransport(&http.Transport{TLSClientConfig: &tls.Config{RootCAs: cloudPool, MinVersion: tls.VersionTLS13}}))
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"pool/cloud-test","messages":[]}`))
	request.Header.Set("Authorization", "Bearer tok1")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || cloudRequests.Load() != 1 {
		t.Fatalf("independent cloud TLS failed: %d %s", response.Code, response.Body.String())
	}

	relay := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if len(request.TLS.PeerCertificates) == 0 {
			t.Error("relay omitted cluster client certificate")
		}
		hub.WriteJSON(w, http.StatusOK, map[string]any{"id": "layer1-backend"})
	}))
	relayLeaf := internalCA.issue(t, dir, "relay-server", true)
	relayCertificate, err := tls.LoadX509KeyPair(relayLeaf.certPath, relayLeaf.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	relay.TLS = &tls.Config{Certificates: []tls.Certificate{relayCertificate}, ClientCAs: mustLayer1Pool(internalCA), ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	relay.StartTLS()
	defer relay.Close()
	if _, err := server.Registry().UpsertHeartbeat(contracts.NodeRecord{NodeID: "node-target", RelayEndpoint: relay.URL, GuardState: contracts.GuardReady, Models: []contracts.ModelInfo{{ID: "model", HotLoaded: true}}}); err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"node-target/model","messages":[]}`))
	request.Header.Set("Authorization", "Bearer tok1")
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("mutual TLS relay failed: %d %s", response.Code, response.Body.String())
	}
}

func mustLayer1Pool(ca layer1CA) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(ca.certificate)
	return pool
}
