package hub

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func boolPtr(b bool) *bool { return &b }

func TestStrictConfigValidationAndFileFirstSecrets(t *testing.T) {
	// Unknown JSON field must fail strict decoding.
	if _, err := DecodeConfig([]byte(`{"listen_addr":"127.0.0.1:18080","unknown_key":1}`)); err == nil {
		t.Fatal("expected error for unknown JSON field")
	}

	// Non-loopback listen_addr must fail without allow_non_loopback.
	if _, err := DecodeConfig([]byte(`{"listen_addr":"0.0.0.0:18080"}`)); err == nil {
		t.Fatal("expected error for non-loopback listen_addr without opt-in")
	}

	// pool/local-* with cloud_targets must fail config validation.
	localCloudCfg := `{
		"listen_addr": "127.0.0.1:18080",
		"cloud_providers": {"mock": {"base_url": "http://127.0.0.1:19999"}},
		"pools": {
			"pool/local-fast": {
				"cloud_targets": [{"provider": "mock", "model": "gpt-test"}]
			}
		}
	}`
	if _, err := DecodeConfig([]byte(localCloudCfg)); err == nil {
		t.Fatal("expected error when pool/local-* defines cloud_targets")
	}

	// File-first secret injection precedence.
	secretDir := t.TempDir()
	clusterFile := filepath.Join(secretDir, "cluster.tok")
	cloudFile := filepath.Join(secretDir, "cloud.key")
	if err := os.WriteFile(clusterFile, []byte("file-cluster-secret-1234\n"), 0o600); err != nil {
		t.Fatalf("write cluster secret: %v", err)
	}
	if err := os.WriteFile(cloudFile, []byte("file-cloud-key-5678\r\n"), 0o600); err != nil {
		t.Fatalf("write cloud secret: %v", err)
	}

	t.Setenv("TEST_HUB_CLUSTER_TOKEN", "env-should-lose")
	t.Setenv("TEST_HUB_CLUSTER_TOKEN_FILE", clusterFile)
	t.Setenv("TEST_CLOUD_KEY_FILE", cloudFile)

	cfg, err := DecodeConfig([]byte(`{
		"listen_addr": "127.0.0.1:18080",
		"cluster_token_env": "TEST_HUB_CLUSTER_TOKEN",
		"cloud_providers": {"mock": {"base_url": "http://127.0.0.1:19999", "api_key_env": "TEST_CLOUD_KEY"}},
		"pools": {
			"pool/cloud-default": {"cloud_targets": [{"provider": "mock", "model": "gpt-test"}]}
		}
	}`))
	if err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	sec, err := cfg.ResolveSecrets()
	if err != nil {
		t.Fatalf("resolve secrets: %v", err)
	}
	if sec.ClusterToken != "file-cluster-secret-1234" {
		t.Fatalf("expected file-first cluster token, got %q", sec.ClusterToken)
	}
	if sec.CloudAPIKeys["mock"] != "file-cloud-key-5678" {
		t.Fatalf("expected file-first cloud key, got %q", sec.CloudAPIKeys["mock"])
	}
}

func TestBearerAuthEnforcement(t *testing.T) {
	cfg := Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
	}
	secrets := ResolvedSecrets{
		ClusterToken: "cluster-secret-token",
		ClientToken:  "client-secret-token",
	}
	srv, err := NewServer(cfg, secrets, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// /healthz is unauthenticated.
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	// Missing bearer token -> 401.
	resp, err = http.Get(ts.URL + "/v1/nodes")
	if err != nil {
		t.Fatalf("get nodes without auth: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// Client token is rejected on heartbeat (requires cluster token).
	hbBody := `{"node_id":"n1","guard_state":"ready"}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/nodes/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Authorization", "Bearer client-secret-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat with client token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for client token on heartbeat, got %d", resp.StatusCode)
	}

	// Cluster token succeeds on heartbeat.
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/nodes/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Authorization", "Bearer cluster-secret-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat with cluster token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for cluster token on heartbeat, got %d", resp.StatusCode)
	}

	// Client token succeeds on GET /v1/nodes.
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer client-secret-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("nodes with client token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for client token on /v1/nodes, got %d", resp.StatusCode)
	}
}

func TestNodeTTLFilteringAndStaleMarking(t *testing.T) {
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	cfg := Config{
		ListenAddr:     "127.0.0.1:18080",
		NodeTTLSeconds: 10,
		RequireAuth:    boolPtr(false),
		Pools: map[string]PoolConfig{
			"pool/local-fast": {Nodes: []PoolTarget{{Model: "qwen"}}},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)), WithClock(clock))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	postHB := func(rec contracts.NodeRecord) {
		raw, _ := json.Marshal(rec)
		resp, err := http.Post(ts.URL+"/v1/nodes/heartbeat", "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("post heartbeat: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("heartbeat status %d", resp.StatusCode)
		}
	}

	postHB(contracts.NodeRecord{
		NodeID:        "node-a",
		RelayEndpoint: "http://127.0.0.1:19001",
		GuardState:    contracts.GuardReady,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
		TTLSeconds:    10,
	})
	postHB(contracts.NodeRecord{
		NodeID:        "node-b",
		RelayEndpoint: "http://127.0.0.1:19002",
		GuardState:    contracts.GuardReady,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: false}},
		TTLSeconds:    30,
	})

	// Advance 15s: node-a is stale (>10s), node-b is fresh (<=30s).
	mu.Lock()
	now = now.Add(15 * time.Second)
	mu.Unlock()

	// Default GET /v1/nodes filters out stale node-a.
	resp, err := http.Get(ts.URL + "/v1/nodes")
	if err != nil {
		t.Fatalf("get nodes: %v", err)
	}
	var listResp struct {
		Nodes []contracts.NodeRecord `json:"nodes"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	resp.Body.Close()
	if len(listResp.Nodes) != 1 || listResp.Nodes[0].NodeID != "node-b" {
		t.Fatalf("expected only fresh node-b, got %+v", listResp.Nodes)
	}

	// include_stale=true returns both with node-a marked offline/heartbeat_stale.
	resp, err = http.Get(ts.URL + "/v1/nodes?include_stale=true")
	if err != nil {
		t.Fatalf("get stale nodes: %v", err)
	}
	listResp.Nodes = nil
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	resp.Body.Close()
	if len(listResp.Nodes) != 2 {
		t.Fatalf("expected 2 nodes with include_stale=true, got %+v", listResp.Nodes)
	}
	if listResp.Nodes[0].NodeID != "node-a" || listResp.Nodes[0].GuardState != contracts.GuardOffline || listResp.Nodes[0].GuardReason != "heartbeat_stale" {
		t.Fatalf("expected node-a marked stale offline, got %+v", listResp.Nodes[0])
	}

	// GET /v1/models excludes stale node-a and lists pool/local-fast + node-b/qwen.
	resp, err = http.Get(ts.URL + "/v1/models")
	if err != nil {
		t.Fatalf("get models: %v", err)
	}
	var modelsResp struct {
		Object string              `json:"object"`
		Data   []OpenAIModelObject `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&modelsResp)
	resp.Body.Close()
	if modelsResp.Object != "list" || len(modelsResp.Data) != 2 {
		t.Fatalf("unexpected models response: %+v", modelsResp)
	}
}

func TestHotLoadedPreferenceAndEmbeddings(t *testing.T) {
	var coldHits, hotHits atomic.Int32
	coldSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		coldHits.Add(1)
		WriteJSON(w, http.StatusOK, map[string]any{"id": "cold-resp"})
	}))
	defer coldSrv.Close()

	hotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hotHits.Add(1)
		if r.URL.Path == "/v1/embeddings" {
			WriteJSON(w, http.StatusOK, map[string]any{
				"object": "list",
				"data":   []map[string]any{{"embedding": []float64{0.1, 0.2}, "index": 0}},
				"usage":  map[string]int{"prompt_tokens": 5},
			})
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{
			"id":    "hot-resp",
			"usage": map[string]int{"prompt_tokens": 10, "completion_tokens": 7},
		})
	}))
	defer hotSrv.Close()

	cfg := Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(false),
		Pools: map[string]PoolConfig{
			"pool/local-fast": {
				Nodes: []PoolTarget{
					{NodeID: "node-cold", Model: "qwen"},
					{NodeID: "node-hot", Model: "qwen"},
				},
			},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-cold",
		RelayEndpoint: coldSrv.URL,
		GuardState:    contracts.GuardReady,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: false}},
	})
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-hot",
		RelayEndpoint: hotSrv.URL,
		GuardState:    contracts.GuardReady,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/local-fast","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("chat completions: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Served-Node") != "node-hot" {
		t.Fatalf("expected hot_loaded node-hot, got status=%d served=%q", resp.StatusCode, resp.Header.Get("X-Served-Node"))
	}
	if coldHits.Load() != 0 || hotHits.Load() != 1 {
		t.Fatalf("expected cold=0 hot=1, got cold=%d hot=%d", coldHits.Load(), hotHits.Load())
	}

	// Verify /v1/embeddings endpoint.
	resp, err = http.Post(ts.URL+"/v1/embeddings", "application/json", strings.NewReader(`{"model":"pool/local-fast","input":"hello"}`))
	if err != nil {
		t.Fatalf("embeddings: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"embedding"`) {
		t.Fatalf("unexpected embeddings response: status=%d body=%s", resp.StatusCode, string(body))
	}
}

func TestPoolLocalNeverContactsCloudEvenWhenAllLocalDownOrBusy(t *testing.T) {
	var cloudHits atomic.Int32
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cloudHits.Add(1)
		WriteJSON(w, http.StatusOK, map[string]any{"id": "cloud-ok"})
	}))
	defer cloudSrv.Close()

	busyLocalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_guard_busy", "gaming_guard_active", "busy")
	}))
	defer busyLocalSrv.Close()

	cfg := Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(false),
		CloudProviders: map[string]CloudProvider{
			"mockcloud": {BaseURL: cloudSrv.URL},
		},
		Pools: map[string]PoolConfig{
			"pool/local-fast": {
				Nodes: []PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
			},
			"pool/cloud-default": {
				CloudTargets: []PoolTarget{{Provider: "mockcloud", Model: "cloud-gpt"}},
			},
			"pool/hybrid-default": {
				Nodes:        []PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
				CloudTargets: []PoolTarget{{Provider: "mockcloud", Model: "cloud-gpt"}},
			},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{CloudAPIKeys: map[string]string{"mockcloud": "cloud-secret-999"}}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-pc",
		RelayEndpoint: busyLocalSrv.URL,
		GuardState:    contracts.GuardReady,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. pool/local-fast when all local nodes return 503 -> MUST return 503 and NEVER call cloud.
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	if err != nil {
		t.Fatalf("local pool request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for pool/local-fast, got %d", resp.StatusCode)
	}
	if cloudHits.Load() != 0 {
		t.Fatalf("HARD INVARIANT VIOLATION: pool/local-* contacted cloud (%d hits)", cloudHits.Load())
	}

	// 2. pool/hybrid-default explicitly opts into cloud fallback -> succeeds via cloud.
	resp, err = http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/hybrid-default","messages":[]}`))
	if err != nil {
		t.Fatalf("hybrid pool request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Transport") != string(contracts.TransportCloud) {
		t.Fatalf("expected cloud fallback on pool/hybrid-default, got status=%d transport=%q", resp.StatusCode, resp.Header.Get("X-Transport"))
	}
	if cloudHits.Load() != 1 {
		t.Fatalf("expected 1 cloud hit for hybrid fallback, got %d", cloudHits.Load())
	}

	// 3. pool/cloud-default goes straight to cloud.
	resp, err = http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/cloud-default","messages":[]}`))
	if err != nil {
		t.Fatalf("cloud pool request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || cloudHits.Load() != 2 {
		t.Fatalf("expected 200 and 2 cloud hits, got status=%d hits=%d", resp.StatusCode, cloudHits.Load())
	}
}

func TestConnectTimeoutVsColdLoadTTFTAndStalledStream(t *testing.T) {
	const (
		connectTimeout = 120 * time.Millisecond
		coldLoadDelay  = 220 * time.Millisecond
		ttftTimeout    = 650 * time.Millisecond
	)
	writeStream := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ready\"}}]}\n\ndata: [DONE]\n\n")
	}
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeStream(w)
	}))
	defer fallback.Close()

	for _, tc := range []struct {
		name       string
		wantNode   string
		minElapsed time.Duration
		maxElapsed time.Duration
	}{
		{"connect_failure", "fallback", 0, 400 * time.Millisecond},
		{"cold_load", "primary", coldLoadDelay, ttftTimeout},
		{"stalled_ttft", "fallback", ttftTimeout, 1200 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 1)
			stop := make(chan struct{})
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				started <- struct{}{}
				if tc.name == "stalled_ttft" {
					select {
					case <-r.Context().Done():
					case <-stop:
					}
					return
				}
				timer := time.NewTimer(coldLoadDelay)
				defer timer.Stop()
				select {
				case <-timer.C:
					writeStream(w)
				case <-r.Context().Done():
				case <-stop:
				}
			}))
			t.Cleanup(func() {
				close(stop)
				primary.Close()
			})
			cfg := Config{
				ListenAddr:       "127.0.0.1:18080",
				RequireAuth:      boolPtr(false),
				ConnectTimeoutMs: int(connectTimeout.Milliseconds()),
				TTFTTimeoutMs:    int(ttftTimeout.Milliseconds()),
				Pools: map[string]PoolConfig{
					"pool/local-fast": {Nodes: []PoolTarget{
						{NodeID: "primary", Model: "qwen"},
						{NodeID: "fallback", Model: "qwen"},
					}},
				},
			}
			srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			transport := srv.client.Transport.(*http.Transport)
			t.Cleanup(transport.CloseIdleConnections)
			var refused atomic.Bool
			if tc.name == "connect_failure" {
				// Make the refusal immediate even when loopback SYN handling is slow.
				primaryAddr := primary.Listener.Addr().String()
				dial := transport.DialContext
				transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
					if addr == primaryAddr {
						refused.Store(true)
						return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
					}
					return dial(ctx, network, addr)
				}

				// Establish the healthy fallback connection before timing failover.
				warmCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				warmReq, err := http.NewRequestWithContext(warmCtx, http.MethodGet, fallback.URL, nil)
				if err != nil {
					t.Fatal(err)
				}
				warmResp, err := srv.client.Do(warmReq)
				if err != nil {
					t.Fatalf("warm fallback connection: %v", err)
				}
				_, err = io.Copy(io.Discard, warmResp.Body)
				warmResp.Body.Close()
				if err != nil {
					t.Fatalf("drain fallback response: %v", err)
				}
			}
			for _, node := range []contracts.NodeRecord{
				{NodeID: "primary", RelayEndpoint: primary.URL, Models: []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}}},
				{NodeID: "fallback", RelayEndpoint: fallback.URL, Models: []contracts.ModelInfo{{ID: "qwen"}}},
			} {
				if _, err := srv.Registry().UpsertHeartbeat(node); err != nil {
					t.Fatal(err)
				}
			}

			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
				`{"model":"pool/local-fast","messages":[],"stream":true}`,
			)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			start := time.Now()
			srv.Handler().ServeHTTP(rec, req)
			elapsed := time.Since(start)

			if rec.Code != http.StatusOK || rec.Header().Get("X-Served-Node") != tc.wantNode || !strings.Contains(rec.Body.String(), "data: [DONE]") {
				t.Fatalf("expected completed stream from %s, got HTTP %d from %q: %s", tc.wantNode, rec.Code, rec.Header().Get("X-Served-Node"), rec.Body.String())
			}
			if tc.name == "connect_failure" {
				if !refused.Load() {
					t.Fatal("primary dial was never attempted")
				}
			} else {
				select {
				case <-started:
				default:
					t.Fatal("primary never received the request")
				}
			}
			if elapsed < tc.minElapsed || elapsed >= tc.maxElapsed {
				t.Fatalf("elapsed %v, want [%v, %v)", elapsed, tc.minElapsed, tc.maxElapsed)
			}
		})
	}
}

func TestConcurrencySemaphoreAndGuardBusy503Failover(t *testing.T) {
	nodeAStarted := make(chan struct{})
	nodeARelease := make(chan struct{})
	var nodeAMode atomic.Int32 // 0 = block, 1 = 503 busy

	nodeASrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if nodeAMode.Load() == 1 {
			WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_guard_busy", "gaming_guard_active", "busy")
			return
		}
		select {
		case nodeAStarted <- struct{}{}:
		default:
		}
		<-nodeARelease
		WriteJSON(w, http.StatusOK, map[string]any{"served_by": "node-a"})
	}))
	defer nodeASrv.Close()

	nodeBSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]any{"served_by": "node-b"})
	}))
	defer nodeBSrv.Close()

	cfg := Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(false),
		Pools: map[string]PoolConfig{
			"pool/local-fast": {
				Nodes: []PoolTarget{
					{NodeID: "node-a", Model: "qwen"},
					{NodeID: "node-b", Model: "qwen"},
				},
			},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-a",
		RelayEndpoint: nodeASrv.URL,
		GuardState:    contracts.GuardReady,
		MaxInflight:   1,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	})
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-b",
		RelayEndpoint: nodeBSrv.URL,
		GuardState:    contracts.GuardReady,
		MaxInflight:   1,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Start 1st inflight request occupying node-a's single semaphore slot.
	firstDone := make(chan int, 1)
	go func() {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"node-a/qwen","messages":[]}`))
		if err != nil {
			firstDone <- 0
			return
		}
		resp.Body.Close()
		firstDone <- resp.StatusCode
	}()

	select {
	case <-nodeAStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for node-a first request")
	}

	// Concurrent pinned request to node-a/qwen must immediately return 503 node_concurrency_full.
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"node-a/qwen","messages":[]}`))
	if err != nil {
		t.Fatalf("concurrent pinned request: %v", err)
	}
	var errBody contracts.OpenAIErrorPayload
	_ = json.NewDecoder(resp.Body).Decode(&errBody)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || errBody.Error.Code != "node_concurrency_full" {
		t.Fatalf("expected 503 node_concurrency_full, got status=%d payload=%+v", resp.StatusCode, errBody)
	}

	// Concurrent pool request must immediately fail over to node-b without queuing.
	resp, err = http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	if err != nil {
		t.Fatalf("concurrent pool request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Served-Node") != "node-b" {
		t.Fatalf("expected failover to node-b, got status=%d served=%q", resp.StatusCode, resp.Header.Get("X-Served-Node"))
	}

	// Release first request; semaphore returns to 0.
	close(nodeARelease)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("expected first request 200, got %d", code)
	}

	// Switch node-a to 503 gaming_guard_active -> pool/local-fast immediately fails over to node-b.
	nodeAMode.Store(1)
	resp, err = http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	if err != nil {
		t.Fatalf("guard busy failover request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Served-Node") != "node-b" {
		t.Fatalf("expected immediate failover to node-b on 503, got status=%d served=%q", resp.StatusCode, resp.Header.Get("X-Served-Node"))
	}
}

type relayRoundTripFunc func(*http.Request) (*http.Response, error)

func (f relayRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestInferenceStalledBufferedBody(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       int
		cancelCaller bool
		completeBody bool
	}{
		{"503_failover", http.StatusServiceUnavailable, false, false},
		{"200_failover", http.StatusOK, false, false},
		{"400_failover", http.StatusBadRequest, false, false},
		{"400_completed", http.StatusBadRequest, false, true},
		{"503_caller_cancelled", http.StatusServiceUnavailable, true, false},
		{"200_caller_cancelled", http.StatusOK, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stall := make(chan struct{})
			const errorBody = `{"error":{"code":"invalid_request"}}`
			var firstCalls, fallbackCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				if tc.completeBody {
					fmt.Fprint(w, errorBody)
					return
				}
				w.(http.Flusher).Flush()
				<-stall
			}))
			defer first.Close()
			defer close(stall)

			const fallbackBody = `{"id":"fallback"}`
			fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fallbackCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, fallbackBody)
			}))
			defer fallback.Close()

			cfg := Config{
				ListenAddr:          "127.0.0.1:18080",
				RequireAuth:         boolPtr(false),
				IdleStreamTimeoutMs: 150,
				Pools: map[string]PoolConfig{
					"pool/local-fast": {Nodes: []PoolTarget{
						{NodeID: "node-1", Model: "qwen"},
						{NodeID: "node-2", Model: "qwen"},
					}},
				},
			}
			var opts []Option
			if tc.cancelCaller {
				opts = append(opts, WithRelayTransport(relayRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					resp, err := http.DefaultTransport.RoundTrip(r)
					if err == nil && r.URL.Host == strings.TrimPrefix(first.URL, "http://") {
						// Cancel after the headers arrive while the upstream body is stalled.
						cancel()
					}
					return resp, err
				})))
			}
			var audit bytes.Buffer
			srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewJSONHandler(&audit, nil)), opts...)
			if err != nil {
				t.Fatalf("new server: %v", err)
			}
			for nodeID, endpoint := range map[string]string{"node-1": first.URL, "node-2": fallback.URL} {
				if _, err := srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
					NodeID:        nodeID,
					RelayEndpoint: endpoint,
					GuardState:    contracts.GuardReady,
					MaxInflight:   1,
					Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
				}); err != nil {
					t.Fatalf("register %s: %v", nodeID, err)
				}
			}

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"model":"pool/local-fast"}`)).WithContext(ctx)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if got := srv.sem.Active("node-1"); got != 0 {
				t.Errorf("node-1 active slots = %d, want 0", got)
			}
			if got := firstCalls.Load(); got != 1 {
				t.Errorf("node-1 calls = %d, want 1", got)
			}
			if tc.cancelCaller {
				if fallbackCalls.Load() != 0 || rec.Code != http.StatusRequestTimeout ||
					!strings.Contains(rec.Body.String(), `"code":"client_cancelled"`) ||
					!strings.Contains(audit.String(), `"status":499`) ||
					!strings.Contains(audit.String(), `"failovers":0`) {
					t.Fatalf("expected terminal cancellation, got status=%d body=%q fallback calls=%d audit=%s",
						rec.Code, rec.Body.String(), fallbackCalls.Load(), audit.String())
				}
				return
			}
			if tc.completeBody {
				if fallbackCalls.Load() != 0 || rec.Code != http.StatusBadRequest ||
					rec.Header().Get("X-Served-Node") != "node-1" || rec.Body.String() != errorBody {
					t.Fatalf("expected forwarded 400, got status=%d served=%q body=%q fallback calls=%d",
						rec.Code, rec.Header().Get("X-Served-Node"), rec.Body.String(), fallbackCalls.Load())
				}
				return
			}
			if ctx.Err() != nil || fallbackCalls.Load() != 1 || rec.Code != http.StatusOK ||
				rec.Header().Get("X-Served-Node") != "node-2" || rec.Body.String() != fallbackBody {
				t.Fatalf("expected fallback success before caller deadline, got status=%d served=%q body=%q fallback calls=%d caller error=%v",
					rec.Code, rec.Header().Get("X-Served-Node"), rec.Body.String(), fallbackCalls.Load(), ctx.Err())
			}
		})
	}
}

func TestInferenceSSEFailoverBeforeBody(t *testing.T) {
	const (
		firstEvent   = "data: {\"id\":\"first\"}\n\n"
		fallbackBody = "data: {\"id\":\"fallback\"}\n\ndata: [DONE]\n\n"
	)
	for _, tc := range []struct {
		name              string
		idleTimeoutMs     int
		wantNode          string
		wantBody          string
		wantFallbackCalls int32
	}{
		{"empty_eof_before_first_byte", 5000, "node-2", fallbackBody, 1},
		{"read_error_or_idle_timeout_before_first_byte", 80, "node-2", fallbackBody, 1},
		{"mid_stream_disconnect_no_failover", 5000, "node-1", firstEvent, 0},
		{"caller_cancel_before_first_byte_no_failover", 5000, "", "", 0},
		{"eof_after_body_without_newline", 5000, "node-1", strings.TrimSpace(firstEvent), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var firstCalls, fallbackCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("X-Upstream-Node", "node-1")
				w.Header().Set("X-First-Node-Only", "present")
				w.WriteHeader(http.StatusOK)
				switch tc.name {
				case "mid_stream_disconnect_no_failover":
					fmt.Fprint(w, firstEvent)
					w.(http.Flusher).Flush()
					panic(http.ErrAbortHandler)
				case "eof_after_body_without_newline":
					fmt.Fprint(w, strings.TrimSpace(firstEvent))
				default:
					w.(http.Flusher).Flush()
					switch tc.name {
					case "caller_cancel_before_first_byte_no_failover", "read_error_or_idle_timeout_before_first_byte":
						<-r.Context().Done()
					}
				}
			}))
			defer first.Close()
			fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fallbackCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("X-Upstream-Node", "node-2")
				fmt.Fprint(w, fallbackBody)
			}))
			defer fallback.Close()

			cfg := Config{
				ListenAddr:          "127.0.0.1:18080",
				RequireAuth:         boolPtr(false),
				IdleStreamTimeoutMs: tc.idleTimeoutMs,
				Pools: map[string]PoolConfig{
					"pool/local-fast": {Nodes: []PoolTarget{
						{NodeID: "node-1", Model: "qwen"},
						{NodeID: "node-2", Model: "qwen"},
					}},
				},
			}
			var opts []Option
			if tc.wantNode == "" {
				opts = append(opts, WithRelayTransport(relayRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					resp, err := http.DefaultTransport.RoundTrip(r)
					// Cancel after the upstream headers arrive, while its body is still empty.
					cancel()
					return resp, err
				})))
			}
			srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)), opts...)
			if err != nil {
				t.Fatalf("new server: %v", err)
			}
			for nodeID, endpoint := range map[string]string{"node-1": first.URL, "node-2": fallback.URL} {
				if _, err := srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
					NodeID:        nodeID,
					RelayEndpoint: endpoint,
					GuardState:    contracts.GuardReady,
					MaxInflight:   1,
					Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
				}); err != nil {
					t.Fatalf("register %s: %v", nodeID, err)
				}
			}

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"model":"pool/local-fast","stream":true}`)).WithContext(ctx)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if firstCalls.Load() != 1 || fallbackCalls.Load() != tc.wantFallbackCalls {
				t.Fatalf("upstream calls = %d, %d; want 1, %d", firstCalls.Load(), fallbackCalls.Load(), tc.wantFallbackCalls)
			}
			if tc.wantNode != "node-1" && rec.Header().Get("X-First-Node-Only") != "" {
				t.Fatalf("first node's header leaked: %v", rec.Header())
			}
			if tc.wantNode == "" {
				if rec.Code != http.StatusRequestTimeout || !strings.Contains(rec.Body.String(), `"code":"client_cancelled"`) ||
					rec.Flushed || rec.Header().Get("X-Served-Node") != "" {
					t.Fatalf("expected cancellation before SSE commit, got status=%d flushed=%v headers=%v body=%q",
						rec.Code, rec.Flushed, rec.Header(), rec.Body.String())
				}
				return
			}
			if rec.Code != http.StatusOK || rec.Body.String() != tc.wantBody {
				t.Fatalf("status=%d body=%q; want 200 and %q", rec.Code, rec.Body.String(), tc.wantBody)
			}
			if values := rec.Header().Values("X-Upstream-Node"); len(values) != 1 || values[0] != tc.wantNode {
				t.Fatalf("upstream header = %v; want [%s]", values, tc.wantNode)
			}
			if served := rec.Header().Get("X-Served-Node"); served != tc.wantNode {
				t.Fatalf("served node = %q; want %q", served, tc.wantNode)
			}
		})
	}
}

type readFuncCloser struct {
	read func([]byte) (int, error)
}

func (r readFuncCloser) Read(p []byte) (int, error) { return r.read(p) }
func (r readFuncCloser) Close() error               { return nil }

func TestStreamSSEResponsePreCommitCancellationRaces(t *testing.T) {
	t.Run("caller_canceled_with_buffered_first_byte", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		upCtx, upCancel := context.WithCancel(ctx)
		defer upCancel()

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":      {"text/event-stream"},
				"X-First-Node-Only": {"present"},
			},
			Body: io.NopCloser(strings.NewReader("data: {\"id\":\"buffered\"}\n\n")),
		}
		rec := httptest.NewRecorder()
		res := streamSSEResponse(ctx, upCtx, rec, resp, upCancel, 5*time.Second, map[string]string{"X-Served-Node": "node-1"}, time.Now())
		if res.Committed || res.Retryable || res.StatusCode != 499 || res.ErrorCode != "client_cancelled" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if rec.Flushed || rec.Body.Len() != 0 || rec.Header().Get("X-First-Node-Only") != "" || rec.Header().Get("X-Served-Node") != "" {
			t.Fatalf("response mutated before commit: flushed=%v headers=%v body=%q", rec.Flushed, rec.Header(), rec.Body.String())
		}
	})

	t.Run("idle_timer_fired_while_peek_returns_first_byte", func(t *testing.T) {
		ctx := context.Background()
		upCtx, upCancel := context.WithCancel(ctx)
		defer upCancel()

		delivered := false
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":      {"text/event-stream"},
				"X-First-Node-Only": {"present"},
			},
			Body: readFuncCloser{read: func(p []byte) (int, error) {
				if delivered {
					return 0, io.EOF
				}
				// Wait deterministically until the pre-body idle timer has fired cancelUpstream().
				<-upCtx.Done()
				delivered = true
				return copy(p, "data: {\"id\":\"late\"}\n\n"), nil
			}},
		}
		rec := httptest.NewRecorder()
		res := streamSSEResponse(ctx, upCtx, rec, resp, upCancel, 15*time.Millisecond, map[string]string{"X-Served-Node": "node-1"}, time.Now())
		if res.Committed || !res.Retryable || res.StatusCode != http.StatusBadGateway || res.ErrorCode != "upstream_read_error" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if rec.Flushed || rec.Body.Len() != 0 || rec.Header().Get("X-First-Node-Only") != "" || rec.Header().Get("X-Served-Node") != "" {
			t.Fatalf("response mutated before commit: flushed=%v headers=%v body=%q", rec.Flushed, rec.Header(), rec.Body.String())
		}
	})
}

func TestSSEStreamingChunkPassthroughCancelAndLogRedaction(t *testing.T) {
	allowChunk2 := make(chan struct{})
	upstreamCancelled := make(chan struct{}, 1)

	sseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		fmt.Fprint(w, "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n")
		flusher.Flush()

		select {
		case <-allowChunk2:
		case <-r.Context().Done():
			upstreamCancelled <- struct{}{}
			return
		}

		fmt.Fprint(w, "data: {\"id\":\"c2\",\"choices\":[{\"delta\":{\"content\":\"lo\"}}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":8}}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer sseSrv.Close()

	var logBuf bytes.Buffer
	clusterSecret := "super-secret-cluster-token-xyz"
	clientSecret := "super-secret-client-token-abc"
	logger := logging.NewJSONLogger(&logBuf, slog.LevelInfo, clusterSecret, clientSecret)

	cfg := Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
		Pools: map[string]PoolConfig{
			"pool/local-fast": {Nodes: []PoolTarget{{NodeID: "node-sse", Model: "qwen"}}},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{ClusterToken: clusterSecret, ClientToken: clientSecret}, logger)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	_, _ = srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-sse",
		RelayEndpoint: sseSrv.URL,
		GuardState:    contracts.GuardReady,
		MaxInflight:   2,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Part 1: Verify chunk 1 arrives IMMEDIATELY (before allowChunk2 is closed) and usage + log redaction hold.
	promptSecret := "PRIVATE_USER_PROMPT_DO_NOT_LOG_4242"
	reqBody := fmt.Sprintf(`{"model":"pool/local-fast","stream":true,"messages":[{"role":"user","content":%q}]}`, promptSecret)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+clientSecret)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("expected 200 text/event-stream, got %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	reader := bufio.NewReader(resp.Body)
	firstLine, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(firstLine, `"hel"`) {
		t.Fatalf("expected immediate first SSE chunk before upstream completes, got line=%q err=%v", firstLine, err)
	}
	// Now allow chunk 2 + DONE.
	close(allowChunk2)
	rest, err := io.ReadAll(reader)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read remainder of SSE stream: %v", err)
	}
	if !strings.Contains(string(rest), `"lo"`) || !strings.Contains(string(rest), "data: [DONE]") {
		t.Fatalf("missing second chunk or DONE marker: %s", string(rest))
	}

	// Verify AuditRecord JSON log fields + zero secret/prompt leakage.
	logs := logBuf.String()
	if !strings.Contains(logs, `"inference_audit"`) ||
		!strings.Contains(logs, `"served_node":"node-sse"`) ||
		!strings.Contains(logs, `"prompt_tokens":12`) ||
		!strings.Contains(logs, `"completion_tokens":8`) {
		t.Fatalf("audit log missing expected fields: %s", logs)
	}
	if strings.Contains(logs, clusterSecret) || strings.Contains(logs, clientSecret) || strings.Contains(logs, promptSecret) {
		t.Fatalf("secret or raw prompt leaked into logs: %s", logs)
	}

	// Part 2: Client disconnect cancels upstream SSE handler.
	allowChunk2 = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req2.Header.Set("Authorization", "Bearer "+clientSecret)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("sse cancel request: %v", err)
	}
	r2 := bufio.NewReader(resp2.Body)
	if _, err := r2.ReadString('\n'); err != nil {
		t.Fatalf("read first chunk for cancel test: %v", err)
	}
	cancel()
	resp2.Body.Close()

	select {
	case <-upstreamCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected upstream context cancellation when SSE client disconnected")
	}
}

func TestHubNonStreamingTricklingBodyResetsIdleTimeout(t *testing.T) {
	chunks := []string{
		`{"id":"trickle-1",`,
		`"object":"chat.completion",`,
		`"choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],`,
		`"usage":{"prompt_tokens":3,"completion_tokens":2}}`,
	}
	wantBody := strings.Join(chunks, "")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		for _, chunk := range chunks {
			time.Sleep(45 * time.Millisecond)
			_, _ = io.WriteString(w, chunk)
			flusher.Flush()
		}
	}))
	defer upstream.Close()

	cfg := Config{
		ListenAddr:          "127.0.0.1:18080",
		RequireAuth:         boolPtr(false),
		IdleStreamTimeoutMs: 120,
		Pools: map[string]PoolConfig{
			"pool/local-fast": {Nodes: []PoolTarget{{NodeID: "node-trickle", Model: "qwen"}}},
		},
	}
	srv, err := NewServer(cfg, ResolvedSecrets{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	if _, err := srv.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID:        "node-trickle",
		RelayEndpoint: upstream.URL,
		GuardState:    contracts.GuardReady,
		MaxInflight:   1,
		Models:        []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	}); err != nil {
		t.Fatalf("register node: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"pool/local-fast","stream":false}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != wantBody {
		t.Fatalf("trickling response failed: status=%d body=%q want=%q", rec.Code, rec.Body.String(), wantBody)
	}
}
