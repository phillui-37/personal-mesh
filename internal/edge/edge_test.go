package edge

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func boolPtr(b bool) *bool { return &b }

type recordingRoundTripper struct{ attempts atomic.Int32 }

func (rt *recordingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	rt.attempts.Add(1)
	return nil, errors.New("unexpected outbound request")
}

func TestInsecureHubRuntimeGuardsBlockAllOutboundRequests(t *testing.T) {
	transport := &recordingRoundTripper{}
	node, err := NewNode(Config{NodeID: "node-target", HubURL: "http://127.0.0.1:14100"}, ResolvedSecrets{ClusterToken: "tok1"}, nil, WithHubTransport(transport))
	if err != nil {
		t.Fatal(err)
	}
	node.cfg.HubURL = "http://192.0.2.60:14100"
	if err := node.sendHeartbeat(context.Background()); err == nil || !strings.Contains(err.Error(), "insecure_hub_url") {
		t.Fatalf("heartbeat guard: %v", err)
	}
	if err := node.refreshDirectory(context.Background()); err == nil || !strings.Contains(err.Error(), "insecure_hub_url") {
		t.Fatalf("directory guard: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"pool/cloud-test","messages":[]}`))
	response := httptest.NewRecorder()
	node.RouterHandler().ServeHTTP(response, request)
	if response.Code != http.StatusBadGateway || !strings.Contains(response.Body.String(), "insecure_hub_url") {
		t.Fatalf("forward guard: %d %s", response.Code, response.Body.String())
	}
	meta := hub.OpenAIRequestMeta{Model: "node/model", Fields: map[string]json.RawMessage{"model": json.RawMessage(`"node/model"`)}}
	result, _, _, _ := node.dispatchToNode(httptest.NewRecorder(), request, "/v1/chat/completions", meta, contracts.NodeRecord{NodeID: "node"}, "model", "", "request", "caller", time.Now(), 0)
	if result.ErrorCode != "insecure_hub_url" {
		t.Fatalf("relay guard: %+v", result)
	}
	if transport.attempts.Load() != 0 {
		t.Fatal("insecure hub URL caused outbound requests")
	}
}

func TestLoadIngressModelAllowlist(t *testing.T) {
	for _, tc := range []struct {
		name, field, wantError string
		want                   IngressModelAllowlist
	}{
		{name: "omitted"},
		{name: "deny all", field: `, "ingress_allowed_models":[]`, want: IngressModelAllowlist{}},
		{name: "exact IDs", field: `, "ingress_allowed_models":["model","Model"]`, want: IngressModelAllowlist{"model", "Model"}},
		{name: "malformed UTF-8", field: ", \"ingress_allowed_models\":[\"model-\xff\"]", wantError: "invalid Unicode"},
		{name: "unpaired high surrogate", field: `, "ingress_allowed_models":["model-\uD800"]`, wantError: "invalid Unicode"},
		{name: "unpaired low surrogate", field: `, "ingress_allowed_models":["model-\uDC00"]`, wantError: "invalid Unicode"},
		{name: "escaped replacement character", field: `, "ingress_allowed_models":["model-\uFFFD"]`, want: IngressModelAllowlist{"model-\uFFFD"}},
		{name: "literal replacement character", field: `, "ingress_allowed_models":["model-�"]`, want: IngressModelAllowlist{"model-\uFFFD"}},
		{name: "surrogate pair", field: `, "ingress_allowed_models":["model-\uD83D\uDE00"]`, want: IngressModelAllowlist{"model-\U0001F600"}},
		{name: "null", field: `, "ingress_allowed_models":null`, wantError: "cannot be null"},
		{name: "blank", field: `, "ingress_allowed_models":[""]`, wantError: "non-empty"},
		{name: "whitespace", field: `, "ingress_allowed_models":[" \t"]`, wantError: "non-empty"},
		{name: "padded", field: `, "ingress_allowed_models":["model "]`, wantError: "whitespace"},
		{name: "duplicate", field: `, "ingress_allowed_models":["model","model"]`, wantError: "duplicates"},
		{name: "duplicate key", field: `, "ingress_allowed_models":[], "ingress_allowed_models":["model"]`, wantError: "duplicate config key"},
		{name: "uppercase key", field: `, "INGRESS_ALLOWED_MODELS":[]`, wantError: "must be spelled"},
		{name: "mixed-case key", field: `, "Ingress_Allowed_Models":[]`, wantError: "must be spelled"},
		{name: "non-string", field: `, "ingress_allowed_models":[123]`, wantError: "array of model ID strings"},
		{name: "null element", field: `, "ingress_allowed_models":[null]`, wantError: "array of model ID strings"},
		{name: "not an array", field: `, "ingress_allowed_models":"model"`, wantError: "array of model ID strings"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "edge.json")
			if err := os.WriteFile(path, []byte(`{"node_id":"test-node"`+tc.field+`}`), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), "ingress_allowed_models") || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected ingress allowlist error containing %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			roundTripped, err := DecodeConfig(raw)
			if err != nil {
				t.Fatal(err)
			}
			for _, actual := range []IngressModelAllowlist{cfg.IngressAllowedModels, roundTripped.IngressAllowedModels} {
				if (actual == nil) != (tc.want == nil) || !slices.Equal(actual, tc.want) {
					t.Fatalf("allowlist = %#v, want %#v", actual, tc.want)
				}
			}
		})
	}
}

func TestIngressModelAllowlistInference(t *testing.T) {
	const (
		chat       = "/v1/chat/completions"
		embeddings = "/v1/embeddings"
		token      = "test-ingress-credential"
		prompt     = "private prompt text"
		streamBody = "data: {\"choices\":[]}\n\ndata: [DONE]\n\n"
	)
	type receivedRequest struct{ path, body string }
	requests := make(chan receivedRequest, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		select {
		case requests <- receivedRequest{r.URL.Path, string(body)}:
		default:
			t.Error("unexpected extra backend request")
		}
		if bytes.Contains(body, []byte(`"stream": true`)) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, streamBody)
			w.(http.Flusher).Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer backend.Close()

	for _, tc := range []struct {
		name, path, body, code string
		wantModel              string
		status                 int
		denyAll, busy, noAuth  bool
		full                   bool
	}{
		{name: "chat", path: chat, body: `{"model": "model", "messages": []}`, status: 200},
		{name: "chat SSE", path: chat, body: `{"model": "model", "stream": true, "messages": []}`, status: 200},
		{name: "embeddings", path: embeddings, body: `{"model": "model", "input": "example"}`, status: 200},
		{name: "case", path: chat, body: `{"model":"Model"}`, wantModel: "Model", status: 403, code: "model_not_allowed"},
		{name: "prefix", path: chat, body: `{"model":"mode"}`, wantModel: "mode", status: 403, code: "model_not_allowed"},
		{name: "suffix", path: embeddings, body: `{"model":"model-extra"}`, wantModel: "model-extra", status: 403, code: "model_not_allowed"},
		{name: "leading text", path: embeddings, body: `{"model":"extra-model"}`, wantModel: "extra-model", status: 403, code: "model_not_allowed"},
		{name: "unlisted", path: chat, body: `{"model":"other","messages":[{"content":"` + prompt + `"}]}`, wantModel: "other", status: 403, code: "model_not_allowed"},
		{name: "oversized model audit", path: chat, body: `{"model":"` + strings.Repeat("\u20ac", 4096) + `","messages":[{"content":"` + prompt + `"}]}`, wantModel: strings.Repeat("\u20ac", 80) + "...(truncated)", status: 403, code: "model_not_allowed"},
		{name: "padded", path: chat, body: `{"model":" model "}`, wantModel: " model ", status: 403, code: "model_not_allowed"},
		{name: "missing", path: embeddings, body: `{"input":"example"}`, status: 403, code: "model_not_allowed"},
		{name: "empty", path: chat, body: `{"model":""}`, status: 403, code: "model_not_allowed"},
		{name: "null", path: chat, body: `{"model":null}`, status: 403, code: "model_not_allowed"},
		{name: "deny all", path: chat, body: `{"model":"model"}`, wantModel: "model", status: 403, code: "model_not_allowed", denyAll: true},
		{name: "redaction", path: chat, body: `{"model":"` + token + `"}`, wantModel: logging.RedactedValue, status: 403, code: "model_not_allowed"},
		{name: "auth before guard", path: chat, body: `{"model":"other"}`, status: 401, code: "unauthorized", noAuth: true, busy: true},
		{name: "guard before policy", path: chat, body: `{"model":"other"}`, status: 503, code: "node_guard_busy", busy: true},
		{name: "guard before parsing", path: chat, body: `{"model":`, status: 503, code: "node_guard_busy", busy: true},
		{name: "policy before concurrency", path: embeddings, body: `{"model":"other"}`, wantModel: "other", status: 403, code: "model_not_allowed", full: true},
		{name: "allowed at capacity", path: chat, body: `{"model":"model"}`, status: 503, code: "node_concurrency_full", full: true},
		{name: "malformed", path: chat, body: `{"model":`, status: 400, code: "invalid_request"},
		{name: "non-string", path: chat, body: `{"model":123}`, status: 400, code: "invalid_request"},
		{name: "invalid UTF-8", path: chat, body: "{\"model\":\"\xff\"}", status: 400, code: "invalid_request"},
		{name: "unpaired high surrogate", path: chat, body: `{"model":"\uD800"}`, status: 400, code: "invalid_request"},
		{name: "unpaired low surrogate", path: chat, body: `{"model":"\uDC00"}`, status: 400, code: "invalid_request"},
		{name: "high surrogate followed by non-surrogate", path: chat, body: `{"model":"\uD800\u0041"}`, status: 400, code: "invalid_request"},
		{name: "literal replacement character", path: chat, body: "{\"model\":\"\uFFFD\"}", status: 200},
		{name: "escaped replacement character", path: chat, body: `{"model":"\uFFFD"}`, status: 200},
		{name: "surrogate pair", path: chat, body: `{"model":"\uD83D\uDE00"}`, status: 200},
		{name: "escaped backslash", path: chat, body: `{"model":"\\uD800"}`, status: 200},
		{name: "duplicate model", path: chat, body: `{"model":"other","model":"model"}`, status: 400, code: "invalid_request"},
		{name: "ambiguous model key", path: chat, body: `{"model":"model","Model":"other"}`, status: 400, code: "invalid_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			cfg := Config{NodeID: "test-node", LocalBackendURL: backend.URL, IngressAllowedModels: IngressModelAllowlist{"model", "\uFFFD", "\U0001F600", "\\uD800"}}
			if tc.denyAll {
				cfg.IngressAllowedModels = IngressModelAllowlist{}
			}
			if tc.busy {
				cfg.Guard.State = string(contracts.GuardBusy)
			}
			n, err := NewNode(cfg, ResolvedSecrets{ClusterToken: token}, logging.NewJSONLogger(&logs, slog.LevelInfo, token))
			if err != nil {
				t.Fatal(err)
			}
			send := func(body string, auth bool) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(body))
				if auth {
					req.Header.Set("Authorization", "Bearer "+token)
				}
				req.Header.Set("X-Request-ID", "allowlist-test")
				w := httptest.NewRecorder()
				n.IngressHandler().ServeHTTP(w, req)
				return w
			}
			if tc.full {
				release, ok := n.sem.TryAcquire(cfg.NodeID, 1)
				if !ok {
					t.Fatal("failed to pre-acquire concurrency slot")
				}
				defer release()
			}
			w := send(tc.body, !tc.noAuth)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d, body = %s", w.Code, tc.status, w.Body)
			}
			if tc.status == http.StatusOK {
				select {
				case got := <-requests:
					if got.path != tc.path || got.body != tc.body {
						t.Fatalf("backend received %#v, want path %q and original body", got, tc.path)
					}
				default:
					t.Fatal("backend received no request")
				}
				if strings.Contains(tc.body, `"stream": true`) {
					if w.Body.String() != streamBody || !w.Flushed {
						t.Fatalf("SSE was not flushed intact: %q", w.Body.String())
					}
				} else if w.Body.String() != `{"ok":true}` {
					t.Fatalf("unexpected backend response: %q", w.Body.String())
				}
				return
			}
			select {
			case got := <-requests:
				t.Fatalf("rejected inference reached backend at %s", got.path)
			default:
			}
			var payload contracts.OpenAIErrorPayload
			if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil || payload.Error.Code != tc.code {
				t.Fatalf("want error %q, got %s", tc.code, w.Body)
			}
			if tc.status == http.StatusForbidden {
				var entry struct{ Audit contracts.AuditRecord }
				if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
					t.Fatal(err)
				}
				if a := entry.Audit; a.RequestID != "allowlist-test" || a.RequestedModel != tc.wantModel || a.Status != 403 || a.ErrorCode != tc.code {
					t.Fatalf("unexpected audit: %+v", a)
				}
				if strings.Contains(logs.String(), prompt) || strings.Contains(logs.String(), token) {
					t.Fatal("audit contains prompt or credential")
				}
				if !tc.full && !tc.denyAll {
					if next := send(`{"model":"model"}`, true); next.Code != http.StatusOK {
						t.Fatalf("allowed request after denial failed: %s", next.Body)
					}
					select {
					case <-requests:
					default:
						t.Fatal("allowed request after denial did not reach backend")
					}
				}
			}
		})
	}
}

type notifyingReader struct {
	io.Reader
	started chan<- struct{}
	once    sync.Once
}

func (r *notifyingReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	return r.Reader.Read(p)
}

func TestIngressAllowlistParseBackpressure(t *testing.T) {
	const token = "test-ingress-token"
	n, err := NewNode(Config{NodeID: "test-node", IngressAllowedModels: IngressModelAllowlist{"model"}}, ResolvedSecrets{ClusterToken: token}, nil)
	if err != nil {
		t.Fatal(err)
	}
	send := func(body io.Reader) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", body)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		n.IngressHandler().ServeHTTP(w, req)
		return w
	}

	var writers []*io.PipeWriter
	var requests sync.WaitGroup
	defer func() {
		for _, writer := range writers {
			writer.Close()
		}
		requests.Wait()
	}()

	for range ingressParseLimit {
		reader, writer := io.Pipe()
		writers = append(writers, writer)
		started := make(chan struct{})
		requests.Add(1)
		go func() {
			defer requests.Done()
			defer reader.Close()
			if w := send(&notifyingReader{Reader: reader, started: started}); w.Code != http.StatusBadRequest {
				t.Errorf("empty body status = %d, want 400", w.Code)
			}
		}()
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("request did not enter body parsing")
		}
	}

	const denied = `{"model":"other"}`
	body := strings.NewReader(denied)
	overflow := make(chan *httptest.ResponseRecorder, 1)
	requests.Add(1)
	go func() {
		defer requests.Done()
		overflow <- send(body)
	}()
	var w *httptest.ResponseRecorder
	select {
	case w = <-overflow:
	case <-time.After(5 * time.Second):
		t.Fatal("request blocked with all parse slots occupied")
	}
	var payload contracts.OpenAIErrorPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil || w.Code != http.StatusServiceUnavailable || payload.Error.Code != "node_busy" {
		t.Fatalf("expected 503 node_busy, got %d: %s", w.Code, w.Body)
	}
	if body.Len() != len(denied) {
		t.Fatal("request body was read with all parse slots occupied")
	}

	for _, writer := range writers {
		writer.Close()
	}
	requests.Wait()
	if w := send(strings.NewReader(denied)); w.Code != http.StatusForbidden {
		t.Fatalf("request after parse slots were released got %d: %s", w.Code, w.Body)
	}
}

func TestIngressAllowlistBodyReadTimeout(t *testing.T) {
	const (
		token   = "test-ingress-timeout-credential"
		timeout = 50 * time.Millisecond
		path    = "/v1/chat/completions"
		first   = "data: {\"choices\":[]}\n\n"
		last    = "data: [DONE]\n\n"
	)
	var backendCalls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		backendCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, first)
		w.(http.Flusher).Flush()
		time.Sleep(3 * timeout)
		fmt.Fprint(w, last)
	}))
	defer backend.Close()
	n, err := NewNode(Config{NodeID: "test-node", LocalBackendURL: backend.URL, IngressAllowedModels: IngressModelAllowlist{"model"}}, ResolvedSecrets{ClusterToken: token}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.ingressBodyReadTimeout = timeout
	server := httptest.NewServer(n.IngressHandler())
	defer server.Close()

	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Length: 100\r\n\r\n{", path, server.Listener.Addr(), token); err != nil {
		t.Fatal(err)
	}
	stalled, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Body.Close()
	var payload struct {
		Error struct{ Type, Code string }
	}
	if err := json.NewDecoder(stalled.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if stalled.StatusCode != http.StatusRequestTimeout || payload.Error.Type != "invalid_request_error" || payload.Error.Code != "request_timeout" {
		t.Fatalf("stalled upload status = %d, error = %+v", stalled.StatusCode, payload.Error)
	}
	if calls := backendCalls.Load(); calls != 0 {
		t.Fatalf("stalled upload reached backend %d times", calls)
	}

	req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(`{"model":"model","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := server.Client()
	client.Timeout = 5 * time.Second
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || string(body) != first+last {
		t.Fatalf("stream status = %d, body = %q, read error = %v", resp.StatusCode, body, err)
	}
	if slots := len(n.ingressParses); slots != 0 {
		t.Fatalf("%d ingress parse slots still occupied", slots)
	}
}

func TestIngressModelAllowlistAdvertisements(t *testing.T) {
	const ingressToken = "test-ingress-token"
	discovered := []contracts.ModelInfo{{ID: "other"}, {ID: "model", HotLoaded: true}, {ID: "Model"}}
	configured := []contracts.ModelInfo{{ID: "model"}, {ID: "fallback"}}
	for _, tc := range []struct {
		name       string
		allowlist  IngressModelAllowlist
		discovered []contracts.ModelInfo
		want       []contracts.ModelInfo
	}{
		{"omitted", nil, discovered, discovered},
		{"discovered", IngressModelAllowlist{"model", "fallback"}, discovered, discovered[1:2]},
		{"all discovered denied", IngressModelAllowlist{"fallback"}, discovered, nil},
		{"configured fallback", IngressModelAllowlist{"model"}, nil, configured[:1]},
		{"deny all", IngressModelAllowlist{}, discovered, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{NodeID: "test-node", Models: configured, IngressAllowedModels: tc.allowlist}
			n, err := NewNode(cfg, ResolvedSecrets{ClusterToken: ingressToken}, nil,
				WithModelDiscoverer(func(context.Context) ([]contracts.ModelInfo, error) { return tc.discovered, nil }))
			if err != nil {
				t.Fatal(err)
			}
			for _, models := range [][]contracts.ModelInfo{n.CurrentModels(t.Context()), n.BuildHeartbeatRecord(t.Context()).Models} {
				if !slices.EqualFunc(models, tc.want, func(a, b contracts.ModelInfo) bool {
					return a.ID == b.ID && a.HotLoaded == b.HotLoaded
				}) || (tc.allowlist != nil && models == nil) {
					t.Fatalf("advertised models = %#v, want %#v", models, tc.want)
				}
			}
			req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			req.Header.Set("Authorization", "Bearer "+ingressToken)
			w := httptest.NewRecorder()
			n.IngressHandler().ServeHTTP(w, req)
			var response struct{ Data []hub.OpenAIModelObject }
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || w.Code != http.StatusOK || response.Data == nil || len(response.Data) != len(tc.want) {
				t.Fatalf("unexpected model list (%d): %s", w.Code, w.Body)
			}
			for i, model := range response.Data {
				if model.ID != tc.want[i].ID {
					t.Fatalf("listed model = %q, want %q", model.ID, tc.want[i].ID)
				}
			}
		})
	}
}

func TestEdgeStrictConfigAndLoopbackValidation(t *testing.T) {
	// Unknown field rejected.
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","extra_field":true}`)); err == nil {
		t.Fatal("expected error for unknown JSON field")
	}
	// Non-loopback router_listen_addr rejected without opt-in.
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","router_listen_addr":"0.0.0.0:14000"}`)); err == nil {
		t.Fatal("expected error for non-loopback router_listen_addr")
	}
	// Non-loopback local_backend_url rejected without opt-in.
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","local_backend_url":"http://198.51.100.10:11434"}`)); err == nil {
		t.Fatal("expected error for non-loopback local_backend_url")
	}
	// pool/local-* with cloud_targets rejected.
	if _, err := DecodeConfig([]byte(`{
		"node_id": "edge-1",
		"pools": {"pool/local-fast": {"cloud_targets": [{"provider": "c", "model": "m"}]}}
	}`)); err == nil {
		t.Fatal("expected error for cloud_targets inside pool/local-*")
	}
	// Default router listen addr is 127.0.0.1:14000.
	cfg, err := DecodeConfig([]byte(`{"node_id":"edge-1","local_backend_url":"http://127.0.0.1:11434"}`))
	if err != nil {
		t.Fatalf("valid edge config failed: %v", err)
	}
	if cfg.EffectiveRouterAddr() != DefaultRouterListenAddr {
		t.Fatalf("expected default %q, got %q", DefaultRouterListenAddr, cfg.EffectiveRouterAddr())
	}
}

func TestGuardConfigRejectsNullPolicyFields(t *testing.T) {
	for _, raw := range []string{
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","fail_closed_on_missing":null,"fail_closed_on_missing":false}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","fail_closed_on_missing":false,"fail_closed_on_missing":null}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","max_age_ms":15000,"MAX_AGE_MS":10000}}`,
	} {
		if _, err := DecodeConfig([]byte(raw)); err == nil {
			t.Errorf("duplicate guard policy field was accepted: %s", raw)
		}
	}
	for _, field := range []string{"fail_closed_on_missing", "max_age_ms", "max_future_skew_ms"} {
		raw := fmt.Sprintf(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","%s":null}}`, field)
		if _, err := DecodeConfig([]byte(raw)); err == nil {
			t.Errorf("%s null was accepted", field)
		}
	}
	for _, field := range []string{"FAIL_CLOSED_ON_MISSING", "Max_Age_Ms", "MAX_FUTURE_SKEW_MS"} {
		raw := fmt.Sprintf(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","%s":null}}`, field)
		if _, err := DecodeConfig([]byte(raw)); err == nil {
			t.Errorf("%s null was accepted", field)
		}
	}
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","extra":true}}`)); err == nil {
		t.Fatal("unknown field inside guard was accepted")
	}
	for _, raw := range []string{
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard"}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","fail_closed_on_missing":false,"max_age_ms":0}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","fail_closed_on_missing":false,"max_age_ms":15000,"max_future_skew_ms":0}}`,
	} {
		if _, err := DecodeConfig([]byte(raw)); err != nil {
			t.Errorf("valid guard config rejected: %v", err)
		}
	}
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","fail_closed_on_missing":false,"max_age_ms":0,"max_future_skew_ms":0}}`)); err == nil {
		t.Fatal("max_future_skew_ms without positive max_age_ms was accepted")
	}
}

func TestGuardConfigRejectsDuplicateFilePath(t *testing.T) {
	for _, raw := range []string{
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","file_path":"other"}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","FILE_PATH":"other"}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard"},"guard":{"FILE_PATH":"other"}}`,
	} {
		if _, err := DecodeConfig([]byte(raw)); err == nil {
			t.Errorf("duplicate guard file_path was accepted: %s", raw)
		}
	}
}

func TestGuardConfigRejectsRepeatedObjectPolicyOverride(t *testing.T) {
	raw := []byte(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","max_age_ms":15000},"guard":{"max_age_ms":0}}`)
	if _, err := DecodeConfig(raw); err == nil {
		t.Fatal("expected repeated guard policy field across guard objects to be rejected")
	}
}

func TestGuardConfigUnmarshalCanBeReused(t *testing.T) {
	validGuardJSON := []byte(`{"type":"file","file_path":"guard","max_age_ms":15000}`)
	var guardCfg GuardConfig
	if err := json.Unmarshal(validGuardJSON, &guardCfg); err != nil {
		t.Fatalf("first guard unmarshal: %v", err)
	}
	if err := json.Unmarshal(validGuardJSON, &guardCfg); err != nil {
		t.Fatalf("second guard unmarshal: %v", err)
	}
}

func TestGuardConfigRejectsUnicodeCaseFoldedPolicyFields(t *testing.T) {
	for _, raw := range []string{
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","max_age_m\u017f":null}}`,
		`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","max_age_ms":15000,"max_age_m\u017f":10000}}`,
	} {
		if _, err := DecodeConfig([]byte(raw)); err == nil {
			t.Errorf("expected Unicode case-folded policy field to be rejected: %s", raw)
		}
	}
}

func TestNonFileGuardRejectsPresentEmptyFileFields(t *testing.T) {
	for _, guardType := range []string{"static", "process"} {
		for _, field := range []string{`"file_path": " "`, `"missing_reason": ""`} {
			raw := fmt.Sprintf(`{"node_id":"edge-1","guard":{"type":%q,%s}}`, guardType, field)
			if _, err := DecodeConfig([]byte(raw)); err == nil {
				t.Errorf("%s guard accepted %s", guardType, field)
			}
		}
	}
	if (GuardConfig{Type: "static", FilePath: " "}).Validate() == nil ||
		(GuardConfig{Type: "process", MissingReason: " "}).Validate() == nil {
		t.Fatal("programmatic non-file guard accepted whitespace file options")
	}
}

func TestRepeatedGuardKeyPreservesFailClosedConfig(t *testing.T) {
	const token = "repeated-guard-test-token"
	raw := fmt.Sprintf(`{"node_id":"edge-1","ingress_listen_addr":"127.0.0.1:0","guard":{"type":"file","file_path":%q,"fail_closed_on_missing":true},"guard":null}`, filepath.Join(t.TempDir(), "missing-guard"))
	cfg, err := DecodeConfig([]byte(raw))
	if err != nil {
		t.Fatalf("decode repeated guard config: %v", err)
	}
	node, err := NewNode(cfg, ResolvedSecrets{ClusterToken: token}, nil)
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"qwen","messages":[]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	resp := httptest.NewRecorder()
	node.IngressHandler().ServeHTTP(resp, req)
	var payload contracts.OpenAIErrorPayload
	if err := json.Unmarshal(resp.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode ingress error: %v", err)
	}
	if resp.Code != http.StatusServiceUnavailable || payload.Error.Code != "node_guard_busy" || payload.Error.Reason != "guard_file_missing" {
		t.Fatalf("ingress = %d %s, want 503/node_guard_busy/guard_file_missing", resp.Code, resp.Body.String())
	}
}

func TestTopLevelNullGuardUsesDefaultStaticGuard(t *testing.T) {
	cfg, err := DecodeConfig([]byte(`{"node_id":"edge-1","guard":null}`))
	if err != nil {
		t.Fatalf("decode null guard config: %v", err)
	}
	guard, err := cfg.Guard.BuildGuard()
	if err != nil {
		t.Fatalf("build default guard: %v", err)
	}
	status := guard.Status(context.Background())
	if status.State != contracts.GuardReady || status.Reason != "" {
		t.Fatalf("default guard status = %+v, want ready", status)
	}
}

func TestNewNodeOptionCanBuildHeartbeatRecord(t *testing.T) {
	called := false
	_, err := NewNode(Config{NodeID: "edge-1"}, ResolvedSecrets{}, nil, func(n *Node) {
		_ = n.BuildHeartbeatRecord(context.Background())
		called = true
	})
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("constructor option was not called")
	}
}

func TestGuardConfigFreshnessValidation(t *testing.T) {
	skew := 1000
	negative := -1
	zero := 0
	positive := 1
	for _, cfg := range []GuardConfig{
		{Type: "file", FilePath: "guard", MaxAgeMs: &negative},
		{Type: "file", FilePath: "guard", MaxFutureSkewMs: func() *int { n := -1; return &n }(), MaxAgeMs: &positive},
		{Type: "static", FailClosedOnMissing: boolPtr(false)},
		{Type: "static", MaxAgeMs: &zero},
		{Type: "static", FilePath: "guard"},
		{Type: "process", FilePath: "guard"},
		{Type: "process", MissingReason: "missing"},
		{Type: "file", FilePath: "guard", MaxFutureSkewMs: &skew},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected invalid guard config: %+v", cfg)
		}
	}
	if _, err := DecodeConfig([]byte(`{"node_id":"edge-1","guard":{"type":"file","file_path":"guard","max_age_ms":9223372036855}}`)); err == nil {
		t.Fatal("expected overflow JSON guard config to be rejected")
	}
	if strconv.IntSize == 64 {
		var overflow64 int64 = 9223372036855
		overflowInt := int(overflow64)
		if err := (GuardConfig{Type: "file", FilePath: "guard", MaxAgeMs: &overflowInt}).Validate(); err == nil {
			t.Fatal("expected overflow guard config to be rejected")
		}
	}
	maxAge := 15000
	if err := (GuardConfig{Type: "file", FilePath: "guard", FailClosedOnMissing: boolPtr(true), MaxAgeMs: &maxAge, MaxFutureSkewMs: &skew}).Validate(); err != nil {
		t.Fatalf("valid file guard config rejected: %v", err)
	}
}

func TestStaticGuardBuildUsesInjectedClock(t *testing.T) {
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	guard, err := (GuardConfig{Type: "static"}).BuildGuardWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if status := guard.Status(context.Background()); !status.CheckedAt.Equal(now) {
		t.Fatalf("checked_at = %v, want %v", status.CheckedAt, now)
	}
}

func TestFileGuardFreshnessAuthenticatedIngress(t *testing.T) {
	const token = "synthetic" + "-test-token"
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}
	guardPath := filepath.Join(t.TempDir(), "guard.json")
	var backendHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		backendHits.Add(1)
		hub.WriteJSON(w, http.StatusOK, map[string]any{"id": "synthetic"})
	}))
	defer backend.Close()
	node, err := NewNode(Config{
		NodeID: "synthetic-node", LocalBackendURL: backend.URL,
		Guard: GuardConfig{Type: "file", FilePath: guardPath, FailClosedOnMissing: boolPtr(true), MaxAgeMs: func() *int { n := 15000; return &n }()},
	}, ResolvedSecrets{ClusterToken: token}, slog.New(slog.NewTextHandler(io.Discard, nil)), WithClock(getNow))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(node.IngressHandler())
	defer server.Close()
	request := func(path string) (*http.Response, []byte) {
		t.Helper()
		var body io.Reader
		method := http.MethodGet
		if path == "/v1/chat/completions" {
			method = http.MethodPost
			body = strings.NewReader(`{"model":"synthetic","messages":[]}`)
		}
		req, err := http.NewRequest(method, server.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		return resp, data
	}
	checkOffline := func(reason string) {
		t.Helper()
		resp, body := request("/v1/chat/completions")
		var payload contracts.OpenAIErrorPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("decode inference error payload: %v", err)
		}
		if resp.StatusCode != http.StatusServiceUnavailable ||
			payload.Error.Code != "node_guard_busy" || payload.Error.Reason != reason {
			t.Fatalf("inference = %d %s", resp.StatusCode, body)
		}
		resp, body = request("/guard/status")
		var status contracts.GuardStatus
		if err := json.Unmarshal(body, &status); err != nil {
			t.Fatalf("decode guard status: %v", err)
		}
		if resp.StatusCode != http.StatusOK ||
			status.State != contracts.GuardOffline || status.Reason != reason {
			t.Fatalf("status = %d %s", resp.StatusCode, body)
		}
		record := node.BuildHeartbeatRecord(context.Background())
		if record.GuardState != contracts.GuardOffline || record.GuardReason != reason {
			t.Fatalf("heartbeat = %+v", record)
		}
	}
	checkOffline("guard_file_missing")
	if backendHits.Load() != 0 {
		t.Fatalf("backend hits after missing state = %d", backendHits.Load())
	}
	if err := guards.WriteFileGuardStateAt(guardPath, contracts.GuardReady, "", getNow()); err != nil {
		t.Fatal(err)
	}
	resp, _ := request("/v1/chat/completions")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fresh request status = %d", resp.StatusCode)
	}
	if backendHits.Load() != 1 {
		t.Fatalf("backend hits after fresh state = %d", backendHits.Load())
	}
	advance(16 * time.Second)
	checkOffline("guard_file_stale")
	if backendHits.Load() != 1 {
		t.Fatalf("backend hits after stale state = %d", backendHits.Load())
	}
	if err := guards.WriteFileGuardStateAt(guardPath, contracts.GuardReady, "", getNow()); err != nil {
		t.Fatal(err)
	}
	resp, _ = request("/v1/chat/completions")
	if resp.StatusCode != http.StatusOK || backendHits.Load() != 2 {
		t.Fatalf("recovery response=%d hits=%d", resp.StatusCode, backendHits.Load())
	}
}

func TestSameLANDirectFirstAndVPSRelayFallback(t *testing.T) {
	const clusterToken = "test-cluster-token-lan-relay"
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 1. Start VPS Hub with a counter for relayed inference requests.
	hubCfg := hub.Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {
				Nodes: []hub.PoolTarget{{NodeID: "node-b", Model: "qwen2.5"}},
			},
		},
	}
	hubSrv, err := hub.NewServer(hubCfg, hub.ResolvedSecrets{ClusterToken: clusterToken, ClientToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new hub server: %v", err)
	}
	var vpsRelayHits atomic.Int32
	hubHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" || r.URL.Path == "/v1/embeddings" {
			vpsRelayHits.Add(1)
		}
		hubSrv.Handler().ServeHTTP(w, r)
	}))
	defer hubHTTP.Close()

	// 2. Start node-b's loopback mock Ollama/LM Studio backend + LAN ingress + reverse-tunnel relay listener.
	var nodeBBackendHits atomic.Int32
	nodeBBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nodeBBackendHits.Add(1)
		hub.WriteJSON(w, http.StatusOK, map[string]any{
			"id":    "resp-from-node-b",
			"usage": map[string]int{"prompt_tokens": 4, "completion_tokens": 6},
		})
	}))
	defer nodeBBackend.Close()

	nodeBEdge, err := NewNode(Config{
		NodeID:          "node-b",
		LANGroup:        "home-lan",
		HubURL:          hubHTTP.URL,
		LocalBackendURL: nodeBBackend.URL,
		Models:          []contracts.ModelInfo{{ID: "qwen2.5", HotLoaded: true}},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-b: %v", err)
	}

	// Separate listeners simulate LAN direct endpoint vs SSH reverse-tunnel relay endpoint on VPS.
	nodeBLAN := httptest.NewServer(nodeBEdge.IngressHandler())
	nodeBRelay := httptest.NewServer(nodeBEdge.IngressHandler())
	defer nodeBRelay.Close()

	// Update advertised endpoints and heartbeat node-b to hub.
	nodeBEdge.cfg.LANEndpoint = nodeBLAN.URL
	nodeBEdge.cfg.RelayEndpoint = nodeBRelay.URL
	if err := nodeBEdge.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-b sync: %v", err)
	}

	// 3. Start node-a (same LAN group) pointed at VPS hub.
	nodeAEdge, err := NewNode(Config{
		NodeID:           "node-a",
		LANGroup:         "home-lan",
		HubURL:           hubHTTP.URL,
		ConnectTimeoutMs: 500,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {
				Nodes: []hub.PoolTarget{{NodeID: "node-b", Model: "qwen2.5"}},
			},
		},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-a: %v", err)
	}
	if err := nodeAEdge.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-a sync: %v", err)
	}
	nodeARouter := httptest.NewServer(nodeAEdge.RouterHandler())
	defer nodeARouter.Close()

	// Phase A: Same-LAN direct calls (both pinned node-b/qwen2.5 and pool/local-fast) must bypass VPS relay completely.
	for _, model := range []string{"node-b/qwen2.5", "pool/local-fast"} {
		resp, err := http.Post(nodeARouter.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}]}`, model)))
		if err != nil {
			t.Fatalf("same-LAN request %s: %v", model, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "resp-from-node-b") {
			t.Fatalf("same-LAN %s failed: status=%d body=%s", model, resp.StatusCode, string(body))
		}
		if got := resp.Header.Get("X-Transport"); got != string(contracts.TransportLAN) {
			t.Fatalf("expected X-Transport=lan for %s, got %q", model, got)
		}
	}
	if vpsRelayHits.Load() != 0 {
		t.Fatalf("expected VPS relay hits == 0 on same-LAN calls, got %d", vpsRelayHits.Load())
	}
	if nodeBBackendHits.Load() != 2 {
		t.Fatalf("expected 2 direct backend hits on node-b, got %d", nodeBBackendHits.Load())
	}

	// Phase B: Kill LAN server -> edge must seamlessly fall back through VPS relay!
	nodeBLAN.Close()

	for i, model := range []string{"node-b/qwen2.5", "pool/local-fast"} {
		resp, err := http.Post(nodeARouter.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping-fallback"}]}`, model)))
		if err != nil {
			t.Fatalf("fallback request %s: %v", model, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "resp-from-node-b") {
			t.Fatalf("relay fallback %s failed: status=%d body=%s", model, resp.StatusCode, string(body))
		}
		if got := resp.Header.Get("X-Transport"); got != string(contracts.TransportRelay) {
			t.Fatalf("expected X-Transport=relay after LAN drop for %s, got %q", model, got)
		}
		if vpsRelayHits.Load() != int32(i+1) {
			t.Fatalf("expected VPS relay hits=%d, got %d", i+1, vpsRelayHits.Load())
		}
	}
}

func TestCachedDirectorySurvivesVPSHubDownForSameLAN(t *testing.T) {
	const clusterToken = "test-cluster-token-cache"
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	cacheFile := filepath.Join(t.TempDir(), "directory-cache.json")

	hubSrv, err := hub.NewServer(hub.Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
	}, hub.ResolvedSecrets{ClusterToken: clusterToken, ClientToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new hub: %v", err)
	}
	hubHTTP := httptest.NewServer(hubSrv.Handler())

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served": "lan-cached-ok"})
	}))
	defer backend.Close()

	nodeB, err := NewNode(Config{
		NodeID:          "node-b",
		LANGroup:        "studio-lan",
		HubURL:          hubHTTP.URL,
		LocalBackendURL: backend.URL,
		Models:          []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-b: %v", err)
	}
	nodeBLAN := httptest.NewServer(nodeB.IngressHandler())
	defer nodeBLAN.Close()
	nodeB.cfg.LANEndpoint = nodeBLAN.URL
	if err := nodeB.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-b sync: %v", err)
	}

	nodeACfg := Config{
		NodeID:            "node-a",
		LANGroup:          "studio-lan",
		HubURL:            hubHTTP.URL,
		CacheFile:         cacheFile,
		CacheGraceSeconds: 300,
		ConnectTimeoutMs:  500,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {Nodes: []hub.PoolTarget{{NodeID: "node-b", Model: "qwen"}}},
		},
	}
	nodeA, err := NewNode(nodeACfg, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-a: %v", err)
	}
	if err := nodeA.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-a initial sync: %v", err)
	}

	// Shut down VPS hub completely!
	hubHTTP.Close()

	// Next sync attempt fails, but must NOT wipe cached directory.
	if err := nodeA.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected SyncOnce error when hub is down")
	}
	if nodeA.Cache().HubReachable() {
		t.Fatal("expected HubReachable=false after hub went down")
	}

	nodeARouter := httptest.NewServer(nodeA.RouterHandler())
	defer nodeARouter.Close()

	// Same-LAN calls continue working via cached directory even with VPS hub dead.
	for _, model := range []string{"node-b/qwen", "pool/local-fast"} {
		resp, err := http.Post(nodeARouter.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[]}`, model)))
		if err != nil {
			t.Fatalf("cached same-LAN call %s while hub down: %v", model, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "lan-cached-ok") {
			t.Fatalf("expected 200 via cached LAN directory for %s, got status=%d body=%s", model, resp.StatusCode, string(body))
		}
	}

	// Even a restarted node-a reading the persisted CacheFile works while hub is down.
	restartedA, err := NewNode(nodeACfg, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("restart node-a: %v", err)
	}
	restartedRouter := httptest.NewServer(restartedA.RouterHandler())
	defer restartedRouter.Close()

	resp, err := http.Post(restartedRouter.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	if err != nil {
		t.Fatalf("restarted cached LAN call: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from persisted cache file while hub down, got %d", resp.StatusCode)
	}
}

func TestGamingGuardBusy503FailsOverImmediatelyWithoutQueuing(t *testing.T) {
	const clusterToken = "test-cluster-token-guard"
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	hubSrv, err := hub.NewServer(hub.Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
	}, hub.ResolvedSecrets{ClusterToken: clusterToken, ClientToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new hub: %v", err)
	}
	var vpsRelayHits atomic.Int32
	hubHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			vpsRelayHits.Add(1)
		}
		hubSrv.Handler().ServeHTTP(w, r)
	}))
	defer hubHTTP.Close()

	// node-pc uses ProcessGuard (starts ready, then game launches!).
	var gameRunning atomic.Bool
	pcGuard := guards.NewProcessGuard(
		[]string{"Cyberpunk2077.exe"},
		guards.WithProcessLister(func(context.Context) ([]string, error) {
			if gameRunning.Load() {
				return []string{"explorer.exe", "Cyberpunk2077.exe"}, nil
			}
			return []string{"explorer.exe"}, nil
		}),
	)

	var pcBackendHits atomic.Int32
	pcBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pcBackendHits.Add(1)
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served_by": "node-pc"})
	}))
	defer pcBackend.Close()

	macBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served_by": "node-mac"})
	}))
	defer macBackend.Close()

	nodePC, err := NewNode(Config{
		NodeID:          "node-pc",
		LANGroup:        "home-lan",
		HubURL:          hubHTTP.URL,
		LocalBackendURL: pcBackend.URL,
		Models:          []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog, WithGuard(pcGuard))
	if err != nil {
		t.Fatalf("new node-pc: %v", err)
	}
	nodePCLAN := httptest.NewServer(nodePC.IngressHandler())
	defer nodePCLAN.Close()
	nodePC.cfg.LANEndpoint = nodePCLAN.URL

	nodeMac, err := NewNode(Config{
		NodeID:          "node-mac",
		LANGroup:        "home-lan",
		HubURL:          hubHTTP.URL,
		LocalBackendURL: macBackend.URL,
		Models:          []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-mac: %v", err)
	}
	nodeMacLAN := httptest.NewServer(nodeMac.IngressHandler())
	defer nodeMacLAN.Close()
	nodeMac.cfg.LANEndpoint = nodeMacLAN.URL

	// Both heartbeat as ready first, caller syncs directory.
	if err := nodePC.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-pc sync: %v", err)
	}
	if err := nodeMac.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-mac sync: %v", err)
	}

	caller, err := NewNode(Config{
		NodeID:   "node-caller",
		LANGroup: "home-lan",
		HubURL:   hubHTTP.URL,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {
				Nodes: []hub.PoolTarget{
					{NodeID: "node-pc", Model: "qwen"},
					{NodeID: "node-mac", Model: "qwen"},
				},
			},
		},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new caller: %v", err)
	}
	if err := caller.SyncOnce(context.Background()); err != nil {
		t.Fatalf("caller sync: %v", err)
	}
	callerRouter := httptest.NewServer(caller.RouterHandler())
	defer callerRouter.Close()

	// Now launch the game on node-pc (before next heartbeat arrives!).
	gameRunning.Store(true)

	// Verify /guard/status requires auth and reports gaming_guard_active when authenticated.
	unauthResp, err := http.Get(nodePCLAN.URL + "/guard/status")
	if err != nil {
		t.Fatalf("unauth guard status: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauth /guard/status, got %d", unauthResp.StatusCode)
	}

	statusReq, _ := http.NewRequest(http.MethodGet, nodePCLAN.URL+"/guard/status", nil)
	statusReq.Header.Set("Authorization", "Bearer "+clusterToken)
	statusResp, err := http.DefaultClient.Do(statusReq)
	if err != nil {
		t.Fatalf("auth guard status: %v", err)
	}
	var guardSt contracts.GuardStatus
	_ = json.NewDecoder(statusResp.Body).Decode(&guardSt)
	statusResp.Body.Close()
	if guardSt.State != contracts.GuardBusy || guardSt.Reason != guards.DefaultGamingGuardReason {
		t.Fatalf("unexpected guard status: %+v", guardSt)
	}

	// Inference call to pool/local-fast hits node-pc -> 503 node_guard_busy -> fails over IMMEDIATELY to node-mac!
	start := time.Now()
	resp, err := http.Post(callerRouter.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("failover call: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "node-mac") {
		t.Fatalf("expected failover to node-mac, got status=%d body=%s", resp.StatusCode, string(body))
	}
	if resp.Header.Get("X-Served-Node") != "node-mac" || resp.Header.Get("X-Transport") != string(contracts.TransportLAN) {
		t.Fatalf("unexpected headers: served=%q transport=%q", resp.Header.Get("X-Served-Node"), resp.Header.Get("X-Transport"))
	}
	if pcBackendHits.Load() != 0 {
		t.Fatalf("node-pc raw backend must NEVER be called while gaming guard is active, got %d hits", pcBackendHits.Load())
	}
	if vpsRelayHits.Load() != 0 {
		t.Fatalf("busy 503 must fail over to next local node, not relay to same busy node via VPS (got %d relay hits)", vpsRelayHits.Load())
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected immediate failover without queuing, took %v", elapsed)
	}
}

func TestDecodedFileGuardZeroSkewRejectsFutureTimestamp(t *testing.T) {
	const token = "future-skew-test-token"
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	guardPath := filepath.Join(t.TempDir(), "guard.json")
	var backendHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backendHits.Add(1)
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served": true})
	}))
	defer backend.Close()
	configJSON := fmt.Sprintf(`{"node_id":"future-skew-node","local_backend_url":%q,"guard":{"type":"file","file_path":%q,"fail_closed_on_missing":true,"max_age_ms":15000,"max_future_skew_ms":0}}`, backend.URL, guardPath)
	cfg, err := DecodeConfig([]byte(configJSON))
	if err != nil {
		t.Fatal(err)
	}
	if err := guards.WriteFileGuardStateAt(guardPath, contracts.GuardReady, "", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(cfg, ResolvedSecrets{ClusterToken: token}, slog.New(slog.NewTextHandler(io.Discard, nil)), WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"synthetic","messages":[]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	recorder := httptest.NewRecorder()
	node.IngressHandler().ServeHTTP(recorder, req)
	var payload contracts.OpenAIErrorPayload
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if backendHits.Load() != 0 {
		t.Fatalf("backend hits = %d, want 0", backendHits.Load())
	}
	if recorder.Code != http.StatusServiceUnavailable || payload.Error.Code != "node_guard_busy" || payload.Error.Reason != "guard_file_stale" {
		t.Fatalf("inference = %d %s, want 503/node_guard_busy/guard_file_stale", recorder.Code, recorder.Body.String())
	}
}

func TestEdgePoolLocalNeverContactsCloudAndFileGuardToggle(t *testing.T) {
	const clusterToken = "test-cluster-token-local-inv"
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	var cloudHits atomic.Int32
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cloudHits.Add(1)
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served": "cloud-upstream"})
	}))
	defer cloudSrv.Close()

	hubSrv, err := hub.NewServer(hub.Config{
		ListenAddr:  "127.0.0.1:18080",
		RequireAuth: boolPtr(true),
		CloudProviders: map[string]hub.CloudProvider{
			"mockcloud": {BaseURL: cloudSrv.URL},
		},
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {
				Nodes: []hub.PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
			},
			"pool/hybrid-default": {
				Nodes:        []hub.PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
				CloudTargets: []hub.PoolTarget{{Provider: "mockcloud", Model: "gpt-cloud"}},
			},
		},
	}, hub.ResolvedSecrets{ClusterToken: clusterToken, ClientToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new hub: %v", err)
	}
	hubHTTP := httptest.NewServer(hubSrv.Handler())
	defer hubHTTP.Close()

	// FileGuard toggled to busy.
	guardFile := filepath.Join(t.TempDir(), "guard.json")
	if err := guards.WriteFileGuardState(guardFile, contracts.GuardBusy, guards.DefaultGamingGuardReason); err != nil {
		t.Fatalf("write file guard: %v", err)
	}

	pcBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.WriteJSON(w, http.StatusOK, map[string]any{"served": "pc"})
	}))
	defer pcBackend.Close()

	nodePC, err := NewNode(Config{
		NodeID:          "node-pc",
		LANGroup:        "home-lan",
		HubURL:          hubHTTP.URL,
		LocalBackendURL: pcBackend.URL,
		Models:          []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
		Guard:           GuardConfig{Type: "file", FilePath: guardFile},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new node-pc: %v", err)
	}
	nodePCLAN := httptest.NewServer(nodePC.IngressHandler())
	defer nodePCLAN.Close()
	nodePC.cfg.LANEndpoint = nodePCLAN.URL
	nodePC.cfg.RelayEndpoint = nodePCLAN.URL
	if err := nodePC.SyncOnce(context.Background()); err != nil {
		t.Fatalf("node-pc sync: %v", err)
	}

	caller, err := NewNode(Config{
		NodeID:   "node-caller",
		LANGroup: "home-lan",
		HubURL:   hubHTTP.URL,
		Pools: map[string]hub.PoolConfig{
			"pool/local-fast": {
				Nodes: []hub.PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
			},
			"pool/hybrid-default": {
				Nodes:        []hub.PoolTarget{{NodeID: "node-pc", Model: "qwen"}},
				CloudTargets: []hub.PoolTarget{{Provider: "mockcloud", Model: "gpt-cloud"}},
			},
		},
	}, ResolvedSecrets{ClusterToken: clusterToken}, discardLog)
	if err != nil {
		t.Fatalf("new caller: %v", err)
	}
	if err := caller.SyncOnce(context.Background()); err != nil {
		t.Fatalf("caller sync: %v", err)
	}
	callerRouter := httptest.NewServer(caller.RouterHandler())
	defer callerRouter.Close()

	// pool/local-fast must return 503 and NEVER hit cloud.
	resp, err := http.Post(callerRouter.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"pool/local-fast","messages":[]}`))
	if err != nil {
		t.Fatalf("edge local pool call: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for pool/local-fast when local busy, got %d", resp.StatusCode)
	}
	if cloudHits.Load() != 0 {
		t.Fatalf("HARD INVARIANT VIOLATION: edge pool/local-* contacted cloud (%d hits)", cloudHits.Load())
	}

	// pool/hybrid-default explicitly opts into cloud fallback via hub.
	resp, err = http.Post(callerRouter.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"pool/hybrid-default","messages":[]}`))
	if err != nil {
		t.Fatalf("edge hybrid pool call: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || cloudHits.Load() != 1 {
		t.Fatalf("expected 200 and 1 cloud hit for pool/hybrid-default, got status=%d hits=%d", resp.StatusCode, cloudHits.Load())
	}
}

func TestEdgeSSEStreamingConcurrencyAndLogRedaction(t *testing.T) {
	const clusterToken = "edge-super-secret-token-999"
	var logBuf bytes.Buffer
	logger := logging.NewJSONLogger(&logBuf, slog.LevelInfo, clusterToken)

	allowSecondChunk := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
		flusher.Flush()
		<-allowSecondChunk
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk2\"}}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer backend.Close()

	node, err := NewNode(Config{
		NodeID:          "node-stream",
		LANGroup:        "home-lan",
		LocalBackendURL: backend.URL,
		MaxInflight:     1,
		Models:          []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
	}, ResolvedSecrets{ClusterToken: clusterToken}, logger)
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	ingressSrv := httptest.NewServer(node.IngressHandler())
	defer ingressSrv.Close()

	// Seed node into cache directly for same-LAN test.
	node.Cache().UpdateFromHub([]contracts.NodeRecord{{
		NodeID:      "node-stream",
		LANGroup:    "home-lan",
		LANEndpoint: ingressSrv.URL,
		GuardState:  contracts.GuardReady,
		MaxInflight: 1,
		Models:      []contracts.ModelInfo{{ID: "qwen", HotLoaded: true}},
		LastSeenAt:  time.Now().UTC(),
		TTLSeconds:  30,
	}}, time.Now().UTC())

	routerSrv := httptest.NewServer(node.RouterHandler())
	defer routerSrv.Close()

	// Start streaming request 1 and verify chunk1 arrives immediately while stream is still open.
	promptSecret := "TOP_SECRET_EDGE_PROMPT_777"
	reqBody := fmt.Sprintf(`{"model":"node-stream/qwen","stream":true,"messages":[{"role":"user","content":%q}]}`, promptSecret)
	resp, err := http.Post(routerSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("stream req 1: %v", err)
	}
	reader := bufio.NewReader(resp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line1, "chunk1") {
		t.Fatalf("expected immediate chunk1, got %q err=%v", line1, err)
	}

	// While request 1 holds the single inflight slot, request 2 to ingress must get 503 node_concurrency_full.
	req2, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"qwen","messages":[]}`))
	req2.Header.Set("Authorization", "Bearer "+clusterToken)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("concurrent ingress req 2: %v", err)
	}
	var errPayload contracts.OpenAIErrorPayload
	_ = json.NewDecoder(resp2.Body).Decode(&errPayload)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable || errPayload.Error.Code != "node_concurrency_full" {
		t.Fatalf("expected 503 node_concurrency_full, got status=%d payload=%+v", resp2.StatusCode, errPayload)
	}

	// Finish stream 1.
	close(allowSecondChunk)
	rest, _ := io.ReadAll(reader)
	resp.Body.Close()
	if !strings.Contains(string(rest), "chunk2") || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("expected chunk2 and [DONE], got %s", string(rest))
	}

	// Verify log redaction: no cluster token or prompt body in logs.
	logs := logBuf.String()
	if !strings.Contains(logs, `"inference_audit"`) {
		t.Fatalf("expected inference_audit log entry, got %s", logs)
	}
	if strings.Contains(logs, clusterToken) || strings.Contains(logs, promptSecret) {
		t.Fatalf("secret or prompt leaked into edge logs: %s", logs)
	}
}
