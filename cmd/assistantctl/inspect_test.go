package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestInspectionCompanion(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	epoch := ledger.LedgerEpoch()
	snapshot, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch,
		CommandID: "compile-1", CompiledByModel: "fixture",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.PublishSnapshotDigest(ctx, "owner"); err != nil {
		t.Fatal(err)
	}
	const id = "turn-1"
	_, err = ledger.RecordManifest(ctx, contracts.TurnContextManifest{
		OwnerID: "owner", DeviceID: "caller", LedgerEpoch: epoch, TurnID: id,
		RequestID: "request-1", ModelRoute: "local-fast", Purpose: "assist",
		SnapshotVersion: snapshot.SnapshotVersion, LoadedAspects: []contracts.AspectID{contracts.AspectCore},
	})
	if err != nil {
		t.Fatal(err)
	}
	const fixture = "synthetic" + "-companion"
	core := assistant.NewServerWithLedger(assistant.NewMemoryStore(), ledger, fixture, nil)
	query := make(chan [2]string, 2)
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Query().Get("owner_id") != "owner" || r.URL.Query().Get("device_id") != "caller" {
			t.Errorf("unexpected B request: %s %s", r.Method, r.URL)
		}
		if r.URL.Path == "/v1/snapshot" {
			query <- [2]string{r.URL.Query().Get("aspect"), r.URL.Query().Get("task_tags")}
		}
		core.ServeHTTP(w, r)
	}))
	t.Cleanup(b.Close)

	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}
	daemon := companion.NewDaemon(cfg, store, companion.NewClient(b.URL, fixture, time.Second))
	local, hits := inspectionServer(t, companion.NewServer(daemon))
	for _, filters := range [][]string{nil, {"--role", "work", "--task-tags", "ops & QA,x+y"}} {
		args := append([]string{"snapshot", "get", "--companion-url", local}, filters...)
		got := companionJSON[contracts.UserSnapshot](t, args...)
		if got.OwnerID != "owner" || got.SnapshotVersion != snapshot.SnapshotVersion {
			t.Fatalf("snapshot = %+v", got)
		}
		want := [2]string{}
		if len(filters) != 0 {
			want = [2]string{filters[1], filters[3]}
		}
		select {
		case got := <-query:
			if got != want {
				t.Fatalf("B query = %q, want %q", got, want)
			}
		default:
			t.Fatal("snapshot query did not reach B")
		}
	}
	digests := companionJSON[contracts.DigestList](t, "snapshot", "digests", "--companion-url", local)
	if len(digests.Digests) != 1 || digests.Digests[0].ToVersion != snapshot.SnapshotVersion {
		t.Fatalf("digests = %+v", digests)
	}
	traceArgs := []string{"trace", "get", "--companion-url", local}
	trace := companionJSON[contracts.TurnContextTraceResponse](t, append(traceArgs, id)...)
	if trace.TurnID != id || trace.RequestID != "request-1" {
		t.Fatalf("trace = %+v", trace)
	}

	before := hits.Load()
	for _, invalid := range []string{"", " ", "..", "../x", "a..b", "a/b", "a?b", "a%b", "a#b", "a\nb", strings.Repeat("a", 129)} {
		companionFailure(t, "valid turn ID", append(traceArgs, invalid)...)
	}
	companionFailure(t, "invalid --role", "snapshot", "get", "--companion-url", local, "--role", "bad role")
	companionFailure(t, "invalid --task-tags", "snapshot", "get", "--companion-url", local, "--task-tags", "tag,,other")
	if hits.Load() != before {
		t.Fatal("invalid input reached Companion")
	}
	b.Close()
	companionFailure(t, "503 Service Unavailable", append(traceArgs, id)...)
}

func TestInspectionHub(t *testing.T) {
	const fixture = "synthetic" + "-client"
	server, err := hub.NewServer(hub.Config{ListenAddr: "127.0.0.1:14100"}, hub.ResolvedSecrets{
		ClientToken: fixture,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = server.Registry().UpsertHeartbeat(contracts.NodeRecord{
		NodeID: "test-node", Models: []contracts.ModelInfo{{ID: "test-model", HotLoaded: true, Capabilities: []string{"chat", "tools"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	local, hits := inspectionServer(t, server.Handler())
	args := []string{"hub", "status", "--hub-url", local}
	check := func() {
		t.Helper()
		got := companionJSON[struct {
			Nodes  []contracts.NodeRecord `json:"nodes"`
			Models []hub.OpenAIModelObject `json:"models"`
		}](t, args...)
		if len(got.Nodes) != 1 || got.Nodes[0].NodeID != "test-node" ||
			len(got.Models) != 1 || got.Models[0].ID != "test-node/test-model" {
			t.Fatalf("hub status = %+v", got)
		}
	}

	t.Setenv("HUB_CLIENT_TOKEN_FILE", "")
	t.Setenv("HUB_CLIENT_TOKEN", fixture)
	check()
	t.Setenv("HUB_CLIENT_TOKEN", "incorrect-fixture")
	t.Setenv("HUB_CLIENT_TOKEN_FILE", inspectionTokenFile(t, fixture))
	check()
	t.Setenv("HUB_CLIENT_TOKEN_FILE", filepath.Join(t.TempDir(), "missing"))
	before := hits.Load()
	companionFailure(t, "could not read Bearer token file", args...)
	if hits.Load() != before {
		t.Fatal("unreadable token file triggered HTTP")
	}
	t.Setenv("HUB_CLIENT_TOKEN_FILE", "")
	checkInspectionUnauthorized(t, "incorrect-fixture", args)
}

func TestInspectionGuard(t *testing.T) {
	const fixture = "synthetic" + "-cluster"
	file := filepath.Join(t.TempDir(), "guard.json")
	now := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	failClosed, maxAge := true, 1000
	node, err := edge.NewNode(edge.Config{
		NodeID: "test-node", IngressListenAddr: "127.0.0.1:14200", LocalBackendURL: "http://127.0.0.1:11434",
		Guard: edge.GuardConfig{Type: "file", FilePath: file, FailClosedOnMissing: &failClosed, MaxAgeMs: &maxAge},
	}, edge.ResolvedSecrets{ClusterToken: fixture}, slog.New(slog.NewTextHandler(io.Discard, nil)), edge.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	local, hits := inspectionServer(t, node.IngressHandler())
	args := []string{"guard", "status", "--edge-url", local, "--token-env", "TEST_EDGE_AUTH"}
	check := func(state contracts.GuardState, reason string) {
		t.Helper()
		got := companionJSON[contracts.GuardStatus](t, args...)
		if got.State != state || got.Reason != reason {
			t.Fatalf("guard status = %+v, want %s / %s", got, state, reason)
		}
	}
	write := func(state contracts.GuardState, reason string, stamp time.Time) {
		t.Helper()
		if err := guards.WriteFileGuardStateAt(file, state, reason, stamp); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("TEST_EDGE_AUTH_FILE", "")
	t.Setenv("TEST_EDGE_AUTH", fixture)
	check(contracts.GuardOffline, "guard_file_missing")
	write(contracts.GuardReady, "", now)
	check(contracts.GuardReady, "")
	t.Setenv("TEST_EDGE_AUTH", "incorrect-fixture")
	t.Setenv("TEST_EDGE_AUTH_FILE", inspectionTokenFile(t, fixture))
	write(contracts.GuardBusy, "operator busy", now)
	check(contracts.GuardBusy, "operator busy")
	write(contracts.GuardReady, "", now.Add(-time.Minute))
	check(contracts.GuardOffline, "guard_file_stale")
	t.Setenv("TEST_EDGE_AUTH_FILE", filepath.Join(t.TempDir(), "missing"))
	before := hits.Load()
	companionFailure(t, "could not read Bearer token file", args...)
	if hits.Load() != before {
		t.Fatal("unreadable token file triggered HTTP")
	}
	t.Setenv("TEST_EDGE_AUTH_FILE", "")
	checkInspectionUnauthorized(t, "incorrect-fixture", args)
}

func inspectionServer(t *testing.T, handler http.Handler) (string, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL, &hits
}

func inspectionTokenFile(t *testing.T, fixture string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(file, []byte(fixture+"\r\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func checkInspectionUnauthorized(t *testing.T, fixture string, args []string) {
	t.Helper()
	code, stdout, stderr := companionCLI(args...)
	if code == 0 || stdout != "" || !strings.Contains(stderr, "401 Unauthorized") ||
		strings.Contains(stderr, fixture) || strings.Contains(stderr, "Authorization:") || strings.Contains(stderr, "Bearer ") {
		t.Fatalf("unauthorized response was not safely reported (exit=%d)", code)
	}
}

func TestInspectionSuppressesProxiedAuthorizationEcho(t *testing.T) {
	const token = "synthetic" + "-device-token"
	var upstreamHits atomic.Int32
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		authorization := r.Header.Get("Authorization")
		if authorization != "Bearer "+token {
			t.Error("Companion did not authenticate to B with the fixture token")
		}
		http.Error(w, "Authorization: "+authorization, http.StatusUnauthorized)
	}))
	t.Cleanup(b.Close)

	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}
	daemon := companion.NewDaemon(cfg, store, companion.NewClient(b.URL, token, time.Second))
	local, _ := inspectionServer(t, companion.NewServer(daemon))
	for _, args := range [][]string{
		{"snapshot", "get", "--companion-url", local},
		{"snapshot", "digests", "--companion-url", local},
		{"trace", "get", "--companion-url", local, "turn-1"},
	} {
		checkInspectionUnauthorized(t, token, args)
	}
	if got := upstreamHits.Load(); got != 3 {
		t.Fatalf("B received %d requests, want 3", got)
	}
}

func TestInspectionRejectsInvalidTokenEnvBeforeHTTP(t *testing.T) {
	local, hits := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	for _, args := range [][]string{
		{"hub", "status", "--hub-url", local},
		{"guard", "status", "--edge-url", local},
	} {
		for _, name := range []string{"", " HUB_CLIENT_TOKEN", "HUB_CLUSTER_TOKEN ", "1TOKEN", "BAD=NAME", "BAD-NAME", "BAD.NAME", "BAD\x00NAME"} {
			companionFailure(t, "--token-env requires an environment variable name", append(args, "--token-env", name)...)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("invalid --token-env triggered %d HTTP requests", got)
	}
}

func TestInspectionResponseValidation(t *testing.T) {
	t.Setenv("HUB_CLIENT_TOKEN", "")
	t.Setenv("HUB_CLIENT_TOKEN_FILE", "")
	t.Setenv("HUB_CLUSTER_TOKEN", "")
	t.Setenv("HUB_CLUSTER_TOKEN_FILE", "")
	for _, tc := range []struct {
		command, subcommand, urlFlag, id, body string
	}{
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"parent_version":-1,"base_revision":0,"slots":[]}`},
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"parent_version":0,"base_revision":-1,"slots":[]}`},
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"base_revision":0,"slots":[{"slot_id":"s","key":"k","aspect":"core","sources":[null]}]}`},
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"base_revision":0,"slots":[{"slot_id":"s","key":"k","aspect":"core","sources":[{"memory_id":"m","SERVER_REVISION":1}]}]}`},
		{"snapshot", "digests", "--companion-url", "", `{"digests":[{"digest_id":"d","ledger_epoch":"epoch","from_version":5,"to_version":-1,"changes":[]}]}`},
		{"snapshot", "digests", "--companion-url", "", `{"digests":[{"digest_id":"d","ledger_epoch":"epoch","from_version":5,"to_version":4,"changes":[]}]}`},
		{"snapshot", "digests", "--companion-url", "", `{"digests":[{"digest_id":"d","ledger_epoch":"epoch","from_version":0,"to_version":1,"changes":[{"slot_id":"s","change":"updated","source_memory_ids":[null]}]}]}`},
		{"guard", "status", "--edge-url", "", `{"STATE":"ready","CHECKED_AT":"2026-11-24T15:00:00Z"}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"[forgotten]","material":{"material_id":"m","kind":"slot"}}],"best_effort_attribution":[]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"[forgotten]","material":{"text":"secret"},"material":null}],"best_effort_attribution":[]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"[superseded]","material":{"material_id":"m","kind":"slot"}}],"best_effort_attribution":[]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"supplied","material":{"material_id":"m","kind":"slot"}},{"material_id":"hidden","kind":"slot","display":"[forgotten]"}],"best_effort_attribution":[{"passage":"p","material_ids":[null]}]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"supplied","material":{"material_id":"m","kind":"slot"}},{"material_id":"hidden","kind":"slot","display":"[forgotten]"}],"best_effort_attribution":[{"passage":"p","material_ids":[""]}]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"supplied","material":{"material_id":"m","kind":"slot"}},{"material_id":"hidden","kind":"slot","display":"[forgotten]"}],"best_effort_attribution":[{"passage":"p","material_ids":["unknown"]}]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[{"material_id":"m","kind":"slot","display":"supplied","material":{"material_id":"m","kind":"slot"}},{"material_id":"hidden","kind":"slot","display":"[forgotten]"}],"best_effort_attribution":[{"passage":"p","material_ids":["hidden"]}]}`},
		{"hub", "status", "--hub-url", "", `{"nodes":[{"node_id":"node","guard_state":"ready","max_inflight":1,"active_inflight":0,"models":[{"id":"model","hot_loaded":false,"capabilities":[null,""]}],"last_seen_at":"2026-11-24T15:00:00Z","ttl_seconds":30}]}`},
		{"hub", "status", "--hub-url", "", `{"nodes":[{"node_id":"node","guard_state":"ready","max_inflight":1,"active_inflight":0,"models":[{"id":"model","hot_loaded":false,"capabilities":["chat","chat"]}],"last_seen_at":"2026-11-24T15:00:00Z","ttl_seconds":30}]}`},
		{"hub", "status", "--hub-url", "", `{"nodes":[{"node_id":"node","guard_state":"ready","max_inflight":1,"active_inflight":0,"models":[{"id":"model","hot_loaded":false,"capabilities":null}],"last_seen_at":"2026-11-24T15:00:00Z","ttl_seconds":30}]}`},
		{"hub", "status", "--hub-url", "", `{"nodes":[{"node_id":"node","guard_state":"ready","max_inflight":1,"active_inflight":0,"models":[{"id":"model","hot_loaded":false,"capabilities":"chat"}],"last_seen_at":"2026-11-24T15:00:00Z","ttl_seconds":30}]}`},
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":null,"base_revision":0,"slots":[]}`},
		{"snapshot", "get", "--companion-url", "", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"base_revision":0,"slots":[null]}`},
		{"snapshot", "digests", "--companion-url", "", `{"digests":null}`},
		{"snapshot", "digests", "--companion-url", "", `{"digests":[{}]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-2","request_id":"r","ledger_epoch":"e","model_route":"local","purpose":"assist","snapshot_version":0,"loaded_aspects":[],"supplied_context":[],"best_effort_attribution":[]}`},
		{"trace", "get", "--companion-url", "turn-1", `{"turn_id":"turn-1"}`},
		{"hub", "status", "--hub-url", "", `{"nodes":[null]}`},
		{"guard", "status", "--edge-url", "", `{"state":"unknown","checked_at":"2026-11-24T15:00:00Z"}`},
		{"guard", "status", "--edge-url", "", `{"state":42}`},
	} {
		t.Run(tc.command+"_"+tc.subcommand+"/"+tc.body, func(t *testing.T) {
			for _, body := range []string{tc.body, `{"broken":`, "null", "[]", "{}"} {
				local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v1/models" {
						_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
						return
					}
					_, _ = io.WriteString(w, body)
				}))
				args := []string{tc.command, tc.subcommand, tc.urlFlag, local}
				if tc.id != "" {
					args = append(args, tc.id)
				}
				companionFailure(t, "unexpected JSON for "+tc.command+" "+tc.subcommand, args...)
			}
		})
	}
	for _, body := range []string{
		`{"object":"list","DATA":[]}`,
		`{"object":"list","data":[{}]}`,
		`{"object":"list","data":[{"ID":"model","object":"model","owned_by":"pool"}]}`,
	} {
		t.Run(body, func(t *testing.T) {
			local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					_, _ = io.WriteString(w, body)
					return
				}
				_, _ = io.WriteString(w, `{"nodes":[]}`)
			}))
			companionFailure(t, "unexpected JSON for /v1/models", "hub", "status", "--hub-url", local)
		})
	}
}

func TestInspectionTransportAndUsage(t *testing.T) {
	t.Setenv("HUB_CLIENT_TOKEN", "")
	t.Setenv("HUB_CLIENT_TOKEN_FILE", "")
	t.Setenv("HUB_CLUSTER_TOKEN", "")
	t.Setenv("HUB_CLUSTER_TOKEN_FILE", "")
	target, targetHits := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	redirect, redirectHits := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target, http.StatusFound)
	}))
	for _, tc := range []struct {
		command, subcommand, flag, id string
	}{
		{"snapshot", "get", "--companion-url", ""},
		{"snapshot", "digests", "--companion-url", ""},
		{"trace", "get", "--companion-url", "turn-1"},
		{"hub", "status", "--hub-url", ""},
		{"guard", "status", "--edge-url", ""},
	} {
		args := func(base string, flags ...string) []string {
			out := append([]string{tc.command, tc.subcommand, tc.flag, base}, flags...)
			if tc.id != "" {
				out = append(out, tc.id)
			}
			return out
		}
		for _, test := range []struct{ value, error string }{
			{"http://example.invalid", "loopback host"},
			{strings.Replace(target, "://", "://user@", 1), "without credentials"},
			{target + "?", "without credentials"},
			{target + "#", "without credentials"},
			{target + "/other", "without credentials"},
		} {
			companionFailure(t, test.error, args(test.value)...)
		}
		companionFailure(t, "invalid flags", args(target, "--token=raw-fixture")...)
		code, stdout, stderr := companionCLI(append(args(target), "extra")...)
		if code == 0 || stdout != "" || stderr == "" {
			t.Fatalf("unexpected positional argument accepted for %s %s", tc.command, tc.subcommand)
		}
		companionFailure(t, "302 Found", args(redirect)...)
	}
	if targetHits.Load() != 0 || redirectHits.Load() != 5 {
		t.Fatalf("target hits=%d, redirect hits=%d", targetHits.Load(), redirectHits.Load())
	}
	for _, help := range []string{"help", "--help"} {
		code, stdout, stderr := companionCLI(help)
		if code != 0 || !strings.Contains(stdout, "snapshot digests") || stderr != "" {
			t.Fatalf("help %q: exit=%d stdout=%q stderr=%q", help, code, stdout, stderr)
		}
	}
}

func TestInspectionPreservesJSONAndSuppressesCredentialEcho(t *testing.T) {
	const body = `{"state":"ready","checked_at":"2026-11-24T15:00:00Z","extension":9007199254740993}`
	local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	const fixture = "synthetic" + "-echo"
	t.Setenv("HUB_CLUSTER_TOKEN_FILE", "")
	t.Setenv("HUB_CLUSTER_TOKEN", fixture)
	code, stdout, stderr := companionCLI("guard", "status", "--edge-url", local)
	if code != 0 || stdout != body || stderr != "" || !json.Valid([]byte(stdout)) {
		t.Fatalf("guard JSON was changed: %d %q %q", code, stdout, stderr)
	}
	echo, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, r.Header.Get("Authorization"), http.StatusUnauthorized)
	}))
	checkInspectionUnauthorized(t, fixture, []string{"guard", "status", "--edge-url", echo})
}

func TestInspectionResponseLimit(t *testing.T) {
	local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat(" ", (2<<20)+1))
	}))
	companionFailure(t, "exceeds 2097152 bytes", "snapshot", "digests", "--companion-url", local)
}
