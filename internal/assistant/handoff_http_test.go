package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

type handoffHTTPReconciler struct{}

func (handoffHTTPReconciler) Available(context.Context, string) (bool, error) { return true, nil }
func (handoffHTTPReconciler) Lookup(context.Context, RunKey) (RunObservation, error) {
	return RunObservation{Found: true, WorkerID: "worker-a", Status: "succeeded"}, nil
}
func (handoffHTTPReconciler) Enqueue(context.Context, RunKey, string, contracts.HandoffOffer) (RunObservation, error) {
	return RunObservation{Found: true, WorkerID: "worker-a", Status: "running"}, nil
}

func handoffHTTPFixture(t *testing.T) (*Server, *MemoryLedger, map[string]DeviceIdentity, time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	ledger := NewMemoryLedger()
	ledger.SetRouteResolver(testRouteResolver())
	identities := map[string]DeviceIdentity{
		"user-token": {OwnerID: "owner", DeviceID: "user", Role: "user"},
		"worker-token": {OwnerID: "owner", DeviceID: "worker", Role: "worker"},
		"dispatcher-token": {OwnerID: "owner", DeviceID: "dispatcher", Role: "dispatcher"},
		"verifier-token": {OwnerID: "owner", DeviceID: "verifier", Role: "verifier"},
		"scheduler-token": {OwnerID: "owner", DeviceID: "scheduler", Role: "scheduler"},
		"service-token": {OwnerID: "owner", DeviceID: "service", Role: "service"},
	}
	server := NewServerWithOptions(NewMemoryStore(), ledger, "unbound", identities, nil)
	server.SetClock(func() time.Time { return now })
	server.SetHandoffReconciler(handoffHTTPReconciler{})
	return server, ledger, identities, now
}

func handoffHTTPRequest(t *testing.T, server http.Handler, method, path, token string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body == nil {
		reader = bytes.NewReader(nil)
	} else {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	res := httptest.NewRecorder()
	server.ServeHTTP(res, req)
	return res
}

func handoffHTTPJSON(t *testing.T, res *httptest.ResponseRecorder, out any) {
	t.Helper()
	if err := json.Unmarshal(res.Body.Bytes(), out); err != nil {
		t.Fatalf("decode response %q: %v", res.Body.String(), err)
	}
}

func TestHandoffHTTPRouteRoleMatrix(t *testing.T) {
	server, _, _, _ := handoffHTTPFixture(t)
	routes := []struct {
		method, path, role string
		body               any
	}{
		{http.MethodPost, "/v1/handoffs", "user", contracts.HandoffOffer{}},
		{http.MethodGet, "/v1/handoffs", "user", nil},
		{http.MethodGet, "/v1/handoffs/missing", "user", nil},
		{http.MethodPost, "/v1/handoffs/missing/dispatch", "dispatcher", nil},
		{http.MethodPost, "/v1/handoffs/missing/reconcile", "scheduler", nil},
		{http.MethodPost, "/v1/handoffs/missing/worker-claim", "worker", contracts.WorkerClaim{}},
		{http.MethodPost, "/v1/handoffs/missing/verification", "verifier", contracts.Verification{}},
		{http.MethodPost, "/v1/handoffs/missing/cancel", "user", nil},
		{http.MethodPost, "/v1/routines", "user", contracts.RoutineDefinition{}},
		{http.MethodPut, "/v1/routines/missing", "user", contracts.RoutineDefinition{}},
		{http.MethodGet, "/v1/routines", "user", nil},
		{http.MethodGet, "/v1/routines/missing", "user", nil},
		{http.MethodPost, "/v1/routines/missing/tick", "scheduler", nil},
	}
	roles := []string{"user", "worker", "dispatcher", "verifier", "scheduler"}
	for _, route := range routes {
		for _, role := range roles {
			t.Run(route.method+" "+route.path+"/"+role, func(t *testing.T) {
				token := role + "-token"
				headers := map[string]string{}
				if route.method == http.MethodPut {
					headers["If-Match"] = `"1"`
				}
				res := handoffHTTPRequest(t, server, route.method, route.path, token, route.body, headers)
				allowed := role == route.role || route.path == "/v1/handoffs/missing/dispatch" && role == "worker" ||
					route.path == "/v1/handoffs/missing/reconcile" && role == "worker" ||
					route.path == "/v1/handoffs/missing/reconcile" && role == "dispatcher" ||
					route.path == "/v1/handoffs/missing/worker-claim" && role == "dispatcher" ||
					route.path == "/v1/routines/missing/tick" && role == "dispatcher"
				if !allowed {
					if res.Code != http.StatusForbidden {
						t.Fatalf("forbidden role status=%d want=%d body=%s", res.Code, http.StatusForbidden, res.Body.String())
					}
					if !strings.Contains(res.Body.String(), `"code":"forbidden"`) {
						t.Fatalf("forbidden code absent: %s", res.Body.String())
					}
					return
				}
				if res.Code == http.StatusUnauthorized || res.Code == http.StatusForbidden {
					t.Fatalf("allowed role status=%d body=%s", res.Code, res.Body.String())
				}
				want := 0
				switch {
				case route.method == http.MethodGet && (route.path == "/v1/handoffs" || route.path == "/v1/routines"):
					want = http.StatusOK
				case route.method == http.MethodPut && route.path == "/v1/routines/missing":
					want = http.StatusUnprocessableEntity
				case route.path == "/v1/handoffs/missing" || route.path == "/v1/routines/missing":
					want = http.StatusNotFound
				case route.method == http.MethodPost && (route.path == "/v1/handoffs" || route.path == "/v1/routines"):
					want = http.StatusUnprocessableEntity
				default:
					want = http.StatusNotFound
				}
				if res.Code != want {
					t.Fatalf("allowed role status=%d want=%d body=%s", res.Code, want, res.Body.String())
				}
			})
		}
		res := handoffHTTPRequest(t, server, route.method, route.path, "unbound", route.body, nil)
		if res.Code != http.StatusForbidden || !strings.Contains(res.Body.String(), `"code":"forbidden"`) {
			t.Fatalf("%s %s unbound: status=%d body=%s", route.method, route.path, res.Code, res.Body.String())
		}
	}
}

func TestHandoffHTTPServiceRoleCannotAccessDeviceOutbox(t *testing.T) {
	server, _, _, _ := handoffHTTPFixture(t)
	for _, request := range []struct{ method, path string }{
		{http.MethodGet, "/v1/devices/user/outbox"},
		{http.MethodPost, "/v1/devices/user/outbox/1/ack"},
	} {
		res := handoffHTTPRequest(t, server, request.method, request.path, "service-token", nil, nil)
		if res.Code != http.StatusForbidden {
			t.Fatalf("%s %s: status=%d body=%s", request.method, request.path, res.Code, res.Body.String())
		}
	}
}

func TestLegacyMemoryRoutesRequireUserRole(t *testing.T) {
	server, _, _, _ := handoffHTTPFixture(t)
	requests := []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/memory/mutations", contracts.MemoryMutationRequest{}},
		{http.MethodGet, "/v1/memory/claims/x", nil},
		{http.MethodGet, "/v1/memory/claims/x/revisions", nil},
		{http.MethodGet, "/v1/memory/sync", nil},
		{http.MethodGet, "/v1/memory/conflicts", nil},
		{http.MethodPost, "/v1/memory/retrieve", map[string]any{}},
		{http.MethodGet, "/v1/memory/audits", nil},
	}
	for _, request := range requests {
		for _, role := range []string{"worker", "dispatcher", "verifier", "scheduler"} {
			res := handoffHTTPRequest(t, server, request.method, request.path, role+"-token", request.body, nil)
			if res.Code != http.StatusForbidden || !strings.Contains(res.Body.String(), `"code":"forbidden"`) {
				t.Errorf("%s %s role=%s: status=%d body=%s", request.method, request.path, role, res.Code, res.Body.String())
			}
		}
	}
	for _, request := range requests {
		res := handoffHTTPRequest(t, server, request.method, request.path, "user-token", request.body, nil)
		if res.Code == http.StatusForbidden {
			t.Errorf("%s %s user was forbidden: %s", request.method, request.path, res.Body.String())
		}
	}
}

func TestHandoffHTTPLifecycle(t *testing.T) {
	server, ledger, identities, now := handoffHTTPFixture(t)
	offer := testHandoffOffer(now.Add(time.Hour))
	offer.ClientRequestID = "http-request"
	res := handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs", "user-token", offer, nil)
	if res.Code != http.StatusCreated {
		t.Fatalf("submit status=%d body=%s", res.Code, res.Body.String())
	}
	var handoff contracts.Handoff
	handoffHTTPJSON(t, res, &handoff)
	for _, replay := range []struct {
		body any
		want int
	}{
		{offer, http.StatusOK},
		{func() contracts.HandoffOffer { changed := offer; changed.TaskID = "changed"; return changed }(), http.StatusConflict},
	} {
		res = handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs", "user-token", replay.body, nil)
		if res.Code != replay.want {
			t.Fatalf("replay status=%d want=%d body=%s", res.Code, replay.want, res.Body.String())
		}
	}
	res = handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/dispatch", "dispatcher-token", nil, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("dispatch status=%d body=%s", res.Code, res.Body.String())
	}
	res = handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/reconcile", "dispatcher-token", nil, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("reconcile status=%d body=%s", res.Code, res.Body.String())
	}
	claim := contracts.WorkerClaim{DaguDAG: handoff.DaguDAG, DaguRunID: handoff.DaguRunID, WorkerID: "worker-a", OutputRefs: []contracts.ArtifactHashRef{}}
	res = handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/worker-claim", "worker-token", claim, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", res.Code, res.Body.String())
	}
	ref := contracts.ArtifactHashRef{URI: "artifact:result", SHA256: strings.Repeat("a", 64)}
	verification := contracts.Verification{Verdict: "verified", Checks: []contracts.CheckEvidence{
		{Check: "safe", Passed: true, Evidence: []contracts.ArtifactHashRef{ref}},
		{Check: "result", Passed: true, Evidence: []contracts.ArtifactHashRef{ref}},
	}}
	res = handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/verification", "verifier-token", verification, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("verification status=%d body=%s", res.Code, res.Body.String())
	}
	events, err := ledger.PullDeviceOutbox(context.Background(), "owner", identities["user-token"].DeviceID, 0, 20, false)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, event := range events {
		found = found || event.OriginKind == contracts.OutboxOriginHandoffResult
	}
	if !found {
		t.Fatal("handoff_result missing from device outbox")
	}
}

func TestHandoffHTTPCancelAcceptedAndDispatched(t *testing.T) {
	server, _, _, now := handoffHTTPFixture(t)
	offer := testHandoffOffer(now.Add(time.Hour))
	for _, state := range []struct {
		id   string
		want int
	}{
		{"accepted", http.StatusOK},
		{"dispatched", http.StatusConflict},
	} {
		t.Run(state.id, func(t *testing.T) {
			offer.ClientRequestID = state.id
			submitted := handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs", "user-token", offer, nil)
			var handoff contracts.Handoff
			handoffHTTPJSON(t, submitted, &handoff)
			if state.id == "dispatched" {
				dispatched := handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/dispatch", "dispatcher-token", nil, nil)
				if dispatched.Code != http.StatusOK {
					t.Fatalf("dispatch status=%d body=%s", dispatched.Code, dispatched.Body.String())
				}
			}
			res := handoffHTTPRequest(t, server, http.MethodPost, "/v1/handoffs/"+handoff.HandoffID+"/cancel", "user-token", nil, nil)
			if res.Code != state.want {
				t.Fatalf("cancel status=%d want=%d body=%s", res.Code, state.want, res.Body.String())
			}
		})
	}
}

func TestRoutineHTTPLifecycle(t *testing.T) {
	server, _, _, now := handoffHTTPFixture(t)
	server.SetClock(func() time.Time { return now })
	definition := testRoutineDefinition("12:01", "catch_up")
	created := handoffHTTPRequest(t, server, http.MethodPost, "/v1/routines", "user-token", definition, nil)
	if created.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", created.Code, created.Body.String())
	}
	var routine contracts.Routine
	handoffHTTPJSON(t, created, &routine)
	listed := handoffHTTPRequest(t, server, http.MethodGet, "/v1/routines", "user-token", nil, nil)
	if listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), routine.RoutineID) {
		t.Fatalf("list status=%d body=%s", listed.Code, listed.Body.String())
	}
	path := "/v1/routines/" + routine.RoutineID
	missing := handoffHTTPRequest(t, server, http.MethodPut, path, "user-token", definition, nil)
	if missing.Code != http.StatusPreconditionRequired {
		t.Fatalf("missing If-Match status=%d body=%s", missing.Code, missing.Body.String())
	}
	stale := handoffHTTPRequest(t, server, http.MethodPut, path, "user-token", definition, map[string]string{"If-Match": `"2"`})
	if stale.Code != http.StatusConflict {
		t.Fatalf("stale If-Match status=%d body=%s", stale.Code, stale.Body.String())
	}
	now = now.Add(2 * time.Second)
	valid := handoffHTTPRequest(t, server, http.MethodPut, path, "user-token", definition, map[string]string{"If-Match": `"1"`})
	if valid.Code != http.StatusOK {
		t.Fatalf("valid update status=%d body=%s", valid.Code, valid.Body.String())
	}
	tick := handoffHTTPRequest(t, server, http.MethodPost, "/v1/routines/"+routine.RoutineID+"/tick", "scheduler-token", nil, nil)
	if tick.Code != http.StatusOK {
		t.Fatalf("tick status=%d at %s body=%s", tick.Code, now, tick.Body.String())
	}
}

func TestHandoffHTTPStrictDecodeAndBodyLimit(t *testing.T) {
	server, _, _, _ := handoffHTTPFixture(t)
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"duplicate", `{"client_request_id":"a","client_request_id":"b"}`, http.StatusBadRequest},
		{"unknown", `{"client_request_id":"a","extra":true}`, http.StatusBadRequest},
		{"oversize", `{"x":"` + strings.Repeat("a", 262145) + `"}`, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/handoffs", strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer user-token")
			res := httptest.NewRecorder()
			server.ServeHTTP(res, req)
			if res.Code != tc.want {
				t.Fatalf("status=%d want=%d body=%s", res.Code, tc.want, res.Body.String())
			}
			if tc.want == http.StatusRequestEntityTooLarge && !strings.Contains(res.Body.String(), `"code":"body_too_large"`) {
				t.Fatalf("body_too_large code absent: %s", res.Body.String())
			}
		})
	}
}

func TestHandoffHTTPStrictDecoderRejectsTrailingAndNull(t *testing.T) {
	for _, body := range []string{`{"client_request_id":"x"} {}`, `{"client_request_id":null}`} {
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(body))
		res := httptest.NewRecorder()
		if decodeHandoffBody(res, req, &struct {
			ClientRequestID string `json:"client_request_id"`
		}{}) {
			t.Fatalf("accepted %s", body)
		}
		if res.Code != http.StatusBadRequest {
			t.Fatalf("status=%d", res.Code)
		}
	}
}

func TestDeviceTokenConfigRejectsRoutineIdentityAndAcceptsServiceRoles(t *testing.T) {
	cfg := Config{ListenAddr: "127.0.0.1:1", ModelHubURL: "http://localhost", LogLevel: "info", PollIntervalMS: 1, DispatchIntervalMS: 1, MaxOutboxAttempts: 1,
		DeviceTokens: []DeviceTokenConfig{{DeviceID: "@routine", OwnerID: "owner", TokenEnv: "TOKEN"}}}
	if cfg.Validate() == nil {
		t.Fatal("reserved identity accepted")
	}
	for _, role := range []string{"user", "worker", "dispatcher", "verifier", "scheduler"} {
		cfg.DeviceTokens = []DeviceTokenConfig{{DeviceID: "device", OwnerID: "owner", TokenEnv: "TOKEN", Role: role}}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("role %s rejected: %v", role, err)
		}
	}
}

func TestRouteProbeConfigValidation(t *testing.T) {
	base := Config{ListenAddr: "127.0.0.1:1", ModelHubURL: "http://localhost", LogLevel: "info", PollIntervalMS: 1, DispatchIntervalMS: 1, MaxOutboxAttempts: 1}
	for _, tc := range []struct {
		name string
		urls map[string]string
		envs map[string]string
		want bool
	}{
		{name: "valid probe", urls: map[string]string{"route": "https://probe.example/health"}},
		{name: "empty route", urls: map[string]string{" ": "http://probe.example/health"}, want: true},
		{name: "invalid scheme", urls: map[string]string{"route": "ftp://probe.example/health"}, want: true},
		{name: "empty URL", urls: map[string]string{"route": ""}, want: true},
		{name: "valid token env", envs: map[string]string{"route": "PROBE_TOKEN"}},
		{name: "empty token route", envs: map[string]string{" ": "PROBE_TOKEN"}, want: true},
		{name: "empty token env", envs: map[string]string{"route": " "}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.RouteProbeURLs = tc.urls
			cfg.RouteProbeTokenEnvs = tc.envs
			if err := cfg.Validate(); (err != nil) != tc.want {
				t.Fatalf("Validate error=%v wantError=%v", err, tc.want)
			}
		})
	}
}

func TestHandoffHTTPOwnerMismatchIsHidden(t *testing.T) {
	server, _, _, _ := handoffHTTPFixture(t)
	req := httptest.NewRequest(http.MethodGet, "/v1/handoffs/missing", nil)
	req.Header.Set("Authorization", "Bearer user-token")
	req = req.WithContext(context.WithValue(req.Context(), authIdentityKey{}, DeviceIdentity{OwnerID: "other", DeviceID: "other", Role: "user"}))
	res := httptest.NewRecorder()
	server.ServeHTTP(res, req)
	if res.Code != http.StatusNotFound {
		t.Fatalf("status=%d", res.Code)
	}
}
