package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestRoutineDaguCredentialIsolation(t *testing.T) {
	const env = "TEST_DAGU_ROUTINE_TOKEN"
	const viewer = "TEST_DAGU_VIEWER_TOKEN"
	t.Setenv(env, "env-fixture")
	t.Setenv(viewer, "viewer-fixture")
	t.Setenv(viewer+"_FILE", "")
	path := filepath.Join(t.TempDir(), "routine-token")
	if err := os.WriteFile(path, []byte("operator-fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(env+"_FILE", path)
	var calls atomic.Int32
	var expected atomic.Value
	expected.Store("Bearer operator-fixture")
	dagu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/probe" {
			if r.Header.Get("Authorization") != "" {
				t.Error("unexpected credential at worker probe")
			}
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/dags/health/enqueue" || r.Header.Get("Authorization") != expected.Load() {
			t.Error("wrong routine endpoint or authorization")
		}
		var payload struct {
			ID string `json:"dagRunId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"dag": "health", "dagRunId": payload.ID, "status": "queued"})
	}))
	defer dagu.Close()
	cfg := assistant.Config{
		DaguBaseURL: dagu.URL, DaguTokenEnv: viewer,
		Consumers:      assistant.ConsumerEndpoints{RoutineDaguTokenEnv: env},
		RouteProbeURLs: map[string]string{"worker-route": dagu.URL + "/probe"},
	}
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	ledger.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: map[string]assistant.RoutePolicy{
		"health": {DAG: "health", PrimaryWorker: "worker-a", PrimaryRoute: "worker-route", AllowedTools: []string{"read"}},
	}})
	api := assistant.NewServerWithOptions(store, ledger, "", nil, nil)
	owner := assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "user", Role: "user"}
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	routine, err := ledger.CreateRoutine(t.Context(), owner, contracts.RoutineDefinition{
		Schedule: "daily 10:00", Timezone: "UTC", OverlapPolicy: "queue", MissedRunPolicy: "catch_up",
		DeadlineSeconds: 300, WorkerUnavailablePolicy: "defer",
		HandoffTemplate: contracts.HandoffTemplate{
			ContractVersion: "1", DaguDAG: "health", AllowedTools: []string{"read"},
			AllowedDestinations: []string{}, AcceptanceChecks: []string{"safe", "result"},
		},
	}, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.SetPrivilege(t.Context(), "dagu", "routine:health", contracts.DomainOps, contracts.PrivilegeL3, "owner"); err != nil {
		t.Fatal(err)
	}
	wire := func() *assistant.RoutineScheduler {
		creds, redaction, err := resolveDaguCredentials(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Consumers.RoutineDaguTokenEnv != "" && !slices.Contains(redaction, "operator-fixture") {
			t.Fatal("routine token absent from redaction set")
		}
		if _, token := selectDaguStatusEndpoint(cfg, creds); token != "viewer-fixture" {
			t.Fatal("status and ops_logs must retain viewer credential")
		}
		scheduler, _ := wireDagu(assistant.NewDispatcher(store, 1, nil), api, ledger, cfg, nil, "", "", "", creds, "")
		return scheduler
	}
	for _, dags := range [][]string{nil, {}, {"other"}, {"Health"}} {
		cfg.Consumers.RoutineAllowedDAGs = dags
		_, err = wire().TickRoutine(t.Context(), owner, routine.RoutineID, now)
		if !errors.Is(err, assistant.ErrForbidden) || calls.Load() != 0 {
			t.Fatalf("DAGs %v: err=%v calls=%d before authorization", dags, err, calls.Load())
		}
	}
	cfg.Consumers.RoutineAllowedDAGs = []string{"health"}
	if _, err = wire().TickRoutine(t.Context(), owner, routine.RoutineID, now); err != nil || calls.Load() != 2 {
		t.Fatalf("dedicated credential: err=%v calls=%d", err, calls.Load())
	}
	t.Setenv(env+"_FILE", "")
	t.Setenv(env, "")
	if _, _, err = resolveDaguCredentials(cfg, nil); err == nil {
		t.Fatal("configured but missing credential must not fall back")
	}
	cfg.Consumers.RoutineDaguTokenEnv = ""
	expected.Store("Bearer viewer-fixture")
	if _, err = wire().TickRoutine(t.Context(), owner, routine.RoutineID, now.Add(24*time.Hour)); err != nil || calls.Load() != 4 {
		t.Fatalf("legacy fallback: err=%v calls=%d", err, calls.Load())
	}
}
