package tests

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/adapters/consumers/dagu"
	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

type m23Harness struct {
	sqlite *milestoneDB
	stateDir string
	daguURL  string
	ledger   *assistant.MemoryLedger
	b        *httptest.Server
	dagu     *m23Dagu
	clock    atomic.Int64
}

type m23Run struct {
	dag, runID, workerID, route, status string
	offer                              contracts.HandoffOffer
}

type m23Dagu struct {
	posts, executions atomic.Int64
	mainGuard503, fallbackGuard503, dropOnce, forcedNotFound, failEnqueueBeforeExec atomic.Bool
	mu   sync.Mutex
	runs map[string]m23Run
	last m23Run
}

func newM23Harness(t *testing.T) *m23Harness {
	return newM23HarnessWithDB(t, nil)
}

func newM23HarnessWithDB(t *testing.T, db *milestoneDB) *m23Harness {
	t.Helper()
	fake := &m23Dagu{runs: map[string]m23Run{}}
	daguServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && (r.URL.Path == "/probe/route-main" || r.URL.Path == "/probe/route-fallback") {
			unavailable := fake.mainGuard503.Load()
			if r.URL.Path == "/probe/route-fallback" {
				unavailable = fake.fallbackGuard503.Load()
			}
			if unavailable {
				http.Error(w, "worker unavailable", http.StatusServiceUnavailable)
			} else {
				w.WriteHeader(http.StatusOK)
			}
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/dag-runs/") {
			parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/dag-runs/"), "/")
			if len(parts) != 2 || fake.forcedNotFound.Load() {
				http.NotFound(w, r)
				return
			}
			fake.mu.Lock()
			run, found := fake.runs[parts[1]]
			fake.mu.Unlock()
			if !found || run.dag != parts[0] {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"dag": run.dag, "dagRunId": run.runID, "workerId": run.workerID, "status": run.status})
			return
		}
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/api/v1/dags/") {
			http.NotFound(w, r)
			return
		}
		fake.posts.Add(1)
		if fake.failEnqueueBeforeExec.Load() {
			http.Error(w, "enqueue unavailable", http.StatusServiceUnavailable)
			return
		}
		var req struct {
			DAGRunID string `json:"dagRunId"`
			Route string `json:"route"`
			Offer contracts.HandoffOffer `json:"offer"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.DAGRunID == "" || req.Offer.ContractVersion != "1" {
			http.Error(w, "invalid enqueue", http.StatusBadRequest)
			return
		}
		dagName := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/dags/"), "/enqueue")
		worker := "worker-1"
		if req.Route == "route-fallback" {
			worker = "worker-2"
		}
		run := m23Run{dag: dagName, runID: req.DAGRunID, workerID: worker, route: req.Route, status: "running", offer: req.Offer}
		fake.mu.Lock()
		fake.runs[req.DAGRunID], fake.last = run, run
		fake.mu.Unlock()
		fake.executions.Add(1)
		if fake.dropOnce.Swap(false) {
			if hijacker, ok := w.(http.Hijacker); ok {
				conn, _, err := hijacker.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"dag": dagName, "dagRunId": req.DAGRunID, "workerId": worker, "status": "running"})
	}))
	t.Cleanup(daguServer.Close)
	h := &m23Harness{sqlite: db,stateDir: t.TempDir(), daguURL: daguServer.URL, dagu: fake}
	h.clock.Store(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC).UnixNano())
	h.startB(t, daguServer.URL)
	return h
}

func (h *m23Harness) now() time.Time { return time.Unix(0, h.clock.Load()).UTC() }

func (h *m23Harness) startB(t *testing.T, daguURL string) {
	t.Helper()
	var ledger interface {
		assistant.SharedMemoryStore
		SetRouteResolver(assistant.RouteEnvelopeResolver)
	}
	var store assistant.Store
	if h.sqlite != nil {
		if h.b != nil {
			h.sqlite.restart(t)
		}
		sqlLedger, err := assistant.NewSQLLedger(h.sqlite.db)
		if err != nil {
			t.Fatal(err)
		}
		ledger = sqlLedger
		store = h.sqlite.SQLStore
	} else {
		mem, err := assistant.NewPersistentMemoryLedger(h.stateDir)
		if err != nil {
			t.Fatal(err)
		}
		h.ledger = mem
		ledger = mem
	}
	ledger.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: map[string]assistant.RoutePolicy{
		"routine-dag": {DAG: "routine-dag", PrimaryWorker: "worker-1", PrimaryRoute: "route-main", FallbackWorkers: map[string]string{"worker-2": "route-fallback"}, AllowedTools: []string{"read", "search"}, AllowedDestinations: []string{"workspace", "artifacts"}},
	}})
	handler := assistant.NewServerWithOptions(store, ledger, "", map[string]assistant.DeviceIdentity{
		"user-token": {OwnerID: "owner-a", DeviceID: "device-pc", Role: "user"},
		"mac-token": {OwnerID: "owner-a", DeviceID: "device-mac", Role: "user"},
		"other-token": {OwnerID: "owner-b", DeviceID: "device-pc", Role: "user"},
		"other-owner-token": {OwnerID: "owner-b", DeviceID: "device-mac", Role: "user"},
		"dispatcher-token": {OwnerID: "owner-a", DeviceID: "dispatcher-1", Role: "dispatcher"},
		"scheduler-token": {OwnerID: "owner-a", DeviceID: "scheduler-1", Role: "scheduler"},
		"worker-token": {OwnerID: "owner-a", DeviceID: "worker-1", Role: "worker"},
		"verifier-token": {OwnerID: "owner-a", DeviceID: "verifier-1", Role: "verifier"},
		"verifier-worker-token": {OwnerID: "owner-a", DeviceID: "worker-1", Role: "verifier"},
		"verifier-dispatcher-token": {OwnerID: "owner-a", DeviceID: "dispatcher-1", Role: "verifier"},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	handler.SetClock(h.now)
	reconciler := dagu.NewHandoffReconciler(dagu.HandoffReconcilerConfig{
		BaseURL: daguURL,
		ProbeURLs: map[string]string{"route-main": daguURL + "/probe/route-main", "route-fallback": daguURL + "/probe/route-fallback"},
	})
	handler.SetHandoffReconciler(assistant.NewDaguReconcilerAdapter(reconciler))
	h.b = httptest.NewServer(handler)
}

func (h *m23Harness) post(t *testing.T, token, path string, body any) (int, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil { t.Fatal(err) }
	return h.rawPost(t, token, path, raw)
}

func (h *m23Harness) rawPost(t *testing.T, token, path string, raw []byte) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, h.b.URL+path, bytes.NewReader(raw))
	if err != nil { t.Fatal(err) }
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil { t.Fatal(err) }
	return resp.StatusCode, data
}

func (h *m23Harness) offer(key string) contracts.HandoffOffer {
	return contracts.HandoffOffer{HandoffTemplate: contracts.HandoffTemplate{
		ContractVersion: "1", DaguDAG: "routine-dag", AllowedTools: []string{"read"},
		AllowedDestinations: []string{"workspace"}, AcceptanceChecks: []string{"check-a"},
	}, ClientRequestID: key, TaskID: "task-" + key, InputRefs: []contracts.ArtifactHashRef{},
		Deadline: h.now().Truncate(time.Second).Add(time.Hour), SuppliedMemoryRevisions: []contracts.SnapshotSource{}}
}

func createCompanion(t *testing.T, base, device, token, state string) *httptest.Server {
	t.Helper()
	store, err := companion.NewLocalStore(state)
	if err != nil { t.Fatal(err) }
	cfg := companion.Config{ServerURL: base, OwnerID: "owner-a", DeviceID: device, StateDir: state}
	cfg.ApplyDefaults()
	return httptest.NewServer(companion.NewServer(companion.NewDaemon(cfg, store, companion.NewClient(base, token, time.Second))))
}

func decodeHandoff(t *testing.T, body []byte) contracts.Handoff {
	t.Helper()
	var result contracts.Handoff
	if err := json.Unmarshal(body, &result); err != nil { t.Fatal(err) }
	return result
}

func TestM2OfferReplayCrashRecoveryAndScopeIsolation(t *testing.T) {
	h := newM23Harness(t); defer h.b.Close()
	proxyOnline := atomic.Bool{}; proxyOnline.Store(true)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !proxyOnline.Load() { http.Error(w, "offline", http.StatusServiceUnavailable); return }
		h.b.Config.Handler.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	localDir := t.TempDir()
	a := createCompanion(t, proxy.URL, "device-pc", "user-token", localDir); defer a.Close()
	offer := h.offer("request-1")
	offer.AllowedTools = []string{"read", "search"}
	offer.AllowedDestinations = []string{"workspace", "artifacts"}
	offer.AcceptanceChecks = []string{"check-a", "check-b"}
	proxyOnline.Store(false)
	status, _ := companionPost(t, a.URL, "/local/handoffs", offer)
	if status != http.StatusAccepted { t.Fatalf("offline submit=%d", status) }
	a.Close()
	proxyOnline.Store(true)
	a = createCompanion(t, proxy.URL, "device-pc", "user-token", localDir)
	defer a.Close()
	status, _ = companionPost(t, a.URL, "/local/sync/now", map[string]any{})
	if status != http.StatusOK { t.Fatalf("sync=%d", status) }
	records := localHandoffs(t, a.URL)
	if len(records) != 1 || records[0].Status != "accepted" || records[0].HandoffID == "" { t.Fatalf("flushed records=%+v", records) }
	initial := *records[0].Handoff
	h.b.Close(); h.startB(t, h.daguURL)
	replay := offer
	replay.AllowedTools = []string{"search", "read"}
	replay.AllowedDestinations = []string{"artifacts", "workspace"}
	replay.AcceptanceChecks = []string{"check-b", "check-a"}
	replay.Deadline = offer.Deadline.In(time.FixedZone("+09:00", 9*3600))
	status, body := h.post(t, "user-token", "/v1/handoffs", replay)
	recovered := decodeHandoff(t, body)
	if status != http.StatusOK || recovered.HandoffID != initial.HandoffID || recovered.DaguRunID != initial.DaguRunID { t.Fatalf("replay=%d %+v initial=%+v", status, recovered, initial) }
	replay.TaskID = "changed"
	if status, _ = h.post(t, "user-token", "/v1/handoffs", replay); status != http.StatusConflict { t.Fatalf("mismatch=%d", status) }
	concurrent := h.offer("concurrent-fresh")
	var wg sync.WaitGroup
	var created, okCount, serverErrors atomic.Int64
	type response struct { status int; handoff contracts.Handoff }
	responses := make(chan response, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, body := h.post(t, "user-token", "/v1/handoffs", concurrent)
			responses <- response{status: status, handoff: decodeHandoff(t, body)}
			switch status {
			case http.StatusCreated:
				created.Add(1)
			case http.StatusOK:
				okCount.Add(1)
			default:
				serverErrors.Add(1)
			}
		}()
	}
	wg.Wait()
	if created.Load() != 1 || okCount.Load() != 5 || serverErrors.Load() != 0 {
		t.Fatalf("concurrent created=%d ok=%d errors=%d", created.Load(), okCount.Load(), serverErrors.Load())
	}
	var sharedID, sharedRun string
	for i := 0; i < 6; i++ {
		got := <-responses
		if got.status != http.StatusCreated && got.status != http.StatusOK {
			t.Fatalf("concurrent status=%d handoff=%+v", got.status, got.handoff)
		}
		if i == 0 {
			sharedID, sharedRun = got.handoff.HandoffID, got.handoff.DaguRunID
		} else if got.handoff.HandoffID != sharedID || got.handoff.DaguRunID != sharedRun {
			t.Fatalf("concurrent replay differs: got=%+v want handoff=%s run=%s", got.handoff, sharedID, sharedRun)
		}
	}
	shared := h.offer("shared-req")
	statusA, bodyA := h.post(t, "user-token", "/v1/handoffs", shared)
	statusB, bodyB := h.post(t, "mac-token", "/v1/handoffs", shared)
	statusC, bodyC := h.post(t, "other-token", "/v1/handoffs", shared)
	ha, hb, hc := decodeHandoff(t, bodyA), decodeHandoff(t, bodyB), decodeHandoff(t, bodyC)
	if statusA != http.StatusCreated || statusB != http.StatusCreated || statusC != http.StatusCreated ||
		ha.HandoffID == "" || hb.HandoffID == "" || hc.HandoffID == "" ||
		ha.HandoffID == hb.HandoffID || ha.HandoffID == hc.HandoffID || hb.HandoffID == hc.HandoffID {
		t.Fatalf("scope statuses=%d,%d,%d IDs=%q,%q,%q", statusA, statusB, statusC, ha.HandoffID, hb.HandoffID, hc.HandoffID)
	}
	for token, expected := range map[string]string{"user-token": ha.HandoffID, "mac-token": hb.HandoffID, "other-token": hc.HandoffID} {
		status, body := h.post(t, token, "/v1/handoffs", shared)
		replayed := decodeHandoff(t, body)
		if status != http.StatusOK || replayed.HandoffID != expected {
			t.Fatalf("%s scoped replay=%d id=%q want=%q", token, status, replayed.HandoffID, expected)
		}
	}
	if status, _ := h.get(t, "user-token", "/v1/handoffs/"+hc.HandoffID); status != http.StatusNotFound {
		t.Fatalf("cross-owner read=%d", status)
	}
}

func TestM2ContractAndMemoryPolicyEnforcement(t *testing.T) {
	h := newM23Harness(t)
	defer h.b.Close()
	offer := h.offer("contract")
	raw := []byte(`{"client_request_id":"x","client_request_id":"y"}`)
	if status, body := h.rawPost(t, "user-token", "/v1/handoffs", raw); status != http.StatusBadRequest || !strings.Contains(string(body), "invalid_request") {
		t.Fatalf("duplicate=%d %s", status, body)
	}
	invalid := offer
	invalid.AcceptanceChecks = []string{}
	if status, body := h.post(t, "user-token", "/v1/handoffs", invalid); status != http.StatusUnprocessableEntity || !strings.Contains(string(body), "invalid_contract") {
		t.Fatalf("empty checks=%d %s", status, body)
	}
	invalid = offer
	invalid.InputRefs = []contracts.ArtifactHashRef{{URI: "artifact://a1", SHA256: "not-a-digest"}}
	if status, body := h.post(t, "user-token", "/v1/handoffs", invalid); status != http.StatusUnprocessableEntity || !strings.Contains(string(body), "invalid_contract") {
		t.Fatalf("bad input digest=%d %s", status, body)
	}
	invalid = offer
	invalid.Deadline = h.now().Add(-time.Second)
	if status, body := h.post(t, "user-token", "/v1/handoffs", invalid); status != http.StatusGone || !strings.Contains(string(body), "expired") {
		t.Fatalf("past deadline=%d %s", status, body)
	}
	invalid = offer
	invalid.AllowedTools = []string{"write"}
	if status, body := h.post(t, "user-token", "/v1/handoffs", invalid); status != http.StatusForbidden || !strings.Contains(string(body), "forbidden") {
		t.Fatalf("tool policy=%d %s", status, body)
	}
	invalid = offer
	invalid.AllowedDestinations = []string{"public-web"}
	if status, body := h.post(t, "user-token", "/v1/handoffs", invalid); status != http.StatusForbidden || !strings.Contains(string(body), "forbidden") {
		t.Fatalf("destination policy=%d %s", status, body)
	}

	createMemory := func(token, device, owner, id, route string) (string, int64) {
		t.Helper()
		request := contracts.MemoryMutationRequest{
			OwnerID: owner, DeviceID: device, ClientMutationID: "create-" + id, Operation: contracts.MutationCreate,
			RecordType: contracts.ClaimRecordFact, Scope: "work", ClaimStatus: contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
			PermittedRoutes: []string{route}, ContentType: "text/plain", ContentBody: "use go stdlib", Actor: "user",
			SourceType: "manual", AllowedPurposes: []string{"handoff"},
		}
		status, body := h.post(t, token, "/v1/memory/mutations", request)
		if status != http.StatusCreated {
			t.Fatalf("create memory %s=%d %s", id, status, body)
		}
		var receipt contracts.MemoryMutationReceipt
		if err := json.Unmarshal(body, &receipt); err != nil {
			t.Fatal(err)
		}
		if receipt.MemoryID == "" || receipt.ServerRevision <= 0 {
			t.Fatalf("invalid memory receipt: %+v", receipt)
		}
		return receipt.MemoryID, receipt.ServerRevision
	}
	liveID, liveRevision := createMemory("user-token", "device-pc", "owner-a", "live", "route-main")
	otherID, otherRevision := createMemory("other-token", "device-pc", "owner-b", "other", "route-main")
	mismatchID, mismatchRevision := createMemory("user-token", "device-pc", "owner-a", "mismatch", "other-route")
	withMemory := func(key, id string, revision int64) contracts.HandoffOffer {
		result := h.offer(key)
		result.SuppliedMemoryRevisions = []contracts.SnapshotSource{{MemoryID: id, ServerRevision: revision}}
		return result
	}
	for _, test := range []struct {
		name string
		offer contracts.HandoffOffer
		status int
		code string
	}{
		{"live", withMemory("memory-live", liveID, liveRevision), http.StatusCreated, ""},
		{"stale", withMemory("memory-stale", liveID, liveRevision+5), http.StatusConflict, "memory_revision_stale"},
		{"other-owner", withMemory("memory-other", otherID, otherRevision), http.StatusConflict, "memory_revision_stale"},
		{"route-mismatch", withMemory("memory-mismatch", mismatchID, mismatchRevision), http.StatusForbidden, "memory_not_permitted"},
	} {
		status, body := h.post(t, "user-token", "/v1/handoffs", test.offer)
		if status != test.status || (test.code != "" && !strings.Contains(string(body), test.code)) {
			t.Fatalf("%s memory handoff=%d %s", test.name, status, body)
		}
	}
	dispatchOffer := withMemory("forget-before-dispatch", liveID, liveRevision)
	status, body := h.post(t, "user-token", "/v1/handoffs", dispatchOffer)
	if status != http.StatusCreated {
		t.Fatalf("memory handoff for dispatch=%d %s", status, body)
	}
	dispatched := decodeHandoff(t, body)
	forget := contracts.MemoryMutationRequest{
		OwnerID: "owner-a", DeviceID: "device-pc", ClientMutationID: "forget-live",
		Operation: contracts.MutationForget, MemoryID: liveID, BaseRevision: liveRevision, Actor: "user",
		SourceType: "manual",
	}
	if status, body := h.post(t, "user-token", "/v1/memory/mutations", forget); status != http.StatusCreated {
		t.Fatalf("forget memory=%d %s", status, body)
	}
	status, body = h.post(t, "dispatcher-token", "/v1/handoffs/"+dispatched.HandoffID+"/dispatch", map[string]any{})
	if (status != http.StatusForbidden && status != http.StatusConflict) || h.dagu.posts.Load() != 0 {
		t.Fatalf("dispatch after forget=%d posts=%d %s", status, h.dagu.posts.Load(), body)
	}
}

func TestM2DispatchFencingDroppedResponseAndZeroDuplicateExecution(t *testing.T) {
	h:=newM23Harness(t);defer h.b.Close()
	_,body:=h.post(t,"user-token","/v1/handoffs",h.offer("drop-response"));handoff:=decodeHandoff(t,body)
	h.dagu.dropOnce.Store(true)
	h.dagu.forcedNotFound.Store(true)
	var wg sync.WaitGroup;var accepted,serverErrors atomic.Int64
	for i:=0;i<6;i++{wg.Add(1);go func(){defer wg.Done();status,_:=h.post(t,"dispatcher-token","/v1/handoffs/"+handoff.HandoffID+"/dispatch",map[string]any{});if status==202{accepted.Add(1)};if status>=500{serverErrors.Add(1)}}()}
	wg.Wait()
	if h.dagu.posts.Load()!=1||h.dagu.executions.Load()!=1||accepted.Load()==0||serverErrors.Load()!=0{t.Fatalf("posts=%d executions=%d accepted=%d 5xx=%d",h.dagu.posts.Load(),h.dagu.executions.Load(),accepted.Load(),serverErrors.Load())}
	h.dagu.mu.Lock();run:=h.dagu.last;h.dagu.mu.Unlock()
	if run.offer.ClientRequestID!=handoff.ClientRequestID||run.runID!=handoff.DaguRunID{t.Fatalf("posted run=%+v handoff=%+v",run,handoff)}
	h.b.Close();h.startB(t,h.daguURL)
	h.dagu.forcedNotFound.Store(true)
	status,_:=h.post(t,"dispatcher-token","/v1/handoffs/"+handoff.HandoffID+"/reconcile",map[string]any{})
	if status!=202||h.dagu.posts.Load()!=1||h.dagu.executions.Load()!=1{t.Fatalf("404 reconcile=%d posts=%d executions=%d",status,h.dagu.posts.Load(),h.dagu.executions.Load())}
	h.dagu.forcedNotFound.Store(false)
	h.dagu.mu.Lock();run.status="succeeded";h.dagu.runs[run.runID]=run;h.dagu.mu.Unlock()
	status,_=h.post(t,"dispatcher-token","/v1/handoffs/"+handoff.HandoffID+"/reconcile",map[string]any{})
	var reconciled contracts.Handoff
	_, reconcileBody := h.get(t, "user-token", "/v1/handoffs/"+handoff.HandoffID)
	if err := json.Unmarshal(reconcileBody, &reconciled); err != nil { t.Fatal(err) }
	if status!=200||reconciled.State!="dispatched"||h.dagu.posts.Load()!=1||h.dagu.executions.Load()!=1{t.Fatalf("found reconcile=%d state=%s posts=%d executions=%d",status,reconciled.State,h.dagu.posts.Load(),h.dagu.executions.Load())}
	second := h.offer("prepost-expire")
	second.Deadline = h.now().Add(time.Hour)
	_, secondBody := h.post(t, "user-token", "/v1/handoffs", second)
	secondHandoff := decodeHandoff(t, secondBody)
	h.dagu.failEnqueueBeforeExec.Store(true)
	status, body = h.post(t, "dispatcher-token", "/v1/handoffs/"+secondHandoff.HandoffID+"/dispatch", map[string]any{})
	var uncertain contracts.Handoff
	if err := json.Unmarshal(body, &uncertain); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusAccepted || uncertain.State != "uncertain" || h.dagu.executions.Load() != 1 {
		t.Fatalf("pre-post dispatch=%d executions=%d %s", status, h.dagu.executions.Load(), body)
	}
	h.clock.Store(h.now().Add(2 * time.Hour).UnixNano())
	status, body = h.post(t, "dispatcher-token", "/v1/handoffs/"+secondHandoff.HandoffID+"/reconcile", map[string]any{})
	var expired contracts.Handoff
	if status == http.StatusOK {
		if err := json.Unmarshal(body, &expired); err != nil {
			t.Fatal(err)
		}
	}
	if (status != http.StatusGone && (status != http.StatusOK || expired.State != "expired")) || h.dagu.executions.Load() != 1 {
		t.Fatalf("pre-post reconcile=%d state=%s executions=%d %s", status, expired.State, h.dagu.executions.Load(), body)
	}
}

func TestM2WorkerClaimIsUnverifiedAndCallerVerifierOwnsSuccess(t *testing.T) {
	h := newM23Harness(t)
	defer h.b.Close()
	createAndDispatch := func(key string) contracts.Handoff {
		t.Helper()
		status, body := h.post(t, "user-token", "/v1/handoffs", h.offer(key))
		if status != http.StatusCreated {
			t.Fatalf("create %s=%d %s", key, status, body)
		}
		handoff := decodeHandoff(t, body)
		status, body = h.post(t, "dispatcher-token", "/v1/handoffs/"+handoff.HandoffID+"/dispatch", map[string]any{})
		var dispatched contracts.Handoff
		if err := json.Unmarshal(body, &dispatched); err != nil {
			t.Fatal(err)
		}
		if status != http.StatusOK || dispatched.State != "dispatched" {
			t.Fatalf("dispatch %s=%d state=%s %s", key, status, dispatched.State, body)
		}
		h.dagu.mu.Lock()
		run := h.dagu.runs[handoff.DaguRunID]
		run.status = "succeeded"
		h.dagu.runs[handoff.DaguRunID] = run
		h.dagu.mu.Unlock()
		return handoff
	}
	claimBody := func(handoff contracts.Handoff, dag, runID, worker string) contracts.WorkerClaim {
		return contracts.WorkerClaim{DaguDAG: dag, DaguRunID: runID, WorkerID: worker, OutputRefs: []contracts.ArtifactHashRef{{URI: "artifact://out-1", SHA256: strings.Repeat("a", 64)}}}
	}
	submitClaim := func(token string, handoff contracts.Handoff, claim contracts.WorkerClaim) (int, []byte) {
		return h.post(t, token, "/v1/handoffs/"+handoff.HandoffID+"/worker-claim", claim)
	}
	first := createAndDispatch("lifecycle-1")
	validClaim := claimBody(first, "routine-dag", first.DaguRunID, "worker-1")
	for _, token := range []string{"user-token", "verifier-token"} {
		if status, body := submitClaim(token, first, validClaim); status != http.StatusForbidden {
			t.Fatalf("%s claim=%d %s", token, status, body)
		}
	}
	for _, claim := range []contracts.WorkerClaim{
		claimBody(first, "wrong-dag", first.DaguRunID, "worker-1"),
		claimBody(first, "routine-dag", "wrong-run", "worker-1"),
		claimBody(first, "routine-dag", first.DaguRunID, "wrong-worker"),
	} {
		if status, body := submitClaim("worker-token", first, claim); status == http.StatusOK {
			t.Fatalf("mismatched claim succeeded: %+v", claim)
		} else if status != http.StatusConflict && status != http.StatusForbidden && status != http.StatusUnprocessableEntity {
			t.Fatalf("mismatched claim=%d %s", status, body)
		}
	}
	if status, body := submitClaim("other-token", first, validClaim); status != http.StatusForbidden && status != http.StatusNotFound {
		t.Fatalf("cross-owner claim=%d %s", status, body)
	}
	status, body := submitClaim("worker-token", first, validClaim)
	var claimed contracts.Handoff
	if err := json.Unmarshal(body, &claimed); err != nil { t.Fatal(err) }
	if status != http.StatusOK || claimed.State != "worker_claimed" {
		t.Fatalf("valid claim=%d state=%s %s", status, claimed.State, body)
	}
	assertOutboxCount := func(expectedStates ...string) {
		t.Helper()
		status, body := h.get(t, "user-token", "/v1/devices/device-pc/outbox")
		if status != http.StatusOK { t.Fatalf("outbox=%d %s", status, body) }
		var outbox struct { Events []struct { OriginKind string `json:"origin_kind"`; Payload json.RawMessage `json:"payload"` } `json:"events"` }
		if err := json.Unmarshal(body, &outbox); err != nil { t.Fatal(err) }
		var states []string
		for _, event := range outbox.Events {
			if event.OriginKind == string(contracts.OutboxOriginHandoffResult) {
				var result struct { State string `json:"state"` }
				if err := json.Unmarshal(event.Payload, &result); err != nil { t.Fatal(err) }
				states = append(states, result.State)
			}
		}
		if len(states) != len(expectedStates) { t.Fatalf("handoff_result states=%v want=%v body=%s", states, expectedStates, body) }
		for index, state := range states {
			if state != expectedStates[index] { t.Fatalf("handoff result states=%v want=%v", states, expectedStates) }
		}
	}
	assertOutboxCount()
	verification := contracts.Verification{Verdict: "verified", Checks: []contracts.CheckEvidence{{Check: "check-a", Passed: true, Evidence: []contracts.ArtifactHashRef{{URI: "artifact://ev-1", SHA256: strings.Repeat("b", 64)}}}}}
	submitVerification := func(token string, handoff contracts.Handoff, value contracts.Verification) (int, []byte) {
		return h.post(t, token, "/v1/handoffs/"+handoff.HandoffID+"/verification", value)
	}
	for _, token := range []string{"user-token", "worker-token", "dispatcher-token"} {
		if status, body := submitVerification(token, first, verification); status != http.StatusForbidden {
			t.Fatalf("%s verify=%d %s", token, status, body)
		}
	}
	if status, body := submitVerification("verifier-worker-token", first, verification); status != http.StatusForbidden {
		t.Fatalf("worker verifier=%d %s", status, body)
	}
	for _, invalidVerification := range []contracts.Verification{
		{Verdict: "verified", Checks: []contracts.CheckEvidence{}},
		{Verdict: "verified", Checks: []contracts.CheckEvidence{{Check: "missing", Passed: true, Evidence: []contracts.ArtifactHashRef{{URI: "artifact://ev-1", SHA256: strings.Repeat("b", 64)}}}}},
		{Verdict: "verified", Checks: []contracts.CheckEvidence{{Check: "check-a", Passed: true, Evidence: []contracts.ArtifactHashRef{}}}},
	} {
		if status, body := submitVerification("verifier-token", first, invalidVerification); status != http.StatusUnprocessableEntity || !strings.Contains(string(body), "invalid_contract") {
			t.Fatalf("invalid verification=%d %s", status, body)
		}
	}
	status, body = submitVerification("verifier-token", first, verification)
	var verified contracts.Handoff
	if err := json.Unmarshal(body, &verified); err != nil { t.Fatal(err) }
	if status != http.StatusOK || verified.State != "verified" { t.Fatalf("verify=%d state=%s %s", status, verified.State, body) }
	assertOutboxCount("verified")
	if status, body = submitVerification("verifier-token", first, verification); status != http.StatusOK {
		t.Fatalf("verification retry=%d %s", status, body)
	}
	assertOutboxCount("verified")
	contradictory := contracts.Verification{Verdict: "verification_failed", Checks: []contracts.CheckEvidence{{Check: "check-a", Passed: false, Evidence: []contracts.ArtifactHashRef{{URI: "artifact://ev-1", SHA256: strings.Repeat("b", 64)}}}}}
	if status, body = submitVerification("verifier-token", first, contradictory); status != http.StatusConflict || !strings.Contains(string(body), "invalid_transition") {
		t.Fatalf("contradictory verify=%d %s", status, body)
	}
	failed := createAndDispatch("lifecycle-fail")
	if status, body := submitClaim("worker-token", failed, claimBody(failed, "routine-dag", failed.DaguRunID, "worker-1")); status != http.StatusOK {
		t.Fatalf("failed-path claim=%d %s", status, body)
	}
	failedVerification := contracts.Verification{Verdict: "verification_failed", Checks: []contracts.CheckEvidence{{Check: "check-a", Passed: false, Evidence: []contracts.ArtifactHashRef{{URI: "artifact://ev-2", SHA256: strings.Repeat("c", 64)}}}}}
	status, body = submitVerification("verifier-token", failed, failedVerification)
	var failedResult contracts.Handoff
	if err := json.Unmarshal(body, &failedResult); err != nil { t.Fatal(err) }
	if status != http.StatusOK || failedResult.State != "verification_failed" { t.Fatalf("failed verify=%d state=%s %s", status, failedResult.State, body) }
	assertOutboxCount("verified", "verification_failed")
	cancelOffer := h.offer("cancel-accepted")
	status, body = h.post(t, "user-token", "/v1/handoffs", cancelOffer)
	if status != http.StatusCreated { t.Fatalf("cancel offer=%d %s", status, body) }
	cancelled := decodeHandoff(t, body)
	status, body = h.post(t, "user-token", "/v1/handoffs/"+cancelled.HandoffID+"/cancel", map[string]any{})
	var cancelResult contracts.Handoff
	if err := json.Unmarshal(body, &cancelResult); err != nil { t.Fatal(err) }
	if status != http.StatusOK || cancelResult.State != "cancelled" { t.Fatalf("cancel=%d state=%s %s", status, cancelResult.State, body) }
	assertOutboxCount("verified", "verification_failed")
	if status, body = h.post(t, "user-token", "/v1/handoffs/"+first.HandoffID+"/cancel", map[string]any{}); status != http.StatusConflict || !strings.Contains(string(body), "invalid_transition") {
		t.Fatalf("cancel verified=%d %s", status, body)
	}
}

func routineDefinition(h *m23Harness,schedule,timezone,missed,overlap,unavailable string)contracts.RoutineDefinition{
	return contracts.RoutineDefinition{Schedule:schedule,Timezone:timezone,MissedRunPolicy:missed,OverlapPolicy:overlap,WorkerUnavailablePolicy:unavailable,DeadlineSeconds:3600,HandoffTemplate:h.offer("template").HandoffTemplate}
}
func companionPost(t *testing.T,base,path string,body any)(int,[]byte){t.Helper();raw,_:=json.Marshal(body);resp,err:=http.Post(base+path,"application/json",bytes.NewReader(raw));if err!=nil{t.Fatal(err)};defer resp.Body.Close();data,_:=io.ReadAll(resp.Body);return resp.StatusCode,data}
func companionGet(t *testing.T,base,path string)(int,[]byte){t.Helper();resp,err:=http.Get(base+path);if err!=nil{t.Fatal(err)};defer resp.Body.Close();data,_:=io.ReadAll(resp.Body);return resp.StatusCode,data}
func (h *m23Harness)get(t *testing.T,token,path string)(int,[]byte){t.Helper();req,_:=http.NewRequest(http.MethodGet,h.b.URL+path,nil);req.Header.Set("Authorization","Bearer "+token);resp,err:=http.DefaultClient.Do(req);if err!=nil{t.Fatal(err)};defer resp.Body.Close();data,_:=io.ReadAll(resp.Body);return resp.StatusCode,data}
func localHandoffs(t *testing.T,base string)[]companion.LocalHandoffRecord{t.Helper();_,body:=companionGet(t,base,"/local/handoffs");var response struct{Handoffs []companion.LocalHandoffRecord `json:"handoffs"`};if err:=json.Unmarshal(body,&response);err!=nil{t.Fatal(err)};return response.Handoffs}
