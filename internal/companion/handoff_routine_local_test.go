package companion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func handoffTestDaemon(t *testing.T, client *Client) *Daemon {
	t.Helper()
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{ServerURL: "http://example.test", OwnerID: "owner", DeviceID: "device"}
	return NewDaemon(cfg, store, client)
}

func TestLocalHandoffLookupAmbiguousID(t *testing.T) {
	const canonicalID = "h_00000000000000000000000000000001"
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/handoffs/"+canonicalID {
			t.Errorf("unexpected B request %s %s", r.Method, r.URL.Path)
		}
		write(w, http.StatusServiceUnavailable, map[string]string{"error": "B unavailable"})
	}))
	defer b.Close()
	daemon := handoffTestDaemon(t, NewClient(b.URL, "", time.Second))
	state := LocalHandoffStoreState{}
	daemon.handoffPartition(&state).Records = []LocalHandoffRecord{
		{ClientRequestID: "first-request", HandoffID: canonicalID, Status: "accepted"},
		{ClientRequestID: canonicalID, Status: "pending"},
	}
	if err := daemon.store.saveHandoffs(state); err != nil {
		t.Fatal(err)
	}
	local := NewServer(daemon)
	for _, tc := range []struct {
		lookup    string
		status    int
		requestID string
		code      string
	}{
		{"first-request?by=client_request_id", http.StatusOK, "first-request", ""},
		{canonicalID + "?by=client_request_id", http.StatusOK, canonicalID, ""},
		{canonicalID + "?by=handoff_id", http.StatusOK, "first-request", ""},
		{"first-request", http.StatusOK, "first-request", ""},
		{canonicalID, http.StatusConflict, "", "handoff_id_ambiguous"},
		{canonicalID + "?by=unknown", http.StatusBadRequest, "", ""},
		{canonicalID + "?by=", http.StatusBadRequest, "", ""},
		{canonicalID + "?by=client_request_id&by=handoff_id", http.StatusBadRequest, "", ""},
	} {
		t.Run(tc.lookup, func(t *testing.T) {
			w := httptest.NewRecorder()
			local.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/local/handoffs/"+tc.lookup, nil))
			var got struct {
				Record LocalHandoffRecord `json:"record"`
				Code   string             `json:"code"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || got.Record.ClientRequestID != tc.requestID || got.Code != tc.code {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestCompanionUIHandoffAndRoutineHTTPFlow(t *testing.T) {
	const handoffID = "h_00000000000000000000000000000001"
	template := contracts.HandoffTemplate{
		ContractVersion: "1", DaguDAG: "example", AcceptanceChecks: []string{"result"},
		AllowedTools: []string{}, AllowedDestinations: []string{},
	}
	offer := contracts.HandoffOffer{
		HandoffTemplate: template, ClientRequestID: "ui-request", TaskID: "example-task",
		Deadline: time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC), InputRefs: []contracts.ArtifactHashRef{},
		SuppliedMemoryRevisions: []contracts.SnapshotSource{},
	}
	definition := contracts.RoutineDefinition{
		Schedule: "daily 09:00", Timezone: "UTC", DeadlineSeconds: 3600,
		OverlapPolicy: "skip", MissedRunPolicy: "skip", WorkerUnavailablePolicy: "defer",
		HandoffTemplate: template,
	}
	routine := contracts.Routine{RoutineDefinition: definition, RoutineID: "r_00000000000000000000000000000001", Version: 1}
	verifier := "caller-device"
	evidence := []contracts.ArtifactHashRef{{
		URI:    "artifact:result",
		SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	}}
	accepted := contracts.Handoff{HandoffOffer: offer, HandoffID: handoffID, State: "accepted"}
	verified := accepted
	verified.State = "verified"
	verified.Claim = &contracts.WorkerClaim{DaguDAG: template.DaguDAG, DaguRunID: "run", WorkerID: "worker", OutputRefs: evidence}
	verified.Verification = &contracts.Verification{
		Verdict: "verified", Checks: []contracts.CheckEvidence{{Check: "result", Passed: true, Evidence: evidence}},
	}
	verified.VerifierDeviceID = &verifier

	var online, missingHandoff atomic.Bool
	var routineCreates atomic.Int32
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !online.Load() {
			write(w, http.StatusServiceUnavailable, map[string]string{"error": "B unavailable"})
			return
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/handoffs":
			var got contracts.HandoffOffer
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, offer) {
				t.Errorf("B handoff offer = %+v, err = %v", got, err)
			}
			write(w, http.StatusCreated, accepted)
		case "GET /v1/handoffs/" + handoffID:
			if missingHandoff.Load() {
				write(w, http.StatusNotFound, map[string]string{"error": "B handoff missing"})
				return
			}
			write(w, http.StatusOK, verified)
		case "POST /v1/routines":
			var got contracts.RoutineDefinition
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, definition) {
				t.Errorf("B routine definition = %+v, err = %v", got, err)
			}
			routineCreates.Add(1)
			write(w, http.StatusCreated, routine)
		case "GET /v1/routines":
			routines := []contracts.Routine{}
			for i := int32(0); i < routineCreates.Load(); i++ {
				routines = append(routines, routine)
			}
			write(w, http.StatusOK, map[string]any{"routines": routines})
		default:
			t.Errorf("unexpected B request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer b.Close()
	daemon := handoffTestDaemon(t, NewClient(b.URL, "", time.Second))
	local := NewServer(daemon)
	call := func(method, path string, payload any, status int, output any) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		local.ServeHTTP(recorder, httptest.NewRequest(method, path, bytes.NewReader(raw)))
		if recorder.Code != status {
			t.Fatalf("%s %s: got HTTP %d, want %d: %s", method, path, recorder.Code, status, recorder.Body)
		}
		if output != nil {
			if err := json.NewDecoder(recorder.Body).Decode(output); err != nil {
				t.Fatalf("%s %s: %v", method, path, err)
			}
		}
	}
	var pending, replay LocalHandoffRecord
	call(http.MethodPost, "/local/handoffs", offer, http.StatusAccepted, &pending)
	call(http.MethodPost, "/local/handoffs", offer, http.StatusOK, &replay)
	if pending.Status != "pending" || pending.ClientRequestID != offer.ClientRequestID || pending.HandoffID != "" ||
		!reflect.DeepEqual(pending, replay) {
		t.Fatalf("expected stable pending receipt, got %+v and %+v", pending, replay)
	}
	changed := offer
	changed.TaskID = "changed-task"
	call(http.MethodPost, "/local/handoffs", changed, http.StatusConflict, nil)
	var list struct {
		Handoffs []LocalHandoffRecord `json:"handoffs"`
	}
	call(http.MethodGet, "/local/handoffs", nil, http.StatusOK, &list)
	if !reflect.DeepEqual(list.Handoffs, []LocalHandoffRecord{pending}) {
		t.Fatalf("pending list = %+v", list.Handoffs)
	}
	type detailResponse struct {
		Record  LocalHandoffRecord `json:"record"`
		Handoff *contracts.Handoff `json:"handoff"`
		Stale   *bool              `json:"stale"`
	}
	var pendingDetail detailResponse
	call(http.MethodGet, "/local/handoffs/"+offer.ClientRequestID, nil, http.StatusOK, &pendingDetail)
	if !reflect.DeepEqual(pendingDetail.Record, pending) || pendingDetail.Handoff != nil ||
		pendingDetail.Stale == nil || *pendingDetail.Stale {
		t.Fatalf("pending detail = %+v", pendingDetail)
	}
	online.Store(true)
	if err := daemon.FlushPendingHandoffs(context.Background()); err != nil {
		t.Fatal(err)
	}
	var fresh detailResponse
	path := "/local/handoffs/" + handoffID
	call(http.MethodGet, path, nil, http.StatusOK, &fresh)
	if fresh.Stale == nil || *fresh.Stale || fresh.Record.Status != "accepted" || fresh.Record.HandoffID != handoffID ||
		!reflect.DeepEqual(fresh.Handoff, &verified) || !reflect.DeepEqual(fresh.Record.Handoff, fresh.Handoff) {
		t.Fatalf("fresh detail = %+v, handoff = %+v", fresh, fresh.Handoff)
	}
	missingHandoff.Store(true)
	call(http.MethodGet, path, nil, http.StatusNotFound, nil)
	call(http.MethodGet, "/local/handoffs/unknown", nil, http.StatusNotFound, nil)
	online.Store(false)
	var cached detailResponse
	call(http.MethodGet, path, nil, http.StatusOK, &cached)
	if cached.Stale == nil || !*cached.Stale || !reflect.DeepEqual(cached.Record, fresh.Record) ||
		!reflect.DeepEqual(cached.Handoff, fresh.Handoff) {
		t.Fatalf("cached detail = %+v, handoff = %+v", cached, cached.Handoff)
	}

	online.Store(true)
	var created contracts.Routine
	call(http.MethodPost, "/local/routines", definition, http.StatusCreated, &created)
	if !reflect.DeepEqual(created, routine) {
		t.Fatalf("created routine = %+v", created)
	}
	type routineList struct {
		Routines []contracts.Routine `json:"routines"`
		Stale    *bool               `json:"stale"`
	}
	var freshRoutines, cachedRoutines, reconnectedRoutines routineList
	call(http.MethodGet, "/local/routines", nil, http.StatusOK, &freshRoutines)
	if freshRoutines.Stale == nil || *freshRoutines.Stale ||
		!reflect.DeepEqual(freshRoutines.Routines, []contracts.Routine{routine}) {
		t.Fatalf("fresh routines = %+v", freshRoutines)
	}
	online.Store(false)
	call(http.MethodPost, "/local/routines", definition, http.StatusServiceUnavailable, nil)
	call(http.MethodGet, "/local/routines", nil, http.StatusOK, &cachedRoutines)
	if cachedRoutines.Stale == nil || !*cachedRoutines.Stale ||
		!reflect.DeepEqual(cachedRoutines.Routines, freshRoutines.Routines) {
		t.Fatalf("cached routines = %+v", cachedRoutines)
	}
	online.Store(true)
	call(http.MethodGet, "/local/routines", nil, http.StatusOK, &reconnectedRoutines)
	if !reflect.DeepEqual(reconnectedRoutines, freshRoutines) || routineCreates.Load() != 1 {
		t.Fatalf("reconnected routines = %+v, B accepted %d creates", reconnectedRoutines, routineCreates.Load())
	}
}

func TestOfflineRoutineListDistinguishesStorageAndUpstreamErrors(t *testing.T) {
	t.Run("corrupt local cache", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer server.Close()
		daemon := handoffTestDaemon(t, NewClient(server.URL, "", time.Second))
		if err := os.WriteFile(filepath.Join(daemon.store.dir, "routines.json"), []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
		_, _, err := daemon.ListLocalRoutines(context.Background())
		var syntaxErr *json.SyntaxError
		if !errors.As(err, &syntaxErr) {
			t.Fatalf("expected local JSON error, got %v", err)
		}
	})

	t.Run("upstream authorization failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer server.Close()
		daemon := handoffTestDaemon(t, NewClient(server.URL, "", time.Second))
		cache := LocalRoutineCache{Partitions: []LocalRoutinePartition{{
			OwnerID: daemon.cfg.OwnerID, DeviceID: daemon.cfg.DeviceID, ServerURL: daemon.cfg.ServerURL,
			Routines: []contracts.Routine{{RoutineID: "cached"}},
		}}}
		if err := daemon.store.saveRoutines(cache); err != nil {
			t.Fatal(err)
		}
		_, stale, err := daemon.ListLocalRoutines(context.Background())
		var apiErr *APIError
		if stale || !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected upstream unauthorized error, got stale=%v err=%v", stale, err)
		}
	})
}

func TestInvalidRoutineListPreservesCache(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"missing array", `{}`, http.StatusOK},
		{"null array", `{"routines":null}`, http.StatusOK},
		{"null element", `{"routines":[null]}`, http.StatusOK},
		{"missing routine ID", `{"routines":[{}]}`, http.StatusOK},
		{"empty body", "", http.StatusOK},
		{"non-array", `{"routines":{}}`, http.StatusOK},
		{"unexpected success status", `{"routines":[]}`, http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"routines":[{"routine_id":"cached","version":1}]}`))
					return
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client := NewClient(server.URL, "", time.Second)
			daemon := handoffTestDaemon(t, client)
			ctx := context.Background()
			if got, stale, err := daemon.ListLocalRoutines(ctx); err != nil || stale || len(got) != 1 || got[0].RoutineID != "cached" {
				t.Fatalf("prime cache: routines=%+v stale=%v err=%v", got, stale, err)
			}
			if _, err := client.ListRoutines(ctx); !errors.Is(err, errInvalidUpstreamResponse) {
				t.Fatalf("expected invalid upstream response, got %v", err)
			}
			if got, stale, err := daemon.ListLocalRoutines(ctx); err != nil || !stale || len(got) != 1 || got[0].RoutineID != "cached" {
				t.Fatalf("cached list: routines=%+v stale=%v err=%v", got, stale, err)
			}
		})
	}
}

func TestInvalidHandoffReceiptRemainsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name, body string
	}{
		{"empty receipt", `{}`},
		{"mismatched request ID", `{"handoff_id":"h_wrong","client_request_id":"different-request"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertHandoffReceiptRemainsRetryable(t, tc.body)
		})
	}
}

func assertHandoffReceiptRemainsRetryable(t *testing.T, invalidReceipt string) {
	t.Helper()
	const requestID = "original-request"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var offer contracts.HandoffOffer
		if err := json.NewDecoder(r.Body).Decode(&offer); err != nil || offer.ClientRequestID != requestID {
			t.Errorf("upstream offer: client_request_id=%q err=%v", offer.ClientRequestID, err)
		}
		w.WriteHeader(http.StatusCreated)
		if requests.Add(1) == 1 {
			_, _ = w.Write([]byte(invalidReceipt))
			return
		}
		_, _ = w.Write([]byte(`{"handoff_id":"h_canonical","client_request_id":"original-request"}`))
	}))
	defer server.Close()
	daemon := handoffTestDaemon(t, NewClient(server.URL, "", time.Second))
	ctx := context.Background()
	record, existed, err := daemon.SubmitLocalHandoff(ctx, contracts.HandoffOffer{ClientRequestID: requestID})
	if err != nil || existed || record.Status != "pending" || record.ClientRequestID != requestID || record.HandoffID != "" || record.LastError == "" {
		t.Fatalf("expected retryable receipt: record=%+v existed=%v err=%v", record, existed, err)
	}
	if err := daemon.FlushPendingHandoffs(ctx); err != nil {
		t.Fatal(err)
	}
	record, err = daemon.readLocalHandoff(requestID, handoffLookupClientRequestID)
	if err != nil || record.Status != "accepted" || record.HandoffID != "h_canonical" || requests.Load() != 2 {
		t.Fatalf("expected accepted retry: record=%+v requests=%d err=%v", record, requests.Load(), err)
	}
}

func TestMismatchedHandoffRefreshPreservesCache(t *testing.T) {
	for _, body := range []string{`{"handoff_id":"h_other","state":"wrong"}`, `{}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"handoff_id":"h_canonical","client_request_id":"request","state":"accepted"}`))
					return
				}
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			daemon := handoffTestDaemon(t, NewClient(server.URL, "", time.Second))
			ctx := context.Background()
			if record, _, err := daemon.SubmitLocalHandoff(ctx, contracts.HandoffOffer{ClientRequestID: "request"}); err != nil || record.Status != "accepted" {
				t.Fatalf("prime cache: record=%+v err=%v", record, err)
			}
			record, err := daemon.GetLocalHandoff(ctx, "h_canonical")
			if err != nil || !record.Stale || record.Handoff == nil || record.Handoff.HandoffID != "h_canonical" || record.Handoff.State != "accepted" {
				t.Fatalf("expected cached handoff: record=%+v err=%v", record, err)
			}
			record, err = daemon.readLocalHandoff("request", handoffLookupClientRequestID)
			if err != nil || record.Handoff == nil || record.Handoff.HandoffID != "h_canonical" || record.Handoff.State != "accepted" {
				t.Fatalf("persisted cache changed: record=%+v err=%v", record, err)
			}
		})
	}
}

func TestOverlappingRefreshPreservesNewerCache(t *testing.T) {
	for _, resource := range []string{"handoff", "routine"} {
		t.Run(resource, func(t *testing.T) {
			firstStarted := make(chan struct{})
			releaseFirst := make(chan struct{})
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"handoff_id":"h_canonical","client_request_id":"request"}`))
					return
				}
				value := "new"
				switch requests.Add(1) {
				case 1:
					close(firstStarted)
					select {
					case <-releaseFirst:
						value = "old"
					case <-r.Context().Done():
						return
					}
				case 2:
				default:
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if resource == "handoff" {
					_ = json.NewEncoder(w).Encode(contracts.Handoff{
						HandoffID: "h_canonical", Verification: &contracts.Verification{Verdict: value},
					})
				} else {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"routines": []contracts.Routine{{RoutineID: value, Version: 1}},
					})
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			daemon := handoffTestDaemon(t, NewClient(server.URL, "", 0))
			if resource == "handoff" {
				if record, _, err := daemon.SubmitLocalHandoff(ctx, contracts.HandoffOffer{ClientRequestID: "request"}); err != nil || record.Status != "accepted" {
					t.Fatalf("prime cache: record=%+v err=%v", record, err)
				}
			}
			type result struct {
				value string
				stale bool
				err   error
			}
			read := func() result {
				if resource == "handoff" {
					record, err := daemon.GetLocalHandoff(ctx, "h_canonical")
					var value string
					if record.Handoff != nil && record.Handoff.Verification != nil {
						value = record.Handoff.Verification.Verdict
					}
					return result{value, record.Stale, err}
				}
				routines, stale, err := daemon.ListLocalRoutines(ctx)
				var value string
				if len(routines) == 1 {
					value = routines[0].RoutineID
				}
				return result{value, stale, err}
			}
			check := func(label string, got result, stale bool) {
				t.Helper()
				if got.err != nil || got.value != "new" || got.stale != stale {
					t.Fatalf("%s: expected newer value with stale=%v, got %+v", label, stale, got)
				}
			}
			firstDone := make(chan result, 1)
			go func() { firstDone <- read() }()
			select {
			case <-firstStarted:
			case <-ctx.Done():
				t.Fatal("first refresh did not reach B")
			}
			check("second refresh", read(), false)
			close(releaseFirst)
			select {
			case got := <-firstDone:
				check("late first refresh", got, false)
			case <-ctx.Done():
				t.Fatal("first refresh did not complete")
			}
			check("offline read", read(), true)
		})
	}
}

func TestLocalHandoffCanonicalHashMatchesBAndPreservesInt64(t *testing.T) {
	deadline := time.Date(2026, 12, 1, 12, 0, 0, 0, time.FixedZone("plus-two", 2*60*60))
	first := contracts.HandoffOffer{
		HandoffTemplate: contracts.HandoffTemplate{
			ContractVersion: "v1", DaguDAG: "example",
			AllowedTools: []string{"b", "a"}, AllowedDestinations: []string{"y", "x"},
			AcceptanceChecks: []string{"second", "first"},
		},
		ClientRequestID: "stable-id",
		InputRefs:       []contracts.ArtifactHashRef{{URI: "z"}, {URI: "a"}},
		Deadline:        deadline,
		SuppliedMemoryRevisions: []contracts.SnapshotSource{
			{MemoryID: "z", ServerRevision: 3}, {MemoryID: "a", ServerRevision: 4},
		},
	}
	second := first
	second.HandoffTemplate = first.HandoffTemplate
	second.AllowedTools = []string{"a", "b"}
	second.AllowedDestinations = []string{"x", "y"}
	second.AcceptanceChecks = []string{"first", "second"}
	second.InputRefs = []contracts.ArtifactHashRef{{URI: "a"}, {URI: "z"}}
	second.Deadline = deadline.UTC()
	second.SuppliedMemoryRevisions = []contracts.SnapshotSource{
		{MemoryID: "a", ServerRevision: 4}, {MemoryID: "z", ServerRevision: 3},
	}
	firstHash, err := canonicalOfferHash(first)
	if err != nil {
		t.Fatal(err)
	}
	secondHash, err := canonicalOfferHash(second)
	if err != nil {
		t.Fatal(err)
	}
	if firstHash != secondHash {
		t.Fatalf("canonical hashes differ: %s != %s", firstHash, secondHash)
	}
	daemon := handoffTestDaemon(t, NewClient("http://127.0.0.1:1", "", 100*time.Millisecond))
	if _, _, err := daemon.SubmitLocalHandoff(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if _, existed, err := daemon.SubmitLocalHandoff(context.Background(), second); err != nil || !existed {
		t.Fatalf("equivalent replay: existed=%v err=%v", existed, err)
	}

	large := first
	large.ClientRequestID = "large-revision"
	large.SuppliedMemoryRevisions = []contracts.SnapshotSource{{MemoryID: "m", ServerRevision: 1<<53 + 1}}
	other := large
	other.SuppliedMemoryRevisions = []contracts.SnapshotSource{{MemoryID: "m", ServerRevision: 1<<53 + 2}}
	hashA, err := canonicalOfferHash(large)
	if err != nil {
		t.Fatal(err)
	}
	hashB, err := canonicalOfferHash(other)
	if err != nil {
		t.Fatal(err)
	}
	if hashA == hashB {
		t.Fatal("distinct int64 revisions produced the same hash")
	}
	if _, _, err := daemon.SubmitLocalHandoff(context.Background(), large); err != nil {
		t.Fatal(err)
	}
	other.ClientRequestID = large.ClientRequestID
	if _, _, err := daemon.SubmitLocalHandoff(context.Background(), other); !errors.Is(err, ErrHandoffIdempotencyMismatch) {
		t.Fatalf("expected idempotency mismatch, got %v", err)
	}

	legacy := first
	legacy.ClientRequestID = "legacy-id"
	legacyHash, err := canonicalOfferHash(legacy)
	if err != nil {
		t.Fatal(err)
	}
	state := LocalHandoffStoreState{Partitions: []LocalHandoffPartition{{
		OwnerID: "owner", DeviceID: "device", ServerURL: "http://example.test",
		Records: []LocalHandoffRecord{{ClientRequestID: legacy.ClientRequestID, Offer: legacy, RequestHash: "old-format", Status: "accepted"}},
	}}}
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(daemon.store.dir, "handoffs.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	record, existed, err := daemon.SubmitLocalHandoff(context.Background(), legacy)
	if err != nil || !existed {
		t.Fatalf("legacy replay: existed=%v err=%v", existed, err)
	}
	if record.RequestHash != legacyHash {
		t.Fatalf("hash not migrated: got %q want %q", record.RequestHash, legacyHash)
	}
}

func TestConcurrentFlushPreservesAcceptedReceipt(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondDone := make(chan struct{})
	var requests int
	var requestsMu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestsMu.Lock()
		requests++
		requestNumber := requests
		requestsMu.Unlock()
		switch requestNumber {
		case 1:
			close(firstStarted)
			<-releaseFirst
			http.Error(w, "temporary failure", http.StatusServiceUnavailable)
		case 2:
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"handoff_id":"h_winner","client_request_id":"concurrent-id"}`))
			close(secondDone)
		default:
			http.Error(w, "unexpected request", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	client := NewClient(server.URL, "", 0)
	daemon := handoffTestDaemon(t, client)
	daemon.cfg.ServerURL = server.URL
	offer := contracts.HandoffOffer{
		HandoffTemplate: contracts.HandoffTemplate{ContractVersion: "v1", DaguDAG: "example"},
		ClientRequestID: "concurrent-id",
	}
	hash, err := canonicalOfferHash(offer)
	if err != nil {
		t.Fatal(err)
	}
	state := LocalHandoffStoreState{Partitions: []LocalHandoffPartition{{
		OwnerID: "owner", DeviceID: "device", ServerURL: server.URL,
		Records: []LocalHandoffRecord{{ClientRequestID: offer.ClientRequestID, Offer: offer, RequestHash: hash, Status: "pending"}},
	}}}
	if err := daemon.store.saveHandoffs(state); err != nil {
		t.Fatal(err)
	}
	firstResult := make(chan error, 1)
	go func() {
		_, err := daemon.flushHandoff(context.Background(), offer.ClientRequestID)
		firstResult <- err
	}()
	<-firstStarted
	secondResult := make(chan error, 1)
	go func() {
		_, err := daemon.flushHandoff(context.Background(), offer.ClientRequestID)
		secondResult <- err
	}()
	<-secondDone
	if err := <-secondResult; err != nil {
		t.Fatal(err)
	}
	close(releaseFirst)
	if err := <-firstResult; err != nil {
		t.Fatalf("late flush should preserve accepted state without error: %v", err)
	}
	records, err := daemon.ListLocalHandoffs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Status != "accepted" || records[0].HandoffID != "h_winner" || records[0].LastError != "" {
		t.Fatalf("accepted receipt regressed: %+v", records)
	}
}
