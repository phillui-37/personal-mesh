package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func companionCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func companionJSON[T any](t *testing.T, args ...string) T {
	t.Helper()
	code, stdout, stderr := companionCLI(args...)
	var result T
	if code != 0 || stderr != "" || json.Unmarshal([]byte(stdout), &result) != nil {
		t.Fatalf("%v: exit=%d stdout=%q stderr=%q", args, code, stdout, stderr)
	}
	return result
}

func companionFailure(t *testing.T, detail string, args ...string) {
	t.Helper()
	code, stdout, stderr := companionCLI(args...)
	if code == 0 || stdout != "" || !strings.Contains(stderr, detail) {
		t.Fatalf("%v: expected failure containing %q, got exit=%d stdout=%q stderr=%q", args, detail, code, stdout, stderr)
	}
}

func companionFile(t *testing.T, value any) string {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "request.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCompanionHandoffAndRoutineLifecycle(t *testing.T) {
	template := contracts.HandoffTemplate{
		ContractVersion: "1", DaguDAG: "example", AcceptanceChecks: []string{"result"},
	}
	offer := contracts.HandoffOffer{
		HandoffTemplate: template, ClientRequestID: "Request_01", TaskID: "task-1",
		Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Second),
	}
	definition := contracts.RoutineDefinition{
		Schedule: "daily 08:00", Timezone: "UTC", OverlapPolicy: "skip",
		MissedRunPolicy: "skip", DeadlineSeconds: 3600, WorkerUnavailablePolicy: "defer",
		HandoffTemplate: template,
	}
	handoff := contracts.Handoff{
		HandoffOffer: offer, HandoffID: "handoff-1", DaguRunID: "run-1", State: "accepted",
	}
	routine := contracts.Routine{RoutineDefinition: definition, RoutineID: "routine-1", Version: 1}
	var online atomic.Bool
	var deleted atomic.Bool
	var rejectedPosts atomic.Int32
	var latest atomic.Pointer[contracts.Handoff]
	latest.Store(&handoff)
	var routineCreates atomic.Int32
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !online.Load() {
			http.Error(w, "B unavailable", http.StatusServiceUnavailable)
			return
		}
		var response any
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/handoffs":
			var submitted contracts.HandoffOffer
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
				t.Errorf("B received wrong offer: %+v, %v", submitted, err)
			}
			if submitted.ClientRequestID == "rejected-id" {
				rejectedPosts.Add(1)
				http.Error(w, `{"error":"permanent rejection"}`, http.StatusUnprocessableEntity)
				return
			}
			receipt := handoff
			receipt.HandoffOffer = submitted
			if submitted.ClientRequestID == "fresh-id" {
				receipt.HandoffID = "handoff-fresh"
			}
			response = receipt
			w.WriteHeader(http.StatusCreated)
		case "GET /v1/handoffs/" + handoff.HandoffID:
			if deleted.Load() {
				http.NotFound(w, r)
				return
			}
			response = latest.Load()
		case "POST /v1/routines":
			var submitted contracts.RoutineDefinition
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil || !reflect.DeepEqual(submitted, definition) {
				t.Errorf("B received wrong routine: %+v, %v", submitted, err)
			}
			routineCreates.Add(1)
			response = routine
			w.WriteHeader(http.StatusCreated)
		case "GET /v1/routines":
			response = map[string]any{"routines": []contracts.Routine{routine}}
		default:
			t.Errorf("unexpected B request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer b.Close()
	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller"}
	daemon := companion.NewDaemon(cfg, store, companion.NewClient(b.URL, "fixture", time.Second))
	handler := companion.NewServer(daemon)
	submitStatus := make(chan int, 7)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /local/handoffs":
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			submitStatus <- rec.Code
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
		case "GET /local/handoffs", "GET /local/handoffs/" + handoff.HandoffID,
			"GET /local/handoffs/" + offer.ClientRequestID,
			"GET /local/handoffs/missing", "GET /local/routines", "POST /local/routines":
			handler.ServeHTTP(w, r)
		default:
			t.Errorf("unexpected CLI request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer local.Close()

	type routineList struct {
		Routines []contracts.Routine
		Stale    *bool
	}
	cold := companionJSON[routineList](t, "routine", "list", "--companion-url", local.URL)
	if cold.Stale == nil || !*cold.Stale || cold.Routines == nil || len(cold.Routines) != 0 {
		t.Fatalf("unexpected cold offline routine list: %+v", cold)
	}

	submit := []string{"handoff", "submit", "--companion-url", local.URL, "--file", companionFile(t, offer)}
	for range 2 {
		receipt := companionJSON[companion.LocalHandoffRecord](t, submit...)
		if receipt.Status != "pending" || receipt.ClientRequestID != offer.ClientRequestID || receipt.HandoffID != "" {
			t.Fatalf("unexpected pending receipt: %+v", receipt)
		}
	}
	list := companionJSON[struct {
		Handoffs []companion.LocalHandoffRecord
	}](t, "handoff", "list", "--companion-url", local.URL)
	if len(list.Handoffs) != 1 || list.Handoffs[0].ClientRequestID != offer.ClientRequestID {
		t.Fatalf("expected one queued handoff: %+v", list)
	}
	changed := offer
	changed.TaskID = "different-task"
	companionFailure(t, "409 Conflict", "handoff", "submit", "--companion-url", local.URL, "--file", companionFile(t, changed))

	online.Store(true)
	if err := daemon.FlushPendingHandoffs(context.Background()); err != nil {
		t.Fatal(err)
	}
	confirmed := companionJSON[companion.LocalHandoffRecord](t, submit...)
	if confirmed.Status != "accepted" || confirmed.HandoffID != handoff.HandoffID {
		t.Fatalf("unexpected confirmed receipt: %+v", confirmed)
	}
	fresh := offer
	fresh.ClientRequestID = "fresh-id"
	receipt := companionJSON[companion.LocalHandoffRecord](t, "handoff", "submit", "--companion-url", local.URL, "--file", companionFile(t, fresh))
	if receipt.Status != "accepted" || receipt.HandoffID != "handoff-fresh" {
		t.Fatalf("unexpected fresh receipt: %+v", receipt)
	}
	rejected := offer
	rejected.ClientRequestID = "rejected-id"
	rejectedFile := companionFile(t, rejected)
	companionFailure(t, "422 Unprocessable Entity", "handoff", "submit", "--companion-url", local.URL, "--file", rejectedFile)
	reopened, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	restarted := companion.NewDaemon(cfg, reopened, companion.NewClient(b.URL, "fixture", time.Second))
	restartedLocal := httptest.NewServer(companion.NewServer(restarted))
	defer restartedLocal.Close()
	companionFailure(t, "422 Unprocessable Entity", "handoff", "submit", "--companion-url", restartedLocal.URL, "--file", rejectedFile)
	if rejectedPosts.Load() != 1 {
		t.Fatalf("permanent rejection reached B %d times", rejectedPosts.Load())
	}
	for _, want := range []int{202, 200, 409, 200, 201, 422} {
		select {
		case got := <-submitStatus:
			if got != want {
				t.Fatalf("handoff submit HTTP status = %d, want %d", got, want)
			}
		default:
			t.Fatalf("missing handoff submit status %d", want)
		}
	}

	updated := handoff
	updated.Claim = &contracts.WorkerClaim{WorkerID: "worker", DaguRunID: handoff.DaguRunID}
	updated.Verification = &contracts.Verification{Verdict: "verified"}
	verifier := "caller"
	updated.VerifierDeviceID = &verifier
	latest.Store(&updated)
	type handoffDetail struct {
		Record  companion.LocalHandoffRecord
		Handoff contracts.Handoff
		Stale   *bool
	}
	detail := companionJSON[handoffDetail](t, "handoff", "get", "--companion-url", local.URL, handoff.HandoffID)
	if detail.Record.HandoffID != handoff.HandoffID || !reflect.DeepEqual(detail.Handoff, updated) ||
		detail.Record.Handoff == nil || !reflect.DeepEqual(*detail.Record.Handoff, updated) || detail.Stale == nil || *detail.Stale {
		t.Fatalf("expected refreshed receipt with separate claim and verification: %+v", detail)
	}
	companionFailure(t, "requires one handoff ID", "handoff", "get", "--companion-url", local.URL)
	companionFailure(t, "404 Not Found", "handoff", "get", "--companion-url", local.URL, "missing")
	deleted.Store(true)
	companionFailure(t, "404 Not Found", "handoff", "get", "--companion-url", local.URL, handoff.HandoffID)

	routineArgs := []string{"routine", "create", "--companion-url", local.URL, "--file", companionFile(t, definition)}
	if got := companionJSON[contracts.Routine](t, routineArgs...); !reflect.DeepEqual(got, routine) {
		t.Fatalf("created routine = %+v", got)
	}
	for _, stale := range []bool{false, true} {
		online.Store(!stale)
		list := companionJSON[routineList](t, "routine", "list", "--companion-url", local.URL)
		if list.Stale == nil || *list.Stale != stale || !reflect.DeepEqual(list.Routines, []contracts.Routine{routine}) {
			t.Fatalf("routine list (want stale=%v): %+v", stale, list)
		}
	}
	cache := filepath.Join(dir, "routines.json")
	before, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	companionFailure(t, "503 Service Unavailable", routineArgs...)
	after, err := os.ReadFile(cache)
	if err != nil || !bytes.Equal(before, after) || routineCreates.Load() != 1 {
		t.Fatalf("offline creation changed routine state: err=%v, B creates=%d", err, routineCreates.Load())
	}
	b.Close()
	cached := companionJSON[handoffDetail](t, "handoff", "get", "--companion-url", local.URL, offer.ClientRequestID)
	if cached.Stale == nil || !*cached.Stale || !reflect.DeepEqual(cached.Record, detail.Record) ||
		!reflect.DeepEqual(cached.Handoff, updated) {
		t.Fatalf("expected stale cached handoff: %+v", cached)
	}
}

func TestCompanionValidationAndTransport(t *testing.T) {
	var requests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	defer target.Close()

	for _, command := range [][]string{{"handoff", "submit"}, {"routine", "create"}} {
		for _, tc := range []struct{ body, detail string }{
			{`{`, "decode"},
			{`{"unknown":1}`, "unknown field"},
			{`{} {}`, "trailing data"},
			{`{}`, "request:"},
		} {
			path := filepath.Join(t.TempDir(), "bad.json")
			if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			companionFailure(t, tc.detail, append(command, "--companion-url", target.URL, "--file", path)...)
		}
	}
	companionFailure(t, "loopback", "handoff", "list", "--companion-url", "http://192.0.2.1")
	for _, arg := range []string{"--help", "help", "-h"} {
		code, stdout, stderr := companionCLI(arg)
		if code != 0 || !strings.Contains(stdout, "Usage") || stderr != "" {
			t.Fatalf("%s: exit=%d stdout=%q stderr=%q", arg, code, stdout, stderr)
		}
	}
	companionFailure(t, "unknown command", "invalid-command")
	companionFailure(t, "unknown command", "routine", "invalid-subcommand")
	companionFailure(t, "Usage", "--invalid")
	for _, args := range [][]string{{"handoff", "--help"}, {"routine", "create", "--help"}} {
		code, stdout, stderr := companionCLI(args...)
		if code != 0 || stdout != "" || !strings.Contains(stderr, "Usage") {
			t.Fatalf("%v: exit=%d stdout=%q stderr=%q", args, code, stdout, stderr)
		}
	}

	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/local/handoffs":
			http.Redirect(w, r, target.URL+"/api/v1/dags", http.StatusTemporaryRedirect)
		case "/local/routines":
			_, _ = w.Write([]byte(strings.Repeat(" ", 2<<20+1)))
		default:
			t.Errorf("unexpected path %s", r.URL.EscapedPath())
			http.NotFound(w, r)
		}
	}))
	defer local.Close()
	companionFailure(t, "307 Temporary Redirect (redirect refused)", "handoff", "list", "--companion-url", local.URL)
	for _, id := range []string{"..", "../", "../x", ".", "a/b", "/", "a\\b", "\\", "a%2fb", "a?b", "a#b", "a b", "a\x00b", "a\nb", strings.Repeat("a", 129)} {
		companionFailure(t, "invalid handoff ID", "handoff", "get", "--companion-url", target.URL, id)
	}
	for _, id := range []string{"", " \t"} {
		companionFailure(t, "requires one handoff ID", "handoff", "get", "--companion-url", target.URL, id)
	}
	companionFailure(t, "exceeds", "routine", "list", "--companion-url", local.URL)
	if got := requests.Load(); got != 0 {
		t.Fatalf("invalid input or redirect made %d requests to the target", got)
	}
}

func TestCompanionRequestFileLimit(t *testing.T) {
	template := contracts.HandoffTemplate{
		ContractVersion: "1", DaguDAG: "example", AcceptanceChecks: []string{"result"},
	}
	for _, tc := range []struct {
		group, action, response string
		payload                 any
	}{
		{"handoff", "submit", `{"status":"accepted","client_request_id":"request-1","handoff_id":"handoff-1"}`, contracts.HandoffOffer{
			HandoffTemplate: template, ClientRequestID: "request-1", TaskID: "task-1", Deadline: time.Now().Add(time.Hour).Truncate(time.Second),
		}},
		{"routine", "create", `{"routine_id":"routine-1","version":1}`, contracts.RoutineDefinition{
			HandoffTemplate: template, Schedule: "daily 08:00", Timezone: "UTC", OverlapPolicy: "skip",
			MissedRunPolicy: "skip", DeadlineSeconds: 3600, WorkerUnavailablePolicy: "defer",
		}},
	} {
		t.Run(tc.group, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.ContentLength != 1<<20 {
					t.Errorf("request body size = %d", r.ContentLength)
				}
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tc.response))
			}))
			defer server.Close()
			raw, err := json.Marshal(tc.payload)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "request.json")
			args := []string{tc.group, tc.action, "--companion-url", server.URL, "--file", path}
			for _, size := range []int{(1 << 20) + 1, 1 << 20} {
				body := append(raw, bytes.Repeat([]byte(" "), size-len(raw))...)
				if err := os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
				if size > 1<<20 {
					companionFailure(t, "request exceeds 1 MiB", args...)
					if requests.Load() != 0 {
						t.Fatal("oversized request reached Companion")
					}
				} else {
					companionJSON[json.RawMessage](t, args...)
					if requests.Load() != 1 {
						t.Fatal("expected exactly one request at the size limit")
					}
				}
			}
		})
	}
}

func TestCompanionResponseValidation(t *testing.T) {
	template := contracts.HandoffTemplate{
		ContractVersion: "1", DaguDAG: "example", AcceptanceChecks: []string{"result"},
	}
	offerFile := companionFile(t, contracts.HandoffOffer{
		HandoffTemplate: template, ClientRequestID: "request-1", TaskID: "task-1", Deadline: time.Now().Add(time.Hour).Truncate(time.Second),
	})
	routineFile := companionFile(t, contracts.RoutineDefinition{
		HandoffTemplate: template, Schedule: "daily 08:00", Timezone: "UTC", OverlapPolicy: "skip",
		MissedRunPolicy: "skip", DeadlineSeconds: 3600, WorkerUnavailablePolicy: "defer",
	})
	for _, tc := range []struct {
		command, body, diagnostic string
		status                    int
	}{
		{"handoff submit", `{}`, "unexpected JSON shape", 202},
		{"handoff submit", `{"client_request_id":"request-1","status":"accepted"}`, "unexpected JSON shape", 201},
		{"handoff list", `null`, "unexpected JSON shape", 200},
		{"handoff list", `{"handoffs":null}`, "unexpected JSON shape", 200},
		{"handoff list", `{"handoffs":[false]}`, "unexpected JSON shape", 200},
		{"handoff list", `{"handoffs":[null]}`, "unexpected JSON shape", 200},
		{"handoff list", `{"handoffs":[{"client_request_id":"req1","status":"bogus"}]}`, "unexpected JSON shape", 200},
		{"handoff list", `{"handoffs":[{"client_request_id":"req1","status":"accepted"}]}`, "unexpected JSON shape", 200},
		{"handoff get", `{"record":{"client_request_id":"req1","status":"accepted"},"handoff":null,"stale":false}`, "unexpected JSON shape", 200},
		{"handoff get", `{"record":{},"handoff":null}`, "unexpected JSON shape", 200},
		{"handoff get", `{"client_request_id":"request-1","status":"accepted","stale":"false"}`, "unexpected JSON shape", 200},
		{"handoff get", `{"record":{"client_request_id":"request-1","status":"accepted"},"handoff":{"handoff_id":"handoff-1"},"stale":"false"}`, "unexpected JSON shape", 200},
		{"handoff get", `{"record":{"client_request_id":"request-1","status":"accepted"},"handoff":{"handoff_id":"handoff-1"}}`, "unexpected JSON shape", 200},
		{"routine create", `{"version":1}`, "unexpected JSON shape", 201},
		{"routine list", `{"routines":[],"stale":null}`, "unexpected JSON shape", 200},
		{"routine list", `{"routines":[null],"stale":false}`, "unexpected JSON shape", 200},
		{"routine list", `{"routines":[],"stale":"true"}`, "unexpected JSON shape", 200},
		{"routine list", `{"routines":[],`, "invalid JSON", 200},
		{"routine list", " \n{\"routines\":[],\"stale\":false,\"extra\":1}\t", "", 200},
	} {
		t.Run(tc.command+"/"+tc.body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			args := append(strings.Fields(tc.command), "--companion-url", server.URL)
			switch tc.command {
			case "handoff submit":
				args = append(args, "--file", offerFile)
			case "handoff get":
				args = append(args, "request-1")
			case "routine create":
				args = append(args, "--file", routineFile)
			}
			if tc.diagnostic == "" {
				code, stdout, stderr := companionCLI(args...)
				if code != 0 || stdout != tc.body || stderr != "" {
					t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout, stderr)
				}
			} else {
				companionFailure(t, tc.diagnostic, args...)
			}
		})
	}
}

func TestCompanionEscapesAndBoundsErrorBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "failure\x1b[31m\r\x00"+strings.Repeat("\x00", 1<<20), http.StatusBadGateway)
	}))
	defer server.Close()
	code, stdout, stderr := companionCLI("routine", "list", "--companion-url", server.URL)
	if code == 0 || stdout != "" || len(stderr) > 320 ||
		!strings.Contains(stderr, "502 Bad Gateway") || !strings.Contains(stderr, `\x1b[31m\r\x00`) ||
		strings.ContainsAny(stderr, "\x1b\r\x00") {
		t.Fatalf("exit=%d stdout=%q stderr length=%d prefix=%.100q", code, stdout, len(stderr), stderr)
	}
}

func TestParseCompanionURL(t *testing.T) {
	for _, tc := range []struct {
		url  string
		want bool
	}{
		{"http://127.0.0.1", true},
		{"http://127.0.0.2", true},
		{"http://[::1]", true},
		{"http://localhost", true},
		{"http://0.0.0.0", false},
		{"http://example.com", false},
		{"http://user@127.0.0.1", false},
		{"ftp://127.0.0.1", false},
		{"http://127.0.0.1?a=1", false},
		{"http://127.0.0.1#x", false},
	} {
		t.Run(tc.url, func(t *testing.T) {
			if got, err := parseCompanionURL(tc.url); (err == nil) != tc.want || tc.want && got != tc.url {
				t.Fatalf("parseCompanionURL(%q) = %q, %v", tc.url, got, err)
			}
		})
	}
}
