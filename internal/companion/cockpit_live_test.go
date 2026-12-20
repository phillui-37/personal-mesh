package companion

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLocalTaskDetailAndDevicesProxy(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/tasks/task-42":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"task":{"id":"task-42","title":"Build mesh UI","status":"waiting_consumer","pool":"coding_standard"},"events":[{"id":"ev-1","task_id":"task-42","from_status":"new","to_status":"waiting_consumer","rationale":"delegated"}],"outbox":[{"action_id":"act-1","task_id":"task-42","consumer":"consumer.dagu","operation":"enqueue_dag","status":"delivered","attempts":1}]}`))
		case "/v1/devices":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"devices":[{"id":"worker-node-1","role":"worker","status":"busy","health":"healthy","working":1,"pending":0}],"task_nodes":{"task-42":"worker-node-1"},"total_working":1,"total_pending":0}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	daemon := NewDaemon(Config{
		OwnerID:  "owner-1",
		DeviceID: "dev-1",
		Actor:    "owner-1",
	}, store, NewClient(upstream.URL, "tok-1", 5*time.Second))
	srv := NewServer(daemon)

	// 1. Non-loopback host rejected fail-closed.
	badHost := httptest.NewRequest(http.MethodGet, "http://evil.example/local/devices", nil)
	badHost.Host = "evil.example"
	badRec := httptest.NewRecorder()
	srv.ServeHTTP(badRec, badHost)
	if badRec.Code != http.StatusForbidden {
		t.Fatalf("non-loopback /local/devices status=%d, want 403", badRec.Code)
	}

	// 2. Loopback GET /local/tasks/task-42 returns full audit detail.
	reqTask := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/local/tasks/task-42", nil)
	reqTask.Host = "127.0.0.1:43115"
	recTask := httptest.NewRecorder()
	srv.ServeHTTP(recTask, reqTask)
	if recTask.Code != http.StatusOK {
		t.Fatalf("GET /local/tasks/task-42 status=%d body=%s", recTask.Code, recTask.Body.String())
	}
	var detail TaskDetailDoc
	if err := json.Unmarshal(recTask.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Task.ID != "task-42" || len(detail.Events) != 1 || len(detail.Outbox) != 1 {
		t.Fatalf("unexpected task detail: %+v", detail)
	}

	// 3. Loopback GET /local/devices returns live device fleet.
	reqDev := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/local/devices", nil)
	reqDev.Host = "127.0.0.1:43115"
	recDev := httptest.NewRecorder()
	srv.ServeHTTP(recDev, reqDev)
	if recDev.Code != http.StatusOK {
		t.Fatalf("GET /local/devices status=%d body=%s", recDev.Code, recDev.Body.String())
	}
	var snap DeviceFleetSnapshotDoc
	if err := json.Unmarshal(recDev.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Devices) != 1 || snap.Devices[0].ID != "worker-node-1" || snap.TotalWorking != 1 || snap.TaskNodes["task-42"] != "worker-node-1" {
		t.Fatalf("unexpected devices snap: %+v", snap)
	}
}

type deviceProxyTransport func(*http.Request) (*http.Response, error)

func (f deviceProxyTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLocalControlTowerProxy(t *testing.T) {
	const payload = `{"account":"default","action":"calendar.read","domain":"personal","level":"L1"}`
	for _, tc := range []struct {
		method, endpoint, body, response string
		status                           int
	}{
		{"GET", "overview", "", `{"ops":{},"personal":{}}`, http.StatusOK},
		{"GET", "digest/preview", "", `{"personal":{},"ops":{}}`, http.StatusOK},
		{"GET", "reminders", "", `{"reminders":[],"pending_proposals":[]}`, http.StatusOK},
		{"POST", "reminders/propose", `{"title":"Walk"}`, `{"id":"remprop-1"}`, http.StatusOK},
		{"POST", "reminders/proposals/remprop-1/approve", "", `{"receipt_id":"rcpt"}`, http.StatusOK},
		{"POST", "reminders/proposals/remprop-2/reject", "{}", `{"status":"rejected"}`, http.StatusOK},
		{"POST", "reminders/rem-1/complete", "{}", `{"status":"done"}`, http.StatusOK},
		{"PUT", "privileges", payload, `{"error":"invalid level"}`, http.StatusBadRequest},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			calls := 0
			client := NewClient("http://example.org", "", time.Second)
			client.http.Transport = deviceProxyTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != tc.method || r.URL.RequestURI() != "/v1/control-tower/"+tc.endpoint {
					t.Fatalf("unexpected upstream request %s %s", r.Method, r.URL)
				}
				if tc.body != "" {
					raw, err := io.ReadAll(r.Body)
					if err != nil || string(raw) != tc.body {
						t.Fatalf("body %q, error %v", raw, err)
					}
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.response))}, nil
			})
			srv := NewServer(&Daemon{client: client})
			req := httptest.NewRequest(tc.method, "http://localhost/local/control-tower/"+tc.endpoint, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if tc.method == "PUT" {
				req.Header.Set("Origin", "https://example.org")
			} else {
				req.Host = "example.org"
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden || calls != 0 {
				t.Fatalf("local guard returned %d, upstream calls %d", rec.Code, calls)
			}
			req.Header.Del("Origin")
			req.Host = "localhost"
			rec = httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != tc.status || calls != 1 || rec.Body.String() != tc.response {
				t.Fatalf("upstream result lost: %d %s (%d calls)", rec.Code, rec.Body.String(), calls)
			}
		})
	}
}

func TestLocalManagedDevicesProxy(t *testing.T) {
	for _, tc := range []struct{ method, suffix, body string }{
		{"POST", "", "{\"device_id\":\"node\"}"}, {"PUT", "/node", "{\"name\":\"updated\"}"}, {"POST", "/node/detach", ""}, {"POST", "/node/attach", ""}, {"DELETE", "/node", ""},
	} {
		t.Run(tc.method+tc.suffix, func(t *testing.T) {
			calls := 0
			client := NewClient("http://example.org", "", time.Second)
			client.http.Transport = deviceProxyTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != tc.method || r.URL.Path != "/v1/devices/managed"+tc.suffix {
					t.Fatalf("unexpected upstream request %s %s", r.Method, r.URL.Path)
				}
				if tc.body != "" {
					raw, err := io.ReadAll(r.Body)
					if err != nil || string(raw) != tc.body {
						t.Fatalf("body %q, error %v", raw, err)
					}
				}
				return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(`{"error":"conflict"}`))}, nil
			})
			srv := NewServer(&Daemon{client: client})
			req := httptest.NewRequest(tc.method, "http://localhost/local/devices/managed"+tc.suffix, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Origin", "https://example.org")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != 403 || calls != 0 {
				t.Fatal("cross-origin mutation reached upstream")
			}
			req.Header.Del("Origin")
			rec = httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != 409 || calls != 1 || rec.Body.String() != `{"error":"conflict"}` {
				t.Fatalf("upstream result lost: %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestLocalPersonaTemplatesProxy(t *testing.T) {
	cases := []struct {
		method         string
		suffix         string
		body           string
		upstreamStatus int
		upstreamBody   string
	}{
		{http.MethodGet, "", "", http.StatusOK, `{"brief":{"last_version":1,"versions":[{"version":1,"content":"v1"}]}}`},
		{http.MethodPost, "", `{"name":"brief","content":"first"}`, http.StatusCreated, `{"last_version":1,"versions":[{"version":1,"content":"first"}]}`},
		{http.MethodGet, "/brief", "", http.StatusOK, `{"last_version":1,"versions":[{"version":1,"content":"first"}]}`},
		{http.MethodPut, "/brief", `{"content":"second"}`, http.StatusOK, `{"last_version":2,"versions":[{"version":1,"content":"first"},{"version":2,"content":"second"}]}`},
		{http.MethodPost, "/brief/versions/2/apply", `{"expected_sha256":"abc123"}`, http.StatusOK, `{"editable":true,"content":"second","sha256":"def456","bytes":6}`},
		{http.MethodDelete, "/brief/versions/2", "", http.StatusNoContent, ""},
		{http.MethodDelete, "/brief", "", http.StatusNoContent, ""},
	}
	for _, tc := range cases {
		t.Run(tc.method+tc.suffix, func(t *testing.T) {
			calls := 0
			client := NewClient("http://example.org", "tok-1", time.Second)
			client.http.Transport = deviceProxyTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Header.Get("Authorization") != "Bearer tok-1" {
					t.Fatalf("missing auth header")
				}
				if r.Method != tc.method || r.URL.Path != "/v1/persona/templates"+tc.suffix {
					t.Fatalf("unexpected upstream request %s %s", r.Method, r.URL.Path)
				}
				if tc.body != "" {
					raw, err := io.ReadAll(r.Body)
					if err != nil || string(raw) != tc.body {
						t.Fatalf("body %q, error %v", raw, err)
					}
				}
				return &http.Response{
					StatusCode: tc.upstreamStatus,
					Body:       io.NopCloser(strings.NewReader(tc.upstreamBody)),
				}, nil
			})
			srv := NewServer(&Daemon{client: client})

			// Non-loopback host rejected fail-closed.
			badHost := httptest.NewRequest(tc.method, "http://evil.example/local/persona/templates"+tc.suffix, strings.NewReader(tc.body))
			badHost.Host = "evil.example"
			badHost.Header.Set("Content-Type", "application/json")
			badRec := httptest.NewRecorder()
			srv.ServeHTTP(badRec, badHost)
			if badRec.Code != http.StatusForbidden || calls != 0 {
				t.Fatalf("non-loopback request reached upstream: status=%d calls=%d", badRec.Code, calls)
			}

			// Cross-origin mutation rejected fail-closed.
			if tc.method != http.MethodGet {
				csrf := httptest.NewRequest(tc.method, "http://localhost/local/persona/templates"+tc.suffix, strings.NewReader(tc.body))
				csrf.Header.Set("Content-Type", "application/json")
				csrf.Header.Set("Origin", "https://evil.example")
				csrfRec := httptest.NewRecorder()
				srv.ServeHTTP(csrfRec, csrf)
				if csrfRec.Code != http.StatusForbidden || calls != 0 {
					t.Fatalf("cross-origin mutation reached upstream: status=%d calls=%d", csrfRec.Code, calls)
				}
			}

			req := httptest.NewRequest(tc.method, "http://localhost/local/persona/templates"+tc.suffix, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != tc.upstreamStatus || calls != 1 || rec.Body.String() != tc.upstreamBody {
				t.Fatalf("got status=%d calls=%d body=%q, want status=%d body=%q", rec.Code, calls, rec.Body.String(), tc.upstreamStatus, tc.upstreamBody)
			}
		})
	}

	// Reject invalid version & malformed JSON without calling upstream.
	calls := 0
	client := NewClient("http://example.org", "tok-1", time.Second)
	client.http.Transport = deviceProxyTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})
	srv := NewServer(&Daemon{client: client})

	badVer := httptest.NewRequest(http.MethodDelete, "http://localhost/local/persona/templates/brief/versions/0", nil)
	badVer.Header.Set("Content-Type", "application/json")
	badVerRec := httptest.NewRecorder()
	srv.ServeHTTP(badVerRec, badVer)
	if badVerRec.Code != http.StatusBadRequest || calls != 0 {
		t.Fatalf("invalid version got %d calls=%d, want 400/0", badVerRec.Code, calls)
	}

	badJSON := httptest.NewRequest(http.MethodPost, "http://localhost/local/persona/templates", strings.NewReader(`{bad`))
	badJSON.Header.Set("Content-Type", "application/json")
	badJSONRec := httptest.NewRecorder()
	srv.ServeHTTP(badJSONRec, badJSON)
	if badJSONRec.Code != http.StatusBadRequest || calls != 0 {
		t.Fatalf("invalid json got %d calls=%d, want 400/0", badJSONRec.Code, calls)
	}
}
