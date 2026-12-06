package dagu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type runLookupTransport func(*http.Request) (*http.Response, error)

func (f runLookupTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestDaguConsumerForwardsWorkerSelectorAndConstraints(t *testing.T) {
	deadline := time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)
	action := daguTestAction(t, contracts.ConsumerConstraints{
		WorkerSelector: map[string]string{"node": "worker-xps"},
		DataPolicy:     "local_only",
		DeadlineAt:     &deadline,
	})
	wantBody := map[string]any{
		"dagRunId":       action.ActionID,
		"params":         map[string]any{"target": "release"},
		"workerSelector": map[string]any{"node": "worker-xps"},
		"dataPolicy":     "local_only",
		"deadlineAt":     deadline.Format(time.RFC3339),
	}

	for _, tc := range []struct {
		name        string
		enqueueCode int
		pollStatus  string
		pollWorker  string
		wantStatus  string
		wantWorker  string
	}{
		{"accepted", http.StatusOK, "", "", "deferred", "worker-xps"},
		{"accepted_with_poll", http.StatusOK, "succeeded", "", "succeeded", "worker-xps"},
		{"conflict", http.StatusConflict, "succeeded", "worker-windows", "succeeded", "worker-windows"},
		{"unavailable", http.StatusServiceUnavailable, "", "", "deferred", ""},
		{"poll_deferred", http.StatusOK, "deferred", "", "deferred", "worker-xps"},
		{"poll_busy", http.StatusOK, "busy", "", "deferred", "worker-xps"},
		{"poll_rejected", http.StatusOK, "rejected", "", "failed", "worker-xps"},
		{"poll_partially_succeeded", http.StatusOK, "partially_succeeded", "", "failed", "worker-xps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/build/enqueue":
					assertEnqueueBody(t, r, wantBody)
					w.WriteHeader(tc.enqueueCode)
					fmt.Fprint(w, `{"status":"queued","workerId":"worker-xps"}`)
				case tc.pollStatus != "" && r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/build/"+action.ActionID:
					fmt.Fprintf(w, `{"status":%q,"workerId":%q}`, tc.pollStatus, tc.pollWorker)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			consumer := NewConsumer(Config{
				BaseURL:     server.URL,
				PollStatus:  tc.pollStatus != "" || tc.enqueueCode == http.StatusServiceUnavailable,
				PollTimeout: 250 * time.Millisecond,
			})
			result, err := consumer.Dispatch(context.Background(), action)
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != tc.wantStatus || result.WorkerID != tc.wantWorker || result.ExternalRunID != action.ActionID {
				t.Fatalf("dispatch result = %+v, want status %q, worker %q, run ID %q", result, tc.wantStatus, tc.wantWorker, action.ActionID)
			}
		})
	}
}

func TestDaguConsumerOmitsEmptyConstraints(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{WorkerSelector: map[string]string{}})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertEnqueueBody(t, r, map[string]any{
			"dagRunId": action.ActionID,
			"params":   map[string]any{"target": "release"},
		})
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	if _, err := NewConsumer(Config{BaseURL: server.URL}).Dispatch(context.Background(), action); err != nil {
		t.Fatal(err)
	}
}

func daguTestAction(t *testing.T, constraints contracts.ConsumerConstraints) contracts.OutboxAction {
	t.Helper()
	intent := contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      "act-dagu",
		TaskID:        "task-dagu",
		Consumer:      ConsumerName,
		Operation:     "enqueue",
		Constraints:   constraints,
		Input:         json.RawMessage(`{"dag":"build","params":{"target":"release"}}`),
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	return contracts.OutboxAction{
		ActionID:  intent.ActionID,
		TaskID:    intent.TaskID,
		Consumer:  intent.Consumer,
		Operation: intent.Operation,
		Payload:   payload,
	}
}

func assertEnqueueBody(t *testing.T, r *http.Request, want map[string]any) {
	t.Helper()
	var got map[string]any
	if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
		t.Errorf("decode enqueue body: %v", err)
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("enqueue body = %#v, want %#v", got, want)
	}
}

func TestConsumerPollStatusHandlesDaguV226Envelope(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"dagRunId":"act-dagu"}`))
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"build","dagRunId":"act-dagu","status":4,"statusLabel":"succeeded","workerId":"worker-edge"}}`))
		}
	}))
	defer server.Close()

	res, err := NewConsumer(Config{
		BaseURL:      server.URL,
		PollStatus:   true,
		PollInterval: 5 * time.Millisecond,
		PollTimeout:  time.Second,
	}).Dispatch(context.Background(), action)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "succeeded" || res.WorkerID != "worker-edge" {
		t.Fatalf("result = %+v, want succeeded/worker-edge", res)
	}
}

func TestDispatchHTTP500AlreadyExistsResumesPolling(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{})
	statusCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/build/enqueue":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":"internal_error","message":"An unexpected error occurred"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/build/"+action.ActionID:
			statusCalls++
			label := "queued"
			if statusCalls >= 2 {
				label = "succeeded"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRunDetails": map[string]any{
					"dagRunId":    action.ActionID,
					"status":      4,
					"statusLabel": label,
					"workerId":    "worker-edge",
				},
			})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	consumer := NewConsumer(Config{
		BaseURL:      srv.URL,
		PollStatus:   true,
		PollInterval: 5 * time.Millisecond,
		PollTimeout:  2 * time.Second,
	})
	res, err := consumer.Dispatch(context.Background(), action)
	if err != nil {
		t.Fatalf("Dispatch() unexpected error on idempotent HTTP 500: %v", err)
	}
	if res.Status != "succeeded" || res.WorkerID != "worker-edge" {
		t.Fatalf("result = %+v, want succeeded/worker-edge", res)
	}
	if statusCalls < 2 {
		t.Fatalf("expected status probe + poll, got %d calls", statusCalls)
	}
}

func TestDispatchHTTP500DoesNotRecoverOnEmptyOrMismatchedProbe(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{})
	for _, tc := range []struct {
		name      string
		probeBody string
	}{
		{"empty_object", `{}`},
		{"mismatched_run_id", `{"dagRunDetails":{"dagRunId":"other-run-id","statusLabel":"succeeded"}}`},
		{"empty_status", fmt.Sprintf(`{"dagRunDetails":{"dagRunId":%q,"statusLabel":""}}`, action.ActionID)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/build/enqueue":
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(`{"code":"internal_error","message":"enqueue failed"}`))
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/build/"+action.ActionID:
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.probeBody))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			consumer := NewConsumer(Config{BaseURL: srv.URL, PollStatus: false})
			res, err := consumer.Dispatch(context.Background(), action)
			if err == nil {
				t.Fatalf("expected enqueue error for %s probe, got result %+v", tc.name, res)
			}
		})
	}
}

func TestDispatchRecoversExistingRunWhenWorkerSelectionFails(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{WorkerSelector: map[string]string{"node": "edge"}})
	routingErr := errors.New("selected worker is detached")
	for _, tc := range []struct {
		name, runID, status string
	}{
		{name: "completed", runID: action.ActionID, status: "succeeded"},
		{name: "pending", runID: action.ActionID, status: "queued"},
		{name: "missing"},
		{name: "mismatched", runID: "other-run", status: "succeeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := runLookupTransport(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				if r.Method != http.MethodGet || r.URL.Path != "/api/v1/dag-runs/build/"+action.ActionID {
					t.Fatalf("unexpected %s %s", r.Method, r.URL.Path)
				}
				if tc.runID == "" {
					http.NotFound(w, r)
					return w.Result(), nil
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"dagRunDetails": map[string]string{"dagRunId": tc.runID, "statusLabel": tc.status, "workerId": "edge-worker"},
				})
				return w.Result(), nil
			})
			consumer := NewConsumer(Config{
				BaseURL:    "http://dagu.example",
				HTTPClient: &http.Client{Transport: transport},
				SelectWorker: func(context.Context, map[string]string) (map[string]string, error) {
					return nil, routingErr
				},
			})
			got, err := consumer.Dispatch(context.Background(), action)
			if tc.runID != action.ActionID {
				if !errors.Is(err, routingErr) || got != nil {
					t.Fatalf("got %+v, error %v, want original routing error", got, err)
				}
				return
			}
			want := tc.status
			if want == "queued" {
				want = "deferred"
			}
			if err != nil || got == nil || got.Status != want || got.WorkerID != "edge-worker" || got.ExternalRunID != action.ActionID {
				t.Fatalf("got %+v, error %v, want %s for existing run", got, err, want)
			}
		})
	}
}

func TestDaguPollWindowTimeoutReturnsDeferredInsteadOfError(t *testing.T) {
	action := daguTestAction(t, contracts.ConsumerConstraints{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/build/enqueue":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dagRunId":"act-dagu","status":"queued"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/build/"+action.ActionID:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dagRunDetails":{"dagRunId":"act-dagu","status":1,"statusLabel":"running"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	consumer := NewConsumer(Config{
		BaseURL:      srv.URL,
		PollStatus:   true,
		PollInterval: 5 * time.Millisecond,
		PollTimeout:  25 * time.Millisecond,
	})
	res, err := consumer.Dispatch(context.Background(), action)
	if err != nil {
		t.Fatalf("expected deferred result on poll timeout, got error: %v", err)
	}
	if res == nil || res.Status != "deferred" || res.ExternalRunID != action.ActionID {
		t.Fatalf("expected deferred result preserving run ID, got %+v", res)
	}
}
