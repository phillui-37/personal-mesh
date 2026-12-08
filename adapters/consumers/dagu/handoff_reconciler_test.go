package dagu

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestHandoffReconcilerLookupEnqueueAndNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "dag-runs"):
			if r.URL.Path == "/api/v1/dag-runs/dag/missing" { w.WriteHeader(http.StatusNotFound); return }
			fmt.Fprint(w, `{"dag":"dag","dagRunId":"run","worker_id":"worker","status":"queued"}`)
		default:
			fmt.Fprint(w, `{"dagName":"dag","dagRunId":"run","workerId":"worker","status":"queued"}`)
		}
	}))
	defer server.Close()
	reconciler := NewHandoffReconciler(HandoffReconcilerConfig{BaseURL: server.URL})
	got, err := reconciler.Lookup(context.Background(), "dag", "run")
	if err != nil || !got.Found || got.WorkerID != "worker" || got.Status != "queued" { t.Fatalf("lookup = %+v, %v", got, err) }
	missing, err := reconciler.Lookup(context.Background(), "dag", "missing")
	if err != nil || missing.Found { t.Fatalf("missing = %+v, %v", missing, err) }
	enqueued, err := reconciler.Enqueue(context.Background(), "dag", "run", "route", contracts.HandoffOffer{})
	if err != nil || !enqueued.Found || enqueued.WorkerID != "worker" { t.Fatalf("enqueue = %+v, %v", enqueued, err) }
}

func TestHandoffReconcilerProbeUnavailableAndRedirectRefused(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/probe" { w.WriteHeader(http.StatusServiceUnavailable); return }
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer server.Close()
	reconciler := NewHandoffReconciler(HandoffReconcilerConfig{BaseURL: server.URL, ProbeURLs: map[string]string{"route": server.URL + "/probe"}})
	available, err := reconciler.Available(context.Background(), "route")
	if err != nil || available { t.Fatalf("available = %v, %v", available, err) }
	if _, err := reconciler.Lookup(context.Background(), "dag", "run"); err == nil { t.Fatal("expected redirect error") }
}

func TestHandoffReconcilerProbeFailsClosedWithoutURL(t *testing.T) {
	available, err := NewHandoffReconciler(HandoffReconcilerConfig{}).Available(context.Background(), "route")
	if err != nil || available {
		t.Fatalf("available = %v, %v; want false, nil", available, err)
	}
}

func TestHandoffReconcilerProbeUsesOnlyRouteProbeToken(t *testing.T) {
	var authorization string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	for _, tc := range []struct {
		name string
		tok  string
		want string
	}{
		{name: "no probe token", want: ""},
		{name: "explicit probe token", tok: "probe-secret", want: "Bearer probe-secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authorization = ""
			reconciler := NewHandoffReconciler(HandoffReconcilerConfig{
				BaseURL: server.URL, Token: "dagu-secret",
				ProbeURLs: map[string]string{"route": server.URL},
				ProbeTokens: map[string]string{"route": tc.tok},
			})
			available, err := reconciler.Available(context.Background(), "route")
			if err != nil || !available {
				t.Fatalf("available = %v, %v", available, err)
			}
			if authorization != tc.want {
				t.Fatalf("Authorization = %q, want %q", authorization, tc.want)
			}
		})
	}
}

func TestHandoffReconcilerRejectsMismatchedRun(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"dag":"dag","dagRunId":"other","status":"queued"}`)
	}))
	defer server.Close()
	reconciler := NewHandoffReconciler(HandoffReconcilerConfig{BaseURL: server.URL})
	if _, err := reconciler.Lookup(context.Background(), "dag", "run"); err == nil { t.Fatal("expected identity mismatch") }
}

func TestHandoffReconcilerDroppedEnqueueIsSinglePost(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		hijacker, _ := w.(http.Hijacker)
		conn, _, _ := hijacker.Hijack()
		conn.Close()
	}))
	defer server.Close()
	_, err := NewHandoffReconciler(HandoffReconcilerConfig{BaseURL: server.URL}).Enqueue(context.Background(), "dag", "run", "route", contracts.HandoffOffer{})
	if err == nil { t.Fatal("expected dropped connection error") }
	if posts.Load() != 1 { t.Fatalf("POST count = %d", posts.Load()) }
}

func TestHandoffReconcilerDaguV226WireFormat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/xps-health/enqueue":
			fmt.Fprint(w, `{"dagRunId":"h_0123456789abcdef0123456789abcdef"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/xps-health/h_0123456789abcdef0123456789abcdef":
			fmt.Fprint(w, `{"dagRunDetails":{"name":"xps-health","dagRunId":"h_0123456789abcdef0123456789abcdef","status":4,"statusLabel":"succeeded","workerId":"worker-edge"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/xps-health/h_numeric":
			fmt.Fprint(w, `{"dagRunDetails":{"name":"xps-health","dagRunId":"h_numeric","status":5,"workerId":"worker-edge"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/xps-health/h_failed":
			fmt.Fprint(w, `{"dagRunDetails":{"name":"xps-health","dagRunId":"h_failed","status":2,"statusLabel":"failed","workerId":"worker-edge","nodes":[{"step":{"name":"prepare"},"statusLabel":"succeeded"},{"step":{"name":"run tests; rm -rf /"},"statusLabel":"failed","error":"exit 1"}]}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	reconciler := NewHandoffReconciler(HandoffReconcilerConfig{BaseURL: server.URL})
	enq, err := reconciler.Enqueue(context.Background(), "xps-health", "h_0123456789abcdef0123456789abcdef", "xps", contracts.HandoffOffer{})
	if err != nil || !enq.Found || enq.Status != "queued" {
		t.Fatalf("enqueue v2.26 = %+v, %v", enq, err)
	}
	got, err := reconciler.Lookup(context.Background(), "xps-health", "h_0123456789abcdef0123456789abcdef")
	if err != nil || !got.Found || got.WorkerID != "worker-edge" || got.Status != "succeeded" {
		t.Fatalf("lookup v2.26 = %+v, %v", got, err)
	}
	num, err := reconciler.Lookup(context.Background(), "xps-health", "h_numeric")
	if err != nil || !num.Found || num.Status != "queued" {
		t.Fatalf("lookup numeric status = %+v, %v", num, err)
	}
	failed, err := reconciler.Lookup(context.Background(), "xps-health", "h_failed")
	if err != nil || !failed.Found || failed.Status != "failed" || failed.FailedStep != "run_tests_rm_-rf_/" {
		t.Fatalf("lookup failed step = %+v, %v", failed, err)
	}
}
