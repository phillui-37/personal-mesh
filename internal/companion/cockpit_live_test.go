package companion

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
			_, _ = w.Write([]byte(`{"devices":[{"id":"worker-node-1","role":"worker","status":"busy","health":"healthy","working":1,"pending":0}],"total_working":1,"total_pending":0}`))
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
	if len(snap.Devices) != 1 || snap.Devices[0].ID != "worker-node-1" || snap.TotalWorking != 1 {
		t.Fatalf("unexpected devices snap: %+v", snap)
	}
}
