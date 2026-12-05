package assistant_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func TestServerDevicesEndpointAuthAndSnapshot(t *testing.T) {
	store := assistant.NewMemoryStore()
	tokens := map[string]assistant.DeviceIdentity{
		"owner-tok": {OwnerID: "owner-1", DeviceID: "workstation-1", Role: "user"},
		"other-tok": {OwnerID: "owner-2", DeviceID: "other-dev", Role: "user"},
	}
	srv := assistant.NewServerWithOptions(store, assistant.NewMemoryLedger(), "", tokens, logging.NewJSONLogger(io.Discard, 0))
	srv.SetDeviceStatusProvider(func(_ context.Context) (assistant.DeviceFleetSnapshot, error) {
		return assistant.DeviceFleetSnapshot{
			CheckedAt:    time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC),
			TotalWorking: 1,
			TotalPending: 2,
			Devices: []assistant.DeviceInfo{{
				ID:      "worker-alpha",
				Role:    "worker",
				Status:  assistant.DeviceBusy,
				Health:  "healthy",
				Working: 1,
				Pending: 0,
			}},
		}, nil
	}, "owner-1")

	// 1. Non-owner token must fail closed with 403.
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/devices", nil)
	reqOther.Header.Set("Authorization", "Bearer other-tok")
	recOther := httptest.NewRecorder()
	srv.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusForbidden {
		t.Fatalf("non-owner GET /v1/devices status=%d, want 403", recOther.Code)
	}

	// 2. Authorized single owner receives live fleet snapshot.
	reqOK := httptest.NewRequest(http.MethodGet, "/v1/devices", nil)
	reqOK.Header.Set("Authorization", "Bearer owner-tok")
	recOK := httptest.NewRecorder()
	srv.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("owner GET /v1/devices status=%d body=%s", recOK.Code, recOK.Body.String())
	}
	var snap assistant.DeviceFleetSnapshot
	if err := json.Unmarshal(recOK.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Devices) != 1 || snap.Devices[0].ID != "worker-alpha" || snap.TotalWorking != 1 || snap.TotalPending != 2 {
		t.Fatalf("unexpected devices snapshot: %+v", snap)
	}

	// 3. Two-owner task audit trace isolation: other-tok MUST receive 403 on GET /v1/tasks/{id}.
	reqTaskDenied := httptest.NewRequest(http.MethodGet, "/v1/tasks/task-secret-1", nil)
	reqTaskDenied.Header.Set("Authorization", "Bearer other-tok")
	recTaskDenied := httptest.NewRecorder()
	srv.ServeHTTP(recTaskDenied, reqTaskDenied)
	if recTaskDenied.Code != http.StatusForbidden {
		t.Fatalf("non-owner GET /v1/tasks/{id} status=%d, want 403", recTaskDenied.Code)
	}
}
