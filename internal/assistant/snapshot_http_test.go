package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestSnapshotHTTPRoutesAndRoleSeparation(t *testing.T) {
	ledger := assistant.NewMemoryLedger()
	server := assistant.NewServerWithOptions(
		assistant.NewMemoryStore(),
		ledger,
		"",
		map[string]assistant.DeviceIdentity{
			"user-token":   {OwnerID: "owner-a", DeviceID: "device-a", Role: "user"},
			"worker-token": {OwnerID: "owner-a", DeviceID: "device-worker", Role: "worker"},
		},
		nil,
	)
	ts := httptest.NewServer(server)
	defer ts.Close()

	request := func(method, path, token string, body any) *http.Response {
		t.Helper()
		var reader io.Reader
		if body != nil {
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(encoded)
		}
		req, err := http.NewRequest(method, ts.URL+path, reader)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	for _, route := range []struct {
		method, path string
		body         any
		token        string
		want         int
	}{
		{http.MethodGet, "/v1/snapshot", nil, "user-token", http.StatusOK},
		{http.MethodGet, "/v1/snapshot/aspect-proposals", nil, "user-token", http.StatusOK},
		{http.MethodGet, "/v1/snapshot/digests", nil, "user-token", http.StatusOK},
		{http.MethodPost, "/v1/snapshot/digests/publish", nil, "user-token", http.StatusForbidden},
		{http.MethodPost, "/v1/snapshot/digests/publish", nil, "worker-token", http.StatusOK},
		{http.MethodGet, "/v1/turns/t1/trace", nil, "user-token", http.StatusNotFound},
		{http.MethodPost, "/v1/snapshot/compile", contracts.CompileRequest{OwnerID: "owner-a", DeviceID: "device-a"}, "user-token", http.StatusForbidden},
		{http.MethodPost, "/v1/turns/t1/manifest", contracts.TurnContextManifest{OwnerID: "owner-a", DeviceID: "device-a", TurnID: "t1"}, "user-token", http.StatusForbidden},
		{http.MethodPost, "/v1/snapshot/aspect-proposals/p1", contracts.AspectDecision{}, "worker-token", http.StatusForbidden},
		{http.MethodPost, "/v1/snapshot/slots/s1/decision", contracts.SlotDecision{}, "worker-token", http.StatusForbidden},
		{http.MethodPost, "/v1/snapshot/rollback", contracts.RollbackRequest{}, "worker-token", http.StatusForbidden},
	} {
		resp := request(route.method, route.path, route.token, route.body)
		payload, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != route.want {
			t.Errorf("%s %s: got %d want %d: %s", route.method, route.path, resp.StatusCode, route.want, payload)
		}
		if resp.StatusCode == http.StatusForbidden && !bytes.Contains(payload, []byte(`"code":"forbidden"`)) {
			t.Errorf("%s %s: missing forbidden error code: %s", route.method, route.path, payload)
		}
	}

	legacy := assistant.NewServerWithOptions(assistant.NewMemoryStore(), ledger, "shared-token", nil, nil)
	legacyServer := httptest.NewServer(legacy)
	defer legacyServer.Close()
	for _, path := range []string{"/v1/snapshot/compile", "/v1/snapshot/rollback"} {
		req, err := http.NewRequest(http.MethodPost, legacyServer.URL+path, bytes.NewReader([]byte(`{}`)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer shared-token")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		payload, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden ||
			!bytes.Contains(payload, []byte(`"code":"forbidden"`)) ||
			!bytes.Contains(payload, []byte("explicit device role binding required")) {
			t.Errorf("%s: got %d %s", path, resp.StatusCode, payload)
		}
	}
}

func TestSnapshotNormalizeTaskTags(t *testing.T) {
	got := assistant.NormalizeTaskTags([]string{" Daily, WORK, ", "work,Core", "", "daily"})
	if !slices.Equal(got, []string{"daily", "work", "core"}) {
		t.Fatalf("normalized tags = %v", got)
	}
}

func TestSnapshotHTTPTaskTagRouting(t *testing.T) {
	state := routingSnapshotState()
	store, _ := newSingleConnSnapshotStore(t, state)
	server := assistant.NewServerWithOptions(assistant.NewMemoryStore(), store, "",
		map[string]assistant.DeviceIdentity{"token": {OwnerID: "owner", DeviceID: "device", Role: "user"}}, nil)
	check := func(query string, status int, want ...string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/memory/snapshot?purpose=chat&model_route=route&"+query, nil)
		req.Header.Set("Authorization", "Bearer token")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s = %d: %s", query, rec.Code, rec.Body.String())
		}
		if status != http.StatusOK {
			return
		}
		var snapshot contracts.UserSnapshot
		if err := json.Unmarshal(rec.Body.Bytes(), &snapshot); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, slot := range snapshot.Slots {
			ids = append(ids, slot.SlotID)
		}
		if !slices.Equal(ids, want) {
			t.Errorf("%s slots = %v, want %v", query, ids, want)
		}
	}
	check("task_tags=work", 200, "core", "work")
	check("task_tags=personal-dev", 200, "core", "personal_dev")
	check("task_tags=personal+dev&task_tags=personal_dev", 200, "core", "personal_dev")
	check("task_tags=work,daily", 200, "core")
	check("task_tags=work&task_tags=daily", 200, "core")
	check("task_tags=unknown_tag", 200, "core")
	check("aspect=daily&role=work&task_tags=work", 200, "core", "daily")
	check("aspect=unregistered&task_tags=work", 404)
	check("role=work", 200, "core", "work")
	check("task_tags=finance", 200, "core")

	state.proposalAspect = "finance"
	state.proposalSources = []byte(`[{"memory_id":"proposal-source","server_revision":1}]`)
	_, err := store.DecideAspect(context.Background(), contracts.AspectDecision{
		Write: write("owner", "confirm-finance", 1), ProposalID: "p", Decision: "confirm",
	})
	if err != nil {
		t.Fatal(err)
	}
	state.slots[state.head] = state.slots[1]
	check("task_tags=finance", 200, "core", "finance")
}
