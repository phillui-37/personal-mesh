package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestA2ARoomHTTPAuthIsolationAndProtocol(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	ledger := NewMemoryLedger()

	// Seed a private/core claim and a public project claim.
	for _, m := range []contracts.MemoryMutationRequest{
		{
			ClientMutationID: "m-priv", OwnerID: "owner-1", DeviceID: "dev-user", Actor: "user", SourceType: "cockpit",
			Operation: contracts.MutationCreate, RecordType: contracts.ClaimRecordFact, ClaimStatus: contracts.ClaimSupported,
			Scope: "core", Subject: "private_pin", VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPersonal, AllowedPurposes: []string{"assistant_context", "a2a_room"},
			PermittedRoutes: []string{"pool/local-fast"}, ContentType: "text/plain", ContentBody: "Do not leak to A2A",
		},
		{
			ClientMutationID: "m-pub", OwnerID: "owner-1", DeviceID: "dev-user", Actor: "user", SourceType: "cockpit",
			Operation: contracts.MutationCreate, RecordType: contracts.ClaimRecordFact, ClaimStatus: contracts.ClaimSupported,
			Scope: "project:mesh", Subject: "repo_rule", VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPublic, AllowedPurposes: []string{"assistant_context", "a2a_room"},
			PermittedRoutes: []string{"pool/cloud-public"}, ContentType: "text/plain", ContentBody: "Always run go vet and go test",
		},
	} {
		if _, err := ledger.ApplyMutation(ctx, m); err != nil {
			t.Fatalf("seed mutation %s: %v", m.ClientMutationID, err)
		}
	}

	devices := map[string]DeviceIdentity{
		"tok-user":   {OwnerID: "owner-1", DeviceID: "phone-1", Role: "user"},
		"tok-worker": {OwnerID: "owner-1", DeviceID: "pc-win", Role: "worker", CodeWorker: true},
		"tok-other":  {OwnerID: "owner-2", DeviceID: "foreign-pc", Role: "worker"},
	}
	srv := NewServerWithOptions(store, ledger, "tok-operator", devices, nil)
	srv.SetA2ARoomStore(NewA2ARoomStore(nil), "owner-1")

	doReq := func(token, method, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatalf("encode body: %v", err)
			}
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// 1. Worker CANNOT create rooms (must be user or operator).
	if rec := doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms", map[string]any{
		"room_id": "worker-attempt", "title": "Not allowed",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for worker room creation, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Worker CANNOT read private memory ledger directly.
	if rec := doReq("tok-worker", http.MethodPost, "/v1/memory/retrieve", map[string]any{
		"request_id": "r1", "owner_id": "owner-1", "purpose": "assistant_context", "model_route": "pool/local-fast",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for worker on /v1/memory/retrieve, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. User (Super Agent) creates task-scoped room.
	rec := doReq("tok-user", http.MethodPost, "/v1/a2a/rooms", map[string]any{
		"room_id": "hive-1", "title": "Hive PR Review", "task_context": "Review PR #42",
		"allowed_memory_scopes": []string{"project:mesh"}, "default_ask_budget": 4,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 create room, got %d: %s", rec.Code, rec.Body.String())
	}

	// 4. Other owner's worker CANNOT see or join owner-1's room.
	if rec := doReq("tok-other", http.MethodGet, "/v1/a2a/rooms", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-owner worker, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. Worker joins room (cannot self-promote to super).
	if rec := doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/join", map[string]any{
		"agent_id": "codex-pc", "role": "super",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for worker super role promotion, got %d: %s", rec.Code, rec.Body.String())
	}
	rec = doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/join", map[string]any{
		"agent_id": "codex-pc", "role": "worker", "capabilities": []string{"go"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 join, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. Worker asks reviewer -> reviewer tries cycle back -> 409 a2a_deadlock_cycle.
	rec = doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/ask", map[string]any{
		"sender_agent": "codex-pc", "target_agent": "judge-xps", "body": "Please review lock ordering.",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 ask, got %d: %s", rec.Code, rec.Body.String())
	}
	var askRes contracts.A2APostResult
	if err := json.Unmarshal(rec.Body.Bytes(), &askRes); err != nil {
		t.Fatalf("decode askRes: %v", err)
	}
	if askRes.Message.SenderNode != "pc-win" {
		t.Fatalf("expected sender_node pinned to pc-win, got %q", askRes.Message.SenderNode)
	}

	rec = doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/ask", map[string]any{
		"sender_agent": "judge-xps", "target_agent": "codex-pc",
		"parent_ask_id": askRes.Message.AskID, "body": "Cycle back to codex?",
	})
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 deadlock cycle, got %d: %s", rec.Code, rec.Body.String())
	}

	// 7. Worker searches room-isolated memory: core forbidden (403), unscoped returns ONLY public project:mesh claim.
	if rec := doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/memory/search", map[string]any{
		"agent_id": "codex-pc", "scope": "core",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for core scope search, got %d: %s", rec.Code, rec.Body.String())
	}
	rec = doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/memory/search", map[string]any{
		"agent_id": "codex-pc", "query": "go test",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 room memory search, got %d: %s", rec.Code, rec.Body.String())
	}
	var memRes contracts.A2AMemorySearchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &memRes); err != nil {
		t.Fatalf("decode memRes: %v", err)
	}
	if len(memRes.Items) != 1 || memRes.Items[0].Subject != "repo_rule" {
		t.Fatalf("expected only repo_rule public claim, got %+v", memRes.Items)
	}

	// 8. Worker CANNOT close room; user CAN close room.
	if rec := doReq("tok-worker", http.MethodPost, "/v1/a2a/rooms/hive-1/close", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for worker close, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq("tok-user", http.MethodPost, "/v1/a2a/rooms/hive-1/close", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for user close, got %d: %s", rec.Code, rec.Body.String())
	}
}
