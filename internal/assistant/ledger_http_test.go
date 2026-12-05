package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestSharedMemoryHTTPAPI(t *testing.T) {
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	const token = "http-ledger-test-token"
	srv := assistant.NewServerWithLedger(store, ledger, token, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	doReq := func(method, path string, body any, authed bool) *http.Response {
		var r io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			r = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if authed {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Unauthenticated access must return 401.
	unauth := doReq(http.MethodGet, "/v1/memory/sync?owner_id=owner-1&device_id=device-pc", nil, false)
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", unauth.StatusCode)
	}

	// 2. Create claim -> 201 Created.
	createReq := baseCreateReq("device-pc", "http-mut-1", "Use PostgreSQL on VPS for shared memory.")
	resp1 := doReq(http.MethodPost, "/v1/memory/mutations", createReq, true)
	var rec1 contracts.MemoryMutationReceipt
	if err := json.NewDecoder(resp1.Body).Decode(&rec1); err != nil {
		t.Fatalf("decode rec1: %v", err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusCreated || rec1.ServerRevision != 1 {
		t.Fatalf("expected 201 rev=1, got status=%d rec=%+v", resp1.StatusCode, rec1)
	}

	// 3. Idempotent replay -> 200 OK with replayed=true.
	respReplay := doReq(http.MethodPost, "/v1/memory/mutations", createReq, true)
	var recReplay contracts.MemoryMutationReceipt
	_ = json.NewDecoder(respReplay.Body).Decode(&recReplay)
	respReplay.Body.Close()
	if respReplay.StatusCode != http.StatusOK || !recReplay.Replayed {
		t.Fatalf("expected 200 replayed=true, got status=%d rec=%+v", respReplay.StatusCode, recReplay)
	}

	// 4. Same mutation ID with changed payload -> 422 Unprocessable Entity.
	bad := createReq
	bad.ContentBody = "Changed payload"
	respMismatch := doReq(http.MethodPost, "/v1/memory/mutations", bad, true)
	respMismatch.Body.Close()
	if respMismatch.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on payload mismatch, got %d", respMismatch.StatusCode)
	}

	// 5. Stale base revision -> 409 Conflict.
	stale := createReq
	stale.ClientMutationID = "http-mut-2"
	stale.DeviceID = "device-mac"
	stale.Operation = contracts.MutationCorrect
	stale.MemoryID = rec1.MemoryID
	stale.BaseRevision = 99
	respConf := doReq(http.MethodPost, "/v1/memory/mutations", stale, true)
	var confRec contracts.MemoryMutationReceipt
	_ = json.NewDecoder(respConf.Body).Decode(&confRec)
	respConf.Body.Close()
	if respConf.StatusCode != http.StatusConflict || confRec.ConflictID == "" {
		t.Fatalf("expected 409 conflict with conflict_id, got status=%d rec=%+v", respConf.StatusCode, confRec)
	}

	// 6. Sync on device-mac returns revision 1.
	respSync := doReq(http.MethodGet, "/v1/memory/sync?owner_id=owner-1&device_id=device-mac&since_revision=0", nil, true)
	var syncBody contracts.MemorySyncResponse
	_ = json.NewDecoder(respSync.Body).Decode(&syncBody)
	respSync.Body.Close()
	if respSync.StatusCode != http.StatusOK || len(syncBody.Revisions) != 1 {
		t.Fatalf("expected 200 with 1 revision, got status=%d body=%+v", respSync.StatusCode, syncBody)
	}
	if syncBody.LedgerEpoch == "" || syncBody.LatestRevision != 1 {
		t.Fatalf("expected epoch and latest_revision in sync response, got %+v", syncBody)
	}

	// 7. Retrieve + audit check.
	respRet := doReq(http.MethodPost, "/v1/memory/retrieve", contracts.MemoryRetrieveRequest{
		RequestID:  "http-ret-1",
		OwnerID:    "owner-1",
		Purpose:    "chat",
		ModelRoute: "pool/local-fast",
	}, true)
	var retBody contracts.MemoryRetrieveResponse
	_ = json.NewDecoder(respRet.Body).Decode(&retBody)
	respRet.Body.Close()
	if respRet.StatusCode != http.StatusOK || len(retBody.Items) != 1 || retBody.AuditID == "" {
		t.Fatalf("expected 200 with 1 item and audit_id, got status=%d body=%+v", respRet.StatusCode, retBody)
	}

	// 8. Device outbox pull + ack.
	if _, err := ledger.EmitDeviceOutbox(context.Background(), contracts.DeviceOutboxEvent{
		EventID:     "http-routine-1",
		OwnerID:     "owner-1",
		OriginKind:  contracts.OutboxOriginRoutineResult,
		SourceLabel: "routine:morning",
		Payload:     json.RawMessage(`{"ok":true}`),
	}); err != nil {
		t.Fatalf("EmitDeviceOutbox: %v", err)
	}
	respOutbox := doReq(http.MethodGet, "/v1/devices/device-mac/outbox?owner_id=owner-1", nil, true)
	var outboxBody struct {
		Events []contracts.DeviceOutboxEvent `json:"events"`
	}
	_ = json.NewDecoder(respOutbox.Body).Decode(&outboxBody)
	respOutbox.Body.Close()
	if respOutbox.StatusCode != http.StatusOK || len(outboxBody.Events) == 0 {
		t.Fatalf("expected outbox events, got status=%d len=%d", respOutbox.StatusCode, len(outboxBody.Events))
	}
	lastSeq := outboxBody.Events[len(outboxBody.Events)-1].EventSeq
	respAck := doReq(http.MethodPost, "/v1/devices/device-mac/outbox/"+jsonNumber(lastSeq)+"/ack", map[string]string{"owner_id": "owner-1"}, true)
	respAck.Body.Close()
	if respAck.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 ack, got %d", respAck.StatusCode)
	}

	// 9. Forget -> 201 forgotten, subsequent edit -> 410 Gone.
	respForget := doReq(http.MethodPost, "/v1/memory/mutations", contracts.MemoryMutationRequest{
		OwnerID:          "owner-1",
		DeviceID:         "device-pc",
		ClientMutationID: "http-forget-1",
		Operation:        contracts.MutationForget,
		MemoryID:         rec1.MemoryID,
		Actor:            "user",
	}, true)
	respForget.Body.Close()
	if respForget.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on forget, got %d", respForget.StatusCode)
	}

	staleAfterForget := createReq
	staleAfterForget.ClientMutationID = "http-mut-after-forget"
	staleAfterForget.Operation = contracts.MutationCorrect
	staleAfterForget.MemoryID = rec1.MemoryID
	staleAfterForget.BaseRevision = 1
	respGone := doReq(http.MethodPost, "/v1/memory/mutations", staleAfterForget, true)
	respGone.Body.Close()
	if respGone.StatusCode != http.StatusGone {
		t.Fatalf("expected 410 Gone after forget, got %d", respGone.StatusCode)
	}
}

func jsonNumber(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestDeviceTokenIdentityBinding(t *testing.T) {
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	server := assistant.NewServerWithOptions(store, ledger, "", map[string]assistant.DeviceIdentity{
		"bound-device-auth-test-value": {OwnerID: "owner-bound", DeviceID: "device-bound"},
	}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ts := httptest.NewServer(server)
	defer ts.Close()

	doReq := func(method, path string, body any) *http.Response {
		var requestBody io.Reader
		if body != nil {
			data, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			requestBody = bytes.NewReader(data)
		}
		req, err := http.NewRequest(method, ts.URL+path, requestBody)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", "Bearer bound-device-auth-test-value")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		return resp
	}
	assertStatus := func(method, path string, body any, expected int) *http.Response {
		resp := doReq(method, path, body)
		if resp.StatusCode != expected {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			t.Fatalf("%s %s: expected status %d, got %d: %s", method, path, expected, resp.StatusCode, raw)
		}
		return resp
	}
	assertForbidden := func(method, path string, body any) {
		resp := assertStatus(method, path, body, http.StatusForbidden)
		var payload map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if payload["code"] != "device_identity_mismatch" {
			t.Fatalf("%s %s: expected identity mismatch code, got %#v", method, path, payload)
		}
	}

	create := baseCreateReq("device-bound", "bound-mutation-1", "Bound identity claim")
	create.OwnerID = ""
	create.DeviceID = ""
	resp := assertStatus(http.MethodPost, "/v1/memory/mutations", create, http.StatusCreated)
	var receipt contracts.MemoryMutationReceipt
	if err := json.NewDecoder(resp.Body).Decode(&receipt); err != nil {
		t.Fatalf("decode mutation receipt: %v", err)
	}
	resp.Body.Close()
	if receipt.DeviceID != "device-bound" {
		t.Fatalf("mutation did not use bound device: %+v", receipt)
	}

	spoofDevice := create
	spoofDevice.ClientMutationID = "bound-mutation-spoof-device"
	spoofDevice.DeviceID = "device-other"
	assertForbidden(http.MethodPost, "/v1/memory/mutations", spoofDevice)
	spoofOwner := create
	spoofOwner.ClientMutationID = "bound-mutation-spoof-owner"
	spoofOwner.OwnerID = "owner-other"
	assertForbidden(http.MethodPost, "/v1/memory/mutations", spoofOwner)

	syncResp := assertStatus(http.MethodGet, "/v1/memory/sync", nil, http.StatusOK)
	var syncBody contracts.MemorySyncResponse
	_ = json.NewDecoder(syncResp.Body).Decode(&syncBody)
	syncResp.Body.Close()
	if syncBody.OwnerID != "owner-bound" || syncBody.DeviceID != "device-bound" || syncBody.LedgerEpoch == "" {
		t.Fatalf("sync identity was not defaulted: %+v", syncBody)
	}
	assertForbidden(http.MethodGet, "/v1/memory/sync?owner_id=owner-other", nil)
	assertForbidden(http.MethodGet, "/v1/memory/sync?device_id=device-other", nil)

	assertStatus(http.MethodGet, "/v1/memory/claims/"+receipt.MemoryID, nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodGet, "/v1/memory/claims/"+receipt.MemoryID+"?owner_id=owner-other", nil)
	assertStatus(http.MethodGet, "/v1/memory/claims/"+receipt.MemoryID+"/revisions", nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodGet, "/v1/memory/claims/"+receipt.MemoryID+"/revisions?owner_id=owner-other", nil)

	assertStatus(http.MethodGet, "/v1/memory/conflicts", nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodGet, "/v1/memory/conflicts?owner_id=owner-other", nil)

	retrieve := contracts.MemoryRetrieveRequest{
		RequestID: "bound-retrieve-1", Purpose: "chat", ModelRoute: "pool/local-fast",
	}
	assertStatus(http.MethodPost, "/v1/memory/retrieve", retrieve, http.StatusOK).Body.Close()
	retrieve.OwnerID = "owner-other"
	assertForbidden(http.MethodPost, "/v1/memory/retrieve", retrieve)
	retrieve.OwnerID = ""
	retrieve.DeviceID = "device-other"
	assertForbidden(http.MethodPost, "/v1/memory/retrieve", retrieve)

	assertStatus(http.MethodGet, "/v1/memory/audits", nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodGet, "/v1/memory/audits?owner_id=owner-other", nil)

	event, err := ledger.EmitDeviceOutbox(context.Background(), contracts.DeviceOutboxEvent{
		EventID: "bound-outbox-event", OwnerID: "owner-bound", SourceLabel: "test",
	})
	if err != nil {
		t.Fatalf("EmitDeviceOutbox: %v", err)
	}
	assertStatus(http.MethodGet, "/v1/devices/device-bound/outbox", nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodGet, "/v1/devices/device-other/outbox", nil)
	assertForbidden(http.MethodGet, "/v1/devices/device-bound/outbox?owner_id=owner-other", nil)
	ackPath := "/v1/devices/device-bound/outbox/" + jsonNumber(event.EventSeq) + "/ack"
	assertStatus(http.MethodPost, ackPath, nil, http.StatusOK).Body.Close()
	assertForbidden(http.MethodPost, "/v1/devices/device-other/outbox/"+jsonNumber(event.EventSeq)+"/ack", nil)
	assertForbidden(http.MethodPost, ackPath+"?owner_id=owner-other", nil)
	assertForbidden(http.MethodPost, ackPath+"?owner_id=owner-bound", map[string]string{"owner_id": "owner-other"})
}

func TestDeviceTokenConfigValidation(t *testing.T) {
	valid := assistant.Config{
		ListenAddr: "127.0.0.1:14300", ModelHubURL: "http://127.0.0.1:14000",
		PollIntervalMS: 1, DispatchIntervalMS: 1, MaxOutboxAttempts: 1,
		DeviceTokens: []assistant.DeviceTokenConfig{
			{DeviceID: "device-one", OwnerID: "owner-one", TokenEnv: "DEVICE_ONE_TOKEN"},
			{DeviceID: "device-two", OwnerID: "owner-one", TokenEnv: "DEVICE_TWO_TOKEN"},
		},
	}
	valid.ApplyDefaults()
	if valid.AuthTokenEnv != "" {
		t.Fatalf("device-token-only config unexpectedly defaulted a shared auth token env: %q", valid.AuthTokenEnv)
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid device token config rejected: %v", err)
	}
	legacy := assistant.Config{}
	legacy.ApplyDefaults()
	if legacy.AuthTokenEnv == "" {
		t.Fatal("legacy single-token config lost its default auth token env")
	}
	for name, mutate := range map[string]func(*assistant.Config){
		"missing device id": func(cfg *assistant.Config) { cfg.DeviceTokens[0].DeviceID = " " },
		"missing owner id":  func(cfg *assistant.Config) { cfg.DeviceTokens[0].OwnerID = "" },
		"missing token env": func(cfg *assistant.Config) { cfg.DeviceTokens[0].TokenEnv = "" },
		"duplicate device id": func(cfg *assistant.Config) {
			cfg.DeviceTokens[1].DeviceID = " device-one "
		},
		"duplicate token env": func(cfg *assistant.Config) { cfg.DeviceTokens[1].TokenEnv = "DEVICE_ONE_TOKEN" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			cfg.DeviceTokens = append([]assistant.DeviceTokenConfig(nil), valid.DeviceTokens...)
			mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected device token config validation failure")
			}
		})
	}
}

type syncLimitLedger struct {
	*assistant.MemoryLedger
	limit int
}

func (l *syncLimitLedger) SyncSince(ctx context.Context, owner, device string, since int64, limit int, advance bool) (contracts.MemorySyncResponse, error) {
	l.limit = limit
	if limit > 1000 {
		return contracts.MemorySyncResponse{}, fmt.Errorf("unbounded sync limit %d", limit)
	}
	return l.MemoryLedger.SyncSince(ctx, owner, device, since, limit, advance)
}

func TestHTTPSyncOversizedLimit(t *testing.T) {
	ledger := &syncLimitLedger{MemoryLedger: assistant.NewMemoryLedger()}
	srv := assistant.NewServerWithLedger(assistant.NewMemoryStore(), ledger, "test-token", slog.Default())
	req := httptest.NewRequest(http.MethodGet, "/v1/memory/sync?limit=1000000000&owner_id=owner-1&device_id=device", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK || ledger.limit != 1000 {
		t.Fatalf("status=%d limit=%d body=%s", w.Code, ledger.limit, w.Body.String())
	}
}
