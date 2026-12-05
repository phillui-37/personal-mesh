package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const m1OwnerID = "owner-m1"

type companionNode struct {
	daemon  *companion.Daemon
	handler http.Handler
	stateDir string
	network *switchTransport
	token   string
	deviceID string
}

type switchTransport struct {
	mu                  sync.Mutex
	base                http.RoundTripper
	offline             bool
	dropNextMutationAck bool
}

func (transport *switchTransport) RoundTrip(
	request *http.Request,
) (*http.Response, error) {
	transport.mu.Lock()
	offline := transport.offline
	dropResponse := transport.dropNextMutationAck &&
		request.Method == http.MethodPost &&
		request.URL.Path == "/v1/memory/mutations"
	if dropResponse {
		transport.dropNextMutationAck = false
	}
	transport.mu.Unlock()

	if offline {
		return nil, errors.New("test network is offline")
	}
	response, err := transport.base.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	if dropResponse {
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		return nil, context.DeadlineExceeded
	}
	return response, nil
}

func (transport *switchTransport) setOffline(offline bool) {
	transport.mu.Lock()
	transport.offline = offline
	transport.mu.Unlock()
}

func (transport *switchTransport) dropNextMutationResponse() {
	transport.mu.Lock()
	transport.dropNextMutationAck = true
	transport.mu.Unlock()
}

func newM1Environment(t *testing.T) (*assistant.MemoryLedger, *httptest.Server, *companionNode, *companionNode) {
	t.Helper()

	ledger := assistant.NewMemoryLedger()
	tokens := map[string]assistant.DeviceIdentity{
		"pc-test-token":  {OwnerID: m1OwnerID, DeviceID: "device-pc"},
		"mac-test-token": {OwnerID: m1OwnerID, DeviceID: "device-mac"},
	}
	assistantHandler := assistant.NewServerWithOptions(
		nil,
		ledger,
		"",
		tokens,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	server := httptest.NewServer(assistantHandler)
	t.Cleanup(server.Close)

	pc := newCompanionNode(t, server.URL, "device-pc", "pc-test-token")
	mac := newCompanionNode(t, server.URL, "device-mac", "mac-test-token")
	return ledger, server, pc, mac
}

func newCompanionNode(
	t *testing.T,
	serverURL string,
	deviceID string,
	token string,
) *companionNode {
	t.Helper()

	stateDir := t.TempDir()
	network := &switchTransport{base: http.DefaultTransport}
	return newCompanionNodeWithState(
		t,
		serverURL,
		deviceID,
		token,
		stateDir,
		network,
	)
}

func newCompanionNodeWithState(
	t *testing.T,
	serverURL string,
	deviceID string,
	token string,
	stateDir string,
	network *switchTransport,
) *companionNode {
	t.Helper()

	store, err := companion.NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{
		ServerURL:      serverURL,
		OwnerID:        m1OwnerID,
		DeviceID:       deviceID,
		Actor:          "user",
		StateDir:       stateDir,
		SyncIntervalMS: 1000,
		HTTPTimeoutMS:  5000,
		LogLevel:       "info",
	}
	client := companion.NewClient(
		serverURL,
		token,
		0,
		&http.Client{Transport: network},
	)
	daemon := companion.NewDaemon(cfg, store, client)
	return &companionNode{
		daemon:   daemon,
		handler:  companion.NewServer(daemon),
		stateDir: stateDir,
		network:  network,
		token:    token,
		deviceID: deviceID,
	}
}

func recreateCompanionNode(t *testing.T, serverURL string, prior *companionNode) *companionNode {
	t.Helper()
	return newCompanionNodeWithState(
		t,
		serverURL,
		prior.deviceID,
		prior.token,
		prior.stateDir,
		prior.network,
	)
}

func localCall(
	t *testing.T,
	node *companionNode,
	method string,
	path string,
	body any,
) (int, []byte) {
	t.Helper()

	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		requestBody = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(method, path, requestBody)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	node.handler.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.Bytes()
}

func decodeLocal[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("decode local response: %v; body=%s", err, raw)
	}
	return result
}

func enqueueCreate(
	t *testing.T,
	node *companionNode,
	content string,
) companion.LocalOutboxItem {
	t.Helper()
	item, err := node.daemon.EnqueueMutation(contracts.MemoryMutationRequest{
		Operation:  contracts.MutationCreate,
		Scope:      "personal",
		RecordType: contracts.ClaimRecordFact,
		ContentBody: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	return item
}

func memoriesFromNode(t *testing.T, node *companionNode) []companion.MemoryView {
	t.Helper()
	status, body := localCall(t, node, http.MethodGet, "/local/memories", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /local/memories returned %d: %s", status, body)
	}
	response := decodeLocal[struct {
		Memories []companion.MemoryView `json:"memories"`
	}](t, body)
	return response.Memories
}

func syncNode(t *testing.T, node *companionNode) companion.SyncSummary {
	t.Helper()
	status, body := localCall(t, node, http.MethodPost, "/local/sync/now", nil)
	if status != http.StatusOK {
		t.Fatalf("POST /local/sync/now returned %d: %s", status, body)
	}
	return decodeLocal[companion.SyncSummary](t, body)
}

func TestM1OfflineWriteRestartAndCrossDeviceSync(t *testing.T) {
	_, server, pc, mac := newM1Environment(t)
	pc.network.setOffline(true)

	status, body := localCall(t, pc, http.MethodPost, "/local/memories", map[string]any{
		"operation":   contracts.MutationCreate,
		"scope":       "personal",
		"record_type": contracts.ClaimRecordFact,
		"content_body": "offline note",
	})
	if status != http.StatusAccepted {
		t.Fatalf("offline create returned %d: %s", status, body)
	}
	pending := memoriesFromNode(t, pc)
	if len(pending) != 1 || pending[0].SyncState != "pending_sync" {
		t.Fatalf("offline memory state: %+v", pending)
	}

	pc = recreateCompanionNode(t, server.URL, pc)
	pending = memoriesFromNode(t, pc)
	if len(pending) != 1 || pending[0].SyncState != "pending_sync" {
		t.Fatalf("restarted memory state: %+v", pending)
	}
	pc.network.setOffline(false)
	summary := syncNode(t, pc)
	if summary.PushedCount != 1 {
		t.Fatalf("flush summary: %+v", summary)
	}
	syncNode(t, mac)

	pcMemories := memoriesFromNode(t, pc)
	macMemories := memoriesFromNode(t, mac)
	if len(pcMemories) != 1 || len(macMemories) != 1 {
		t.Fatalf("device memories: pc=%+v mac=%+v", pcMemories, macMemories)
	}
	if pcMemories[0].MemoryID != macMemories[0].MemoryID ||
		pcMemories[0].CurrentRevision != macMemories[0].CurrentRevision ||
		macMemories[0].ContentBody != "offline note" {
		t.Fatalf("devices did not converge: pc=%+v mac=%+v", pcMemories[0], macMemories[0])
	}

	spoof := contracts.MemoryMutationRequest{
		OwnerID:           m1OwnerID,
		DeviceID:          "device-mac",
		ClientMutationID:  "spoofed-device-request",
		Operation:         contracts.MutationCreate,
		MemoryID:          "mem-spoofed",
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "personal",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		ContentBody:       "spoof attempt",
		Actor:             "user",
		SourceType:        "companion_explicit",
	}
	encoded, err := json.Marshal(spoof)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(
		http.MethodPost,
		server.URL+"/v1/memory/mutations",
		bytes.NewReader(encoded),
	)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+pc.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("device token spoof status %d, want 403", response.StatusCode)
	}
}

func TestM1TimeoutAfterCommitReplaysIdempotently(t *testing.T) {
	ledger, _, pc, _ := newM1Environment(t)
	item := enqueueCreate(t, pc, "commit once")
	pc.network.dropNextMutationResponse()

	if _, err := pc.daemon.SyncNow(context.Background()); err == nil {
		t.Fatal("expected transport timeout after commit")
	}
	pending := memoriesFromNode(t, pc)
	if len(pending) != 1 || pending[0].SyncState != "pending_sync" {
		t.Fatalf("timeout should retain pending item: %+v", pending)
	}

	summary, err := pc.daemon.SyncNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if summary.ReplayedCount != 1 {
		t.Fatalf("retry summary: %+v", summary)
	}
	revisions, err := ledger.ListRevisions(context.Background(), m1OwnerID, item.Request.MemoryID)
	if err != nil {
		t.Fatal(err)
	}
	if len(revisions) != 1 || revisions[0].ClientMutationID != item.ClientMutationID {
		t.Fatalf("expected exactly one committed revision, got %+v", revisions)
	}
}

func TestM1ConcurrentEditsResolveAndConverge(t *testing.T) {
	_, _, pc, mac := newM1Environment(t)
	created := enqueueCreate(t, pc, "shared initial")
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	baseRevision := memoriesFromNode(t, mac)[0].CurrentRevision

	pc.network.setOffline(true)
	mac.network.setOffline(true)
	for _, edit := range []struct {
		node    *companionNode
		content string
	}{
		{node: pc, content: "pc edit"},
		{node: mac, content: "mac edit"},
	} {
		_, err := edit.node.daemon.EnqueueMutation(contracts.MemoryMutationRequest{
			Operation:         contracts.MutationCorrect,
			MemoryID:          created.Request.MemoryID,
			BaseRevision:      baseRevision,
			RecordType:        contracts.ClaimRecordFact,
			Scope:             "personal",
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			DataClass:         contracts.DataClassPersonal,
			ContentBody:       edit.content,
			SourceType:        "companion_explicit",
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	pc.network.setOffline(false)
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	mac.network.setOffline(false)
	summary, err := mac.daemon.SyncNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if summary.ConflictCount != 1 {
		t.Fatalf("mac conflict summary: %+v", summary)
	}
	conflicts, err := mac.daemon.ListConflicts()
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 1 || conflicts[0].ServerClaim == nil ||
		conflicts[0].ProposedPayload.ContentBody != "mac edit" {
		t.Fatalf("conflict details: %+v", conflicts)
	}

	status, body := localCall(
		t,
		mac,
		http.MethodPost,
		"/local/conflicts/"+conflicts[0].Conflict.ConflictID+"/resolve",
		companion.ConflictResolveRequest{
			ContentBody:    "resolved content",
			ResolutionNote: "explicit merge",
		},
	)
	if status != http.StatusOK {
		t.Fatalf("resolve returned %d: %s", status, body)
	}
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	pcMemory := memoriesFromNode(t, pc)[0]
	macMemory := memoriesFromNode(t, mac)[0]
	if pcMemory.ContentBody != "resolved content" ||
		macMemory.ContentBody != "resolved content" ||
		pcMemory.CurrentRevision != macMemory.CurrentRevision {
		t.Fatalf("resolved claims diverged: pc=%+v mac=%+v", pcMemory, macMemory)
	}
	pcConflicts, err := pc.daemon.ListConflicts()
	if err != nil {
		t.Fatal(err)
	}
	macConflicts, err := mac.daemon.ListConflicts()
	if err != nil {
		t.Fatal(err)
	}
	if len(pcConflicts) != 0 || len(macConflicts) != 0 {
		t.Fatalf("open conflicts remain: pc=%+v mac=%+v", pcConflicts, macConflicts)
	}
}

func TestM1ForgetRejectsStaleEditAndWipesLocalContent(t *testing.T) {
	ledger, _, pc, mac := newM1Environment(t)
	created := enqueueCreate(t, pc, "must be erased")
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	baseRevision := memoriesFromNode(t, mac)[0].CurrentRevision

	mac.network.setOffline(true)
	stale, err := mac.daemon.EnqueueMutation(contracts.MemoryMutationRequest{
		Operation:         contracts.MutationCorrect,
		MemoryID:          created.Request.MemoryID,
		BaseRevision:      baseRevision,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "personal",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		ContentBody:       "stale content",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = pc.daemon.EnqueueMutation(contracts.MemoryMutationRequest{
		Operation: contracts.MutationForget,
		MemoryID:  created.Request.MemoryID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}

	mac.network.setOffline(false)
	summary, err := mac.daemon.SyncNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if summary.ForgottenRejectedCount != 1 {
		t.Fatalf("stale edit result: %+v", summary)
	}
	items, err := mac.daemon.ListMemories()
	if err != nil {
		t.Fatal(err)
	}
	for _, memory := range items {
		if memory.MemoryID == stale.Request.MemoryID {
			t.Fatalf("forgotten memory remained locally visible: %+v", memory)
		}
	}

	cacheData, err := os.ReadFile(filepath.Join(mac.stateDir, "cache.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cache companion.DisposableCache
	if err := json.Unmarshal(cacheData, &cache); err != nil {
		t.Fatal(err)
	}
	if _, exists := cache.Claims[created.Request.MemoryID]; exists {
		t.Fatalf("cache.json retained forgotten claim: %s", cacheData)
	}
	if bytes.Contains(cacheData, []byte("must be erased")) ||
		bytes.Contains(cacheData, []byte("stale content")) {
		t.Fatalf("cache.json retained forgotten content: %s", cacheData)
	}
	outbox, err := macStoreItems(t, mac)
	if err != nil {
		t.Fatal(err)
	}
	for _, queued := range outbox {
		if queued.Request.MemoryID == created.Request.MemoryID {
			t.Fatalf("outbox retained stale forgotten mutation: %+v", queued)
		}
	}
	response, err := ledger.SyncSince(
		context.Background(),
		m1OwnerID,
		"device-mac",
		0,
		100,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Tombstones) != 1 ||
		response.Tombstones[0].MemoryID != created.Request.MemoryID {
		t.Fatalf("server tombstones: %+v", response.Tombstones)
	}
}

func TestM1CandidatePromotionAndIndependentOutboxAcks(t *testing.T) {
	ledger, _, pc, mac := newM1Environment(t)
	candidate, err := pc.daemon.AddCandidate(companion.CandidateCard{
		RecordType: contracts.ClaimRecordFact,
		Scope:      "personal",
		ContentBody: "candidate fact",
		DataClass:  contracts.DataClassPersonal,
		SourceType: "assistant_inference",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	pcRevisions, err := ledger.SyncSince(
		context.Background(),
		m1OwnerID,
		"device-pc",
		0,
		100,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(pcRevisions.Revisions) != 0 || len(memoriesFromNode(t, mac)) != 0 {
		t.Fatal("inferred candidate reached the shared ledger before confirmation")
	}

	status, body := localCall(
		t,
		pc,
		http.MethodPost,
		"/local/candidates/"+candidate.CandidateID+"/confirm?sync=true",
		nil,
	)
	if status != http.StatusOK {
		t.Fatalf("candidate confirmation returned %d: %s", status, body)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	confirmed := memoriesFromNode(t, mac)
	if len(confirmed) != 1 ||
		confirmed[0].VerificationState != contracts.VerifyUserVerified {
		t.Fatalf("confirmed candidate claim: %+v", confirmed)
	}

	event, err := ledger.EmitDeviceOutbox(
		context.Background(),
		contracts.DeviceOutboxEvent{
			EventID:    "m1-routine-result",
			OwnerID:    m1OwnerID,
			OriginKind: contracts.OutboxOriginRoutineResult,
			SourceLabel: "routine_result",
			Payload:    json.RawMessage(`{"result":"ready"}`),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertUnreadEvent(t, pc, event.EventSeq, true)
	assertUnreadEvent(t, mac, event.EventSeq, true)

	status, body = localCall(
		t,
		pc,
		http.MethodPost,
		"/local/outbox/"+strconv.FormatInt(event.EventSeq, 10)+"/ack",
		nil,
	)
	if status != http.StatusOK {
		t.Fatalf("pc ack returned %d: %s", status, body)
	}
	assertUnreadEvent(t, pc, event.EventSeq, false)
	assertUnreadEvent(t, mac, event.EventSeq, true)

	status, body = localCall(
		t,
		mac,
		http.MethodPost,
		"/local/outbox/"+strconv.FormatInt(event.EventSeq, 10)+"/ack",
		nil,
	)
	if status != http.StatusOK {
		t.Fatalf("mac ack returned %d: %s", status, body)
	}
	assertUnreadEvent(t, mac, event.EventSeq, false)
}

func TestM1LedgerEpochChangeRebuildsDisposableCache(t *testing.T) {
	ledger, _, pc, mac := newM1Environment(t)
	enqueueCreate(t, pc, "survives cache rebuild")
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	before, err := ledger.ListRevisions(
		context.Background(),
		m1OwnerID,
		memoriesFromNode(t, mac)[0].MemoryID,
	)
	if err != nil {
		t.Fatal(err)
	}

	ledger.SetLedgerEpoch("epoch-restored-2")
	summary := syncNode(t, mac)
	if !summary.CacheRebuilt {
		t.Fatalf("epoch change did not rebuild cache: %+v", summary)
	}
	status, err := mac.daemon.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.LedgerEpoch != "epoch-restored-2" || status.CursorRevision != 1 {
		t.Fatalf("rebuilt status: %+v", status)
	}
	after, err := ledger.ListRevisions(
		context.Background(),
		m1OwnerID,
		memoriesFromNode(t, mac)[0].MemoryID,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) || len(after) != 1 {
		t.Fatalf("cache rebuild changed B revisions: before=%+v after=%+v", before, after)
	}
}

func macStoreItems(t *testing.T, node *companionNode) ([]companion.LocalOutboxItem, error) {
	t.Helper()
	store, err := companion.NewLocalStore(node.stateDir)
	if err != nil {
		return nil, err
	}
	return store.LoadOutbox()
}

func assertUnreadEvent(t *testing.T, node *companionNode, sequence int64, unread bool) {
	t.Helper()
	status, body := localCall(t, node, http.MethodGet, "/local/outbox", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /local/outbox returned %d: %s", status, body)
	}
	response := decodeLocal[struct {
		Events []contracts.DeviceOutboxEvent `json:"events"`
	}](t, body)
	for _, event := range response.Events {
		if event.EventSeq == sequence {
			if event.Acked == unread {
				t.Fatalf("event %d acked=%t, want unread=%t", sequence, event.Acked, unread)
			}
			if event.SourceLabel == "" {
				t.Fatalf("event %d has no source label", sequence)
			}
			return
		}
	}
	if unread {
		t.Fatalf("event %d not found in local outbox", sequence)
	}
}
