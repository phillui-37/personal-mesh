package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func m4Create(t *testing.T, ledger *assistant.MemoryLedger, owner, id, body string, artifacts []contracts.ArtifactHashRef) contracts.MemoryMutationReceipt {
	t.Helper()
	receipt, err := ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: owner, DeviceID: "device-a", ClientMutationID: "create-" + id,
		Operation: contracts.MutationCreate, MemoryID: id, RecordType: contracts.ClaimRecordFact,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: body, ArtifactRefs: artifacts,
		Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	return receipt
}

func TestM4RetrievalLexicalMissAndAudit(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ledger.SetClock(func() time.Time { return now })
	_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "o1", DeviceID: "device-a", ClientMutationID: "p1-create",
		Operation: contracts.MutationCreate, MemoryID: "p1",
		RecordType: contracts.ClaimRecordPreference, Scope: "work", Subject: "layout",
		ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: "compact grid", Actor: "user",
		SourceType: "companion_explicit", Pinned: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	includeUnverified := false
	miss := contracts.MemoryRetrieveRequest{
		RequestID: "miss-space-saving-tiles", OwnerID: "o1", Purpose: "assist",
		ModelRoute: "route-a", Scope: "work", Keyword: "space-saving tiles",
		IncludeUnverified: &includeUnverified, AtTime: &now,
	}
	result, err := ledger.Retrieve(ctx, miss)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 0 || len(result.SuppliedRevisions) != 0 {
		t.Fatalf("frozen miss row returned items: %+v", result)
	}
	audits, err := ledger.ListRetrievalAudits(ctx, "o1", 1)
	if err != nil || len(audits) != 1 {
		t.Fatalf("miss audit count: audits=%+v err=%v", audits, err)
	}
	if audits[0].RequestID != miss.RequestID || audits[0].Purpose != "assist" ||
		audits[0].ModelRoute != "route-a" || len(audits[0].SuppliedRevisions) != 0 {
		t.Fatalf("miss audit mismatch: %+v", audits[0])
	}
	knownRelevance := []string{"p1"}
	returned := []string{}
	if len(result.Items) > 0 {
		returned = append(returned, result.Items[0].MemoryID)
	}
	if len(knownRelevance) != 1 || len(returned) != 0 {
		t.Fatalf("frozen recall row changed: relevant=%v returned=%v", knownRelevance, returned)
	}
}

func TestM4RetrievalOrderingBudgetAndProvenance(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ledger.SetClock(func() time.Time { return now })
	create := func(id, body string) {
		t.Helper()
		_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: "o1", DeviceID: "device-a", ClientMutationID: "create-" + id,
			Operation: contracts.MutationCreate, MemoryID: id, RecordType: contracts.ClaimRecordFact,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
			DataClass: contracts.DataClassPersonal, ContentBody: body, Actor: "user",
			SourceType: "companion_explicit",
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	create("b", "same keyword")
	create("a", "same keyword")
	create("newest", "same keyword")
	// Fixed clock makes all timestamps equal; the deterministic memory ID is the tie-break.
	request := contracts.MemoryRetrieveRequest{
		RequestID: "ordered", OwnerID: "o1", Purpose: "assist", ModelRoute: "route-a",
		Scope: "work", Keyword: "keyword", AtTime: &now, MaxItems: 2,
	}
	response, err := ledger.Retrieve(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Items) != 2 || response.Items[0].MemoryID != "newest" || response.Items[1].MemoryID != "a" {
		t.Fatalf("rank/tie ordering: %+v", response.Items)
	}
	for _, item := range response.Items {
		if item.Provenance.MemoryID != item.MemoryID ||
			item.Provenance.ServerRevision != item.ServerRevision ||
			item.Provenance.DataClass != item.DataClass {
			t.Fatalf("revision provenance mismatch: %+v", item)
		}
	}
	request.RequestID = "budget-too-small"
	request.MaxItems = 0
	request.MaxChars = 1
	response, err = ledger.Retrieve(ctx, request)
	if err != nil || len(response.Items) != 0 || len(response.SuppliedRevisions) != 0 {
		t.Fatalf("short rune budget: response=%+v err=%v", response, err)
	}
}

func TestM4EpochFenceHTTPAndRestore(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	store := assistant.NewMemoryStore()
	const token = "m4-test-token"
	server := httptest.NewServer(assistant.NewServerWithLedger(
		store, ledger, token, slog.New(slog.NewJSONHandler(io.Discard, nil)),
	))
	defer server.Close()

	epoch := ledger.LedgerEpoch()
	request := contracts.MemoryMutationRequest{
		OwnerID: "o1", DeviceID: "device-a", ClientMutationID: "current-replay",
		ExpectedLedgerEpoch: epoch, Operation: contracts.MutationCreate, MemoryID: "m1",
		RecordType: contracts.ClaimRecordFact, Scope: "work", ClaimStatus: contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
		ContentBody: "kept", Actor: "user", SourceType: "companion_explicit",
	}
	receipt, err := ledger.ApplyMutation(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := ledger.ApplyMutation(ctx, request)
	if err != nil || !replayed.Replayed || replayed.PayloadSHA256 != receipt.PayloadSHA256 {
		t.Fatalf("current epoch replay: receipt=%+v err=%v", replayed, err)
	}
	trusted, err := ledger.ExportLedger(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.VerifyRestore(ctx, trusted, nil); err != nil {
		t.Fatalf("restore verification: %v", err)
	}
	if _, err := ledger.SyncSince(ctx, "o1", "device-cursor", 0, 100, true); err != nil {
		t.Fatal(err)
	}
	ledger.RotateLedgerEpoch("epoch-after-restore")
	cursor, err := ledger.GetDeviceCursor(ctx, "o1", "device-cursor")
	if err != nil || cursor != 0 {
		t.Fatalf("cursor after epoch rotation: cursor=%d err=%v", cursor, err)
	}

	stale := request
	stale.ClientMutationID = "stale-replay"
	stale.ExpectedLedgerEpoch = epoch
	body, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest, err := http.NewRequest(http.MethodPost, server.URL+"/v1/memory/mutations", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Authorization", "Bearer "+token)
	httpRequest.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var detail map[string]string
	if err := json.NewDecoder(response.Body).Decode(&detail); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusConflict || detail["code"] != "ledger_epoch_mismatch" ||
		detail["error"] != "ledger epoch changed" || detail["ledger_epoch"] != "epoch-after-restore" {
		t.Fatalf("stale epoch response: status=%d body=%v", response.StatusCode, detail)
	}
	before, _ := ledger.ExportLedger(ctx, "o1")
	_, err = ledger.ApplyMutation(ctx, stale)
	var mismatch *assistant.LedgerEpochMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != "epoch-after-restore" {
		t.Fatalf("stale epoch error: %v", err)
	}
	after, _ := ledger.ExportLedger(ctx, "o1")
	if len(before.Revisions) != len(after.Revisions) || len(before.Receipts) != len(after.Receipts) {
		t.Fatal("stale replay caused ledger side effects")
	}
}

func TestM4RestoreRejectsLostRevisionAndOwnerMix(t *testing.T) {
	ctx := context.Background()
	source := assistant.NewMemoryLedger()
	first := m4Create(t, source, "o1", "m1", "first", nil)
	_, err := source.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "o2", DeviceID: "device-a", ClientMutationID: "interleaved-owner",
		Operation: contracts.MutationCreate, MemoryID: "other-owner", RecordType: contracts.ClaimRecordFact,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: "other", Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	second := contracts.MemoryMutationRequest{
		OwnerID: "o1", DeviceID: "device-a", ClientMutationID: "correct-m1",
		Operation: contracts.MutationCorrect, MemoryID: first.MemoryID,
		BaseRevision: first.ServerRevision, RecordType: contracts.ClaimRecordFact,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: "second",
		Actor: "user", SourceType: "companion_explicit",
	}
	if _, err := source.ApplyMutation(ctx, second); err != nil {
		t.Fatal(err)
	}
	trusted, err := source.ExportLedger(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if trusted.HeadRevision != 3 || len(trusted.Revisions) != 2 ||
		trusted.Revisions[0].ServerRevision != 1 ||
		trusted.Revisions[1].ServerRevision != 3 {
		t.Fatalf("owner export did not preserve interleaved revision gap: %+v", trusted)
	}
	if err := source.VerifyRestore(ctx, trusted, nil); err != nil {
		t.Fatalf("restore rejected valid interleaved owner revisions: %v", err)
	}
	lostInterior := assistant.NewMemoryLedger()
	m4Create(t, lostInterior, "o1", "m1", "first", nil)
	if err := lostInterior.VerifyRestore(ctx, trusted, nil); err == nil {
		t.Fatal("restore accepted a missing interior revision")
	}

	otherOwner, err := source.ExportLedger(ctx, "o2")
	if err != nil {
		t.Fatal(err)
	}
	mixedOwner := trusted
	mixedOwner.Revisions = append(append([]contracts.SharedMemoryRevision(nil), trusted.Revisions...), otherOwner.Revisions...)
	if err := source.VerifyRestore(ctx, mixedOwner, nil); err == nil {
		t.Fatal("restore accepted another owner's revision claim")
	}
}

func TestM4RestoreRejectsCorruptArtifactAndPreForgetBackup(t *testing.T) {
	ctx := context.Background()
	data := []byte("retained attachment bytes")
	sum := sha256.Sum256(data)
	ref := contracts.ArtifactHashRef{
		URI: "memory://artifact-1", SHA256: fmt.Sprintf("%x", sum), SizeBytes: int64(len(data)),
	}
	source := assistant.NewMemoryLedger()
	m4Create(t, source, "o1", "attachment", "with artifact", []contracts.ArtifactHashRef{ref})
	trusted, err := source.ExportLedger(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if err := source.VerifyRestore(ctx, trusted, nil); err == nil {
		t.Fatal("restore accepted missing artifact resolver")
	}
	badOpener := func(context.Context, contracts.ArtifactHashRef) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("corrupt"))), nil
	}
	if err := source.VerifyRestore(ctx, trusted, badOpener); err == nil {
		t.Fatal("restore accepted corrupted artifact bytes")
	}

	forgotten := assistant.NewMemoryLedger()
	created := m4Create(t, forgotten, "o1", "forgotten", "payload before forget", nil)
	preForget, err := forgotten.ExportLedger(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := forgotten.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "o1", DeviceID: "device-a", ClientMutationID: "forget-it",
		Operation: contracts.MutationForget, MemoryID: "forgotten", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	postForget, err := forgotten.ExportLedger(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if err := forgotten.VerifyRestore(ctx, preForget, nil); err == nil {
		t.Fatal("old backup preceding forget was accepted as current state")
	}
	if postForget.HeadRevision <= created.ServerRevision || len(postForget.Tombstones) != 1 {
		t.Fatalf("forget evidence missing: %+v", postForget)
	}
}
