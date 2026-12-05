package assistant_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func baseCreateReq(deviceID, mutID, body string) contracts.MemoryMutationRequest {
	sent := time.Date(2026, 11, 26, 17, 30, 0, 0, time.FixedZone("UTC+8", 8*3600))
	return contracts.MemoryMutationRequest{
		SchemaVersion:     "1",
		OwnerID:           "owner-1",
		DeviceID:          deviceID,
		ClientMutationID:  mutID,
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordPreference,
		Scope:             "workflow",
		Subject:           "Notification tone",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		ContentBody:       body,
		Actor:             "user",
		SourceType:        "device_chat",
		SourceID:          "msg-101",
		SourceSentAt:      &sent,
		SourceTimezone:    "Asia/Hong_Kong",
	}
}

func TestSharedMemoryTwoDeviceSyncAndIdempotentRetry(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	now := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	ledger.SetClock(func() time.Time { return now })

	req := baseCreateReq("device-pc", "mut-001", "Prefer concise Chinese updates after 21:00.")
	receipt1, err := ledger.ApplyMutation(ctx, req)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
	if receipt1.Replayed || receipt1.Status != "committed" || receipt1.ServerRevision != 1 {
		t.Fatalf("unexpected receipt1: %+v", receipt1)
	}

	// Offline retry with identical (device_id, client_mutation_id) and identical payload.
	receipt2, err := ledger.ApplyMutation(ctx, req)
	if err != nil {
		t.Fatalf("idempotent retry failed: %v", err)
	}
	if !receipt2.Replayed || receipt2.MemoryID != receipt1.MemoryID || receipt2.ServerRevision != receipt1.ServerRevision {
		t.Fatalf("expected identical replayed receipt, got %+v", receipt2)
	}

	// Reusing the same (device_id, client_mutation_id) with different content must be rejected.
	altered := req
	altered.ContentBody = "Different payload under same idempotency key"
	if _, err := ledger.ApplyMutation(ctx, altered); !errors.Is(err, assistant.ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch, got %v", err)
	}

	// Second device ("device-mac") syncs from revision 0 and reads the same revision.
	syncResp, err := ledger.SyncSince(ctx, "owner-1", "device-mac", 0, 50, true)
	if err != nil {
		t.Fatalf("SyncSince failed: %v", err)
	}
	if len(syncResp.Revisions) != 1 || syncResp.CursorRevision != 1 {
		t.Fatalf("unexpected syncResp: %+v", syncResp)
	}
	if syncResp.LedgerEpoch == "" || syncResp.LatestRevision != 1 {
		t.Fatalf("expected non-empty epoch and latest_revision=1, got %+v", syncResp)
	}
	cursor, err := ledger.GetDeviceCursor(ctx, "owner-1", "device-mac")
	if err != nil || cursor != 1 {
		t.Fatalf("expected device-mac cursor=1, got %d err=%v", cursor, err)
	}
	ledger.SetLedgerEpoch("epoch-restored")
	aheadResp, err := ledger.SyncSince(ctx, "owner-1", "device-ahead", 99, 50, true)
	if err != nil || aheadResp.LedgerEpoch != "epoch-restored" || aheadResp.SinceRevision != 99 ||
		aheadResp.LatestRevision != 1 || aheadResp.CursorRevision != 1 || len(aheadResp.Revisions) != 0 {
		t.Fatalf("future cursor was not clamped or epoch not refreshed: %+v err=%v", aheadResp, err)
	}
	if cursor, err := ledger.GetDeviceCursor(ctx, "owner-1", "device-ahead"); err != nil || cursor != 0 {
		t.Fatalf("future cursor advanced stored cursor: cursor=%d err=%v", cursor, err)
	}
	if syncResp.Revisions[0].MemoryID != receipt1.MemoryID || syncResp.Revisions[0].SourceTimezone != "Asia/Hong_Kong" {
		t.Fatalf("synced revision mismatch: %+v", syncResp.Revisions[0])
	}
}

func TestSharedMemoryParallelConflictAndResolution(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()

	cReq := baseCreateReq("device-pc", "mut-create", "Use XPS worker by default.")
	r1, err := ledger.ApplyMutation(ctx, cReq)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}

	// Device A1 advances revision 1 -> 2.
	u1 := baseCreateReq("device-pc", "mut-u1", "Use XPS worker for coding tasks.")
	u1.Operation = contracts.MutationSupersede
	u1.MemoryID = r1.MemoryID
	u1.BaseRevision = r1.ServerRevision
	r2, err := ledger.ApplyMutation(ctx, u1)
	if err != nil || r2.ServerRevision != 2 {
		t.Fatalf("first update failed: r2=%+v err=%v", r2, err)
	}

	// Device A2 submits concurrent edit still referencing stale base_revision = 1 -> conflict, no silent LWW.
	u2 := baseCreateReq("device-phone", "mut-u2", "Use Mac worker for coding tasks.")
	u2.Operation = contracts.MutationCorrect
	u2.MemoryID = r1.MemoryID
	u2.BaseRevision = 1
	confReceipt, err := ledger.ApplyMutation(ctx, u2)
	if !errors.Is(err, assistant.ErrEditConflict) {
		t.Fatalf("expected ErrEditConflict, got %v", err)
	}
	if confReceipt.Status != "conflict" || confReceipt.ConflictID == "" {
		t.Fatalf("expected conflict receipt with conflict_id, got %+v", confReceipt)
	}

	// Retrying the same conflicted mutation returns the same conflict receipt idempotently.
	confRetry, err := ledger.ApplyMutation(ctx, u2)
	if !errors.Is(err, assistant.ErrEditConflict) || !confRetry.Replayed || confRetry.ConflictID != confReceipt.ConflictID {
		t.Fatalf("expected replayed conflict receipt, got %+v err=%v", confRetry, err)
	}

	// Claim must still hold Device A1's committed revision 2.
	claim, err := ledger.GetClaim(ctx, "owner-1", r1.MemoryID)
	if err != nil || claim.CurrentRevision != 2 || claim.ContentBody != "Use XPS worker for coding tasks." {
		t.Fatalf("claim was unexpectedly overwritten: %+v err=%v", claim, err)
	}

	conflicts, err := ledger.ListConflicts(ctx, "owner-1", "open")
	if err != nil || len(conflicts) != 1 || conflicts[0].ConflictID != confReceipt.ConflictID {
		t.Fatalf("expected 1 open conflict, got %+v err=%v", conflicts, err)
	}

	// Resolve conflict explicitly referencing current revision 2 and target_conflict_id.
	resReq := baseCreateReq("device-pc", "mut-resolve", "Use XPS for heavy builds, Mac for quick checks.")
	resReq.Operation = contracts.MutationConflictResolve
	resReq.MemoryID = r1.MemoryID
	resReq.BaseRevision = 2
	resReq.TargetConflictID = confReceipt.ConflictID
	resReq.ResolutionNote = "Merged both device constraints"
	r3, err := ledger.ApplyMutation(ctx, resReq)
	if err != nil || r3.ServerRevision != 3 || r3.ConflictID != confReceipt.ConflictID {
		t.Fatalf("conflict resolve failed: r3=%+v err=%v", r3, err)
	}

	openAfter, _ := ledger.ListConflicts(ctx, "owner-1", "open")
	if len(openAfter) != 0 {
		t.Fatalf("expected 0 open conflicts after resolve, got %d", len(openAfter))
	}
}

func TestSharedMemoryValidationAndSecretRejection(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()

	// 1. source_sent_at without source_timezone must fail.
	noTZ := baseCreateReq("device-pc", "mut-notz", "Valid text")
	noTZ.SourceTimezone = ""
	if _, err := ledger.ApplyMutation(ctx, noTZ); !errors.Is(err, assistant.ErrInvalidMutation) {
		t.Fatalf("expected ErrInvalidMutation when source_timezone missing, got %v", err)
	}

	// 2. LLM inference cannot self-declare user_verified.
	llmClaim := baseCreateReq("device-pc", "mut-llm", "Inferred preference")
	llmClaim.SourceType = "llm_summary"
	llmClaim.VerificationState = contracts.VerifyUserVerified
	if _, err := ledger.ApplyMutation(ctx, llmClaim); !errors.Is(err, assistant.ErrInvalidMutation) {
		t.Fatalf("expected ErrInvalidMutation for llm_summary claiming user_verified, got %v", err)
	}

	// 3. Credentials / tokens / private keys must be rejected.
	secReq := baseCreateReq("device-pc", "mut-sec", "my token is "+"sk-"+"proj-1234567890abcdefghijklmnop")
	if _, err := ledger.ApplyMutation(ctx, secReq); !errors.Is(err, assistant.ErrSecretProhibited) {
		t.Fatalf("expected ErrSecretProhibited, got %v", err)
	}

	// 4. Unknown temporal fields stay nil rather than inheriting save time.
	cleanReq := baseCreateReq("device-pc", "mut-clean", "Remind me about deployment checklist")
	cleanReq.RecordType = contracts.ClaimRecordPromise
	r, err := ledger.ApplyMutation(ctx, cleanReq)
	if err != nil {
		t.Fatalf("clean create failed: %v", err)
	}
	claim, err := ledger.GetClaim(ctx, "owner-1", r.MemoryID)
	if err != nil {
		t.Fatalf("GetClaim failed: %v", err)
	}
	if claim.EventAt != nil || claim.DueAt != nil || claim.CompletedAt != nil {
		t.Fatalf("expected unknown temporal fields to stay nil, got event=%v due=%v completed=%v",
			claim.EventAt, claim.DueAt, claim.CompletedAt)
	}
}

func TestSharedMemoryExplicitForgetScrubsContentAndPreventsResurrection(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()

	req := baseCreateReq("device-pc", "mut-secret-note", "Private medical appointment at Clinic X")
	req.DataClass = contracts.DataClassSensitive
	req.PermittedRoutes = []string{"pool/local-*"}
	r1, err := ledger.ApplyMutation(ctx, req)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}

	// Create an open conflict containing proposed text so we also verify conflicts are scrubbed on forget.
	confReq := baseCreateReq("device-mac", "mut-conf-1", "Private medical appointment at Clinic Y")
	confReq.Operation = contracts.MutationCorrect
	confReq.MemoryID = r1.MemoryID
	confReq.BaseRevision = 999 // stale/wrong base forces conflict
	_, _ = ledger.ApplyMutation(ctx, confReq)

	forgetReq := contracts.MemoryMutationRequest{
		OwnerID:          "owner-1",
		DeviceID:         "device-pc",
		ClientMutationID: "mut-forget-1",
		Operation:        contracts.MutationForget,
		MemoryID:         r1.MemoryID,
		Actor:            "user",
	}
	fRec, err := ledger.ApplyMutation(ctx, forgetReq)
	if err != nil {
		t.Fatalf("forget failed: %v", err)
	}
	if fRec.Status != "forgotten" || fRec.ServerRevision <= r1.ServerRevision {
		t.Fatalf("unexpected forget receipt: %+v", fRec)
	}

	// Claim and all historical revisions must have zero protected content left.
	claim, err := ledger.GetClaim(ctx, "owner-1", r1.MemoryID)
	if err != nil {
		t.Fatalf("GetClaim failed: %v", err)
	}
	if claim.ClaimStatus != contracts.ClaimForgotten || claim.ContentBody != "" || claim.Subject != "" || claim.ForgottenAt == nil {
		t.Fatalf("forgotten claim retained protected fields: %+v", claim)
	}
	revs, err := ledger.ListRevisions(ctx, "owner-1", r1.MemoryID)
	if err != nil {
		t.Fatalf("ListRevisions failed: %v", err)
	}
	for _, rev := range revs {
		if strings.Contains(rev.ContentBody, "Clinic") || strings.Contains(rev.Subject, "Notification") {
			t.Fatalf("historical revision %d still retained protected content: %+v", rev.ServerRevision, rev)
		}
	}

	// Sync returns minimal non-content tombstone so other devices remove local copies.
	syncResp, err := ledger.SyncSince(ctx, "owner-1", "device-mac", 0, 50, true)
	if err != nil || len(syncResp.Tombstones) != 1 || syncResp.Tombstones[0].MemoryID != r1.MemoryID {
		t.Fatalf("expected 1 tombstone in sync, got %+v err=%v", syncResp.Tombstones, err)
	}

	// Stale offline device attempting to mutate the forgotten memory must fail with ErrMemoryForgotten.
	staleEdit := baseCreateReq("device-mac", "mut-stale-resurrect", "Resurrected text")
	staleEdit.Operation = contracts.MutationCorrect
	staleEdit.MemoryID = r1.MemoryID
	staleEdit.BaseRevision = 1
	if _, err := ledger.ApplyMutation(ctx, staleEdit); !errors.Is(err, assistant.ErrMemoryForgotten) {
		t.Fatalf("expected ErrMemoryForgotten against stale mutation, got %v", err)
	}

	// Retrieval must never return forgotten claims.
	retResp, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "req-after-forget",
		OwnerID:    "owner-1",
		Purpose:    "chat",
		ModelRoute: "pool/local-fast",
		Keyword:    "Clinic",
	})
	if err != nil || len(retResp.Items) != 0 {
		t.Fatalf("expected 0 retrieved items after forget, got %+v err=%v", retResp.Items, err)
	}
}

func TestSharedMemoryBoundedRetrieveRouteGatingAndAudit(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()

	// Sensitive claim allowed only on pool/local-*.
	sens := baseCreateReq("device-pc", "mut-sens", "Local workstation SSH alias worker-edge")
	sens.Scope = "infra"
	sens.DataClass = contracts.DataClassSensitive
	sens.PermittedRoutes = []string{"pool/local-*"}
	sens.AllowedPurposes = []string{"triage", "handoff"}
	rSens, err := ledger.ApplyMutation(ctx, sens)
	if err != nil {
		t.Fatalf("create sensitive failed: %v", err)
	}

	// Personal pinned claim allowed anywhere.
	pub := baseCreateReq("device-pc", "mut-pub", "Always format tables cleanly.")
	pub.Scope = "infra"
	pub.DataClass = contracts.DataClassPersonal
	pub.Pinned = true
	rPub, err := ledger.ApplyMutation(ctx, pub)
	if err != nil {
		t.Fatalf("create personal failed: %v", err)
	}

	// Inferred unverified claim.
	inf := baseCreateReq("device-pc", "mut-inf", "User might prefer dark mode in infra tools.")
	inf.Scope = "infra"
	inf.SourceType = "assistant_inference"
	inf.ClaimStatus = contracts.ClaimInferred
	inf.VerificationState = contracts.VerifyInferred
	if _, err := ledger.ApplyMutation(ctx, inf); err != nil {
		t.Fatalf("create inferred failed: %v", err)
	}

	// 1. Cloud route with include_unverified=false: must exclude sensitive and inferred claims, returning only pinned personal claim.
	incUnverified := false
	cloudResp, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:         "req-cloud-1",
		OwnerID:           "owner-1",
		Actor:             "assistant",
		DeviceID:          "device-mac",
		Purpose:           "triage",
		ModelRoute:        "pool/cloud-default",
		Scope:             "infra",
		IncludeUnverified: &incUnverified,
		MaxItems:          10,
	})
	if err != nil {
		t.Fatalf("cloud Retrieve failed: %v", err)
	}
	if len(cloudResp.Items) != 1 || cloudResp.Items[0].MemoryID != rPub.MemoryID || cloudResp.ExcludedCount != 2 {
		t.Fatalf("unexpected cloud retrieve response: %+v", cloudResp)
	}

	// 2. Local route with purpose "triage": returns both pinned personal and sensitive claims, capped by MaxItems=1 -> pinned wins.
	localCapped, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "req-local-capped",
		OwnerID:    "owner-1",
		Purpose:    "triage",
		ModelRoute: "pool/local-fast",
		Scope:      "infra",
		MaxItems:   1,
	})
	if err != nil || len(localCapped.Items) != 1 || localCapped.Items[0].MemoryID != rPub.MemoryID {
		t.Fatalf("expected pinned item first under MaxItems=1, got %+v err=%v", localCapped, err)
	}

	// 3. Local route with MaxItems=5 includes sensitive claim and records revision IDs in audit log.
	localAll, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "req-local-all",
		OwnerID:    "owner-1",
		Purpose:    "triage",
		ModelRoute: "pool/local-strong",
		Scope:      "infra",
		MaxItems:   5,
	})
	if err != nil || len(localAll.SuppliedRevisions) != 3 {
		t.Fatalf("expected 3 items on local-strong, got %d err=%v", len(localAll.SuppliedRevisions), err)
	}
	var sawSens bool
	for _, ref := range localAll.SuppliedRevisions {
		if ref.MemoryID == rSens.MemoryID && ref.ServerRevision == rSens.ServerRevision {
			sawSens = true
		}
	}
	if !sawSens {
		t.Fatalf("expected sensitive revision in local-strong retrieval: %+v", localAll.SuppliedRevisions)
	}

	audits, err := ledger.ListRetrievalAudits(ctx, "owner-1", 10)
	if err != nil || len(audits) != 3 || audits[0].AuditID != localAll.AuditID || audits[0].ModelRoute != "pool/local-strong" {
		t.Fatalf("retrieval audits mismatch: %+v err=%v", audits, err)
	}
}

func TestDeviceOutboxPerDeviceAcks(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()

	ev, err := ledger.EmitDeviceOutbox(ctx, contracts.DeviceOutboxEvent{
		EventID:     "routine-20261126-digest",
		OwnerID:     "owner-1",
		OriginKind:  contracts.OutboxOriginRoutineResult,
		SourceLabel: "routine:daily_digest",
		Payload:     json.RawMessage(`{"summary":"2 builds passed"}`),
	})
	if err != nil || ev.EventSeq != 1 {
		t.Fatalf("EmitDeviceOutbox failed: %+v err=%v", ev, err)
	}

	// Both devices see the unacked broadcast routine result.
	pcEvents, err := ledger.PullDeviceOutbox(ctx, "owner-1", "device-pc", 0, 10, false)
	if err != nil || len(pcEvents) != 1 || pcEvents[0].OriginKind != contracts.OutboxOriginRoutineResult {
		t.Fatalf("device-pc pull failed: %+v err=%v", pcEvents, err)
	}
	if err := ledger.AckDeviceOutbox(ctx, "owner-1", "device-pc", ev.EventSeq); err != nil {
		t.Fatalf("AckDeviceOutbox failed: %v", err)
	}

	// device-pc no longer receives acked event when includeAcked=false, while device-mac still receives it.
	pcAfter, _ := ledger.PullDeviceOutbox(ctx, "owner-1", "device-pc", 0, 10, false)
	macEvents, _ := ledger.PullDeviceOutbox(ctx, "owner-1", "device-mac", 0, 10, false)
	if len(pcAfter) != 0 || len(macEvents) != 1 {
		t.Fatalf("expected independent per-device acks, got pcAfter=%d mac=%d", len(pcAfter), len(macEvents))
	}
}
