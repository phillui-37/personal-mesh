package assistant_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestSQLiteLedgerParityConflictsIdempotencyAndForget(t *testing.T) {
	ctx := context.Background()
	db, dialect, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "parity.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if dialect != assistant.DialectSQLite {
		t.Fatalf("expected sqlite dialect, got %s", dialect)
	}
	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Create claim and verify idempotent replay + idempotency payload mismatch.
	createReq := contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "mut-parity-1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "work",
		Subject:           "Release cadence",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		ContentBody:       "Weekly on Fridays",
		Actor:             "owner-1",
		SourceType:        "companion_explicit",
	}
	rec1, err := ledger.ApplyMutation(ctx, createReq)
	if err != nil || rec1.Replayed || rec1.ServerRevision <= 0 {
		t.Fatalf("create failed: rec=%+v err=%v", rec1, err)
	}
	replay, err := ledger.ApplyMutation(ctx, createReq)
	if err != nil || !replay.Replayed || replay.ServerRevision != rec1.ServerRevision {
		t.Fatalf("idempotent replay failed: rec=%+v err=%v", replay, err)
	}
	mismatch := createReq
	mismatch.ContentBody = "Mutated payload under same mutation ID"
	if _, err := ledger.ApplyMutation(ctx, mismatch); !errors.Is(err, assistant.ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch, got %v", err)
	}

	// 2. Update from dev-1, then stale concurrent edit from dev-2 -> ErrEditConflict preserved.
	updReq := createReq
	updReq.ClientMutationID = "mut-parity-2"
	updReq.Operation = contracts.MutationCorrect
	updReq.MemoryID = rec1.MemoryID
	updReq.BaseRevision = rec1.ServerRevision
	updReq.ContentBody = "Bi-weekly on Fridays"
	rec2, err := ledger.ApplyMutation(ctx, updReq)
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}

	staleReq := updReq
	staleReq.DeviceID = "dev-2"
	staleReq.ClientMutationID = "mut-parity-stale"
	staleReq.BaseRevision = rec1.ServerRevision // stale!
	staleReq.ContentBody = "Daily at noon"
	conflictRec, err := ledger.ApplyMutation(ctx, staleReq)
	if !errors.Is(err, assistant.ErrEditConflict) || conflictRec.ConflictID == "" {
		t.Fatalf("expected ErrEditConflict with conflict ID, got rec=%+v err=%v", conflictRec, err)
	}
	conflicts, err := ledger.ListConflicts(ctx, "owner-1", "open")
	if err != nil || len(conflicts) != 1 || conflicts[0].ConflictID != conflictRec.ConflictID {
		t.Fatalf("expected 1 open conflict on SQLite, got %+v err=%v", conflicts, err)
	}

	// 3. Explicit forget scrubs content and blocks resurrection.
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:          "owner-1",
		DeviceID:         "dev-1",
		ClientMutationID: "mut-parity-forget",
		Operation:        contracts.MutationForget,
		MemoryID:         rec1.MemoryID,
		Actor:            "owner-1",
	}); err != nil {
		t.Fatalf("forget failed: %v", err)
	}
	resurrect := updReq
	resurrect.ClientMutationID = "mut-parity-resurrect"
	resurrect.BaseRevision = rec2.ServerRevision
	if _, err := ledger.ApplyMutation(ctx, resurrect); !errors.Is(err, assistant.ErrMemoryForgotten) {
		t.Fatalf("expected ErrMemoryForgotten on resurrection attempt, got %v", err)
	}
}
