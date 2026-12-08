package assistant

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMemoryCandidatesMigrationMatchesSQLite(t *testing.T) {
	migration, err := os.ReadFile("../../migrations/013_memory_candidates.sql")
	if err != nil {
		t.Fatal(err)
	}
	normMig := strings.Join(strings.Fields(strings.ToLower(string(migration))), " ")
	for _, required := range []string{
		"alter table signals add column is_direct boolean",
		"create table if not exists memory_candidates",
		"idx_memory_candidates_owner_status_updated",
	} {
		if !strings.Contains(normMig, required) {
			t.Fatalf("PostgreSQL migration missing %q", required)
		}
	}

	// Verify real SQLite initialization creates both signals.is_direct and memory_candidates + index.
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "candidates_schema.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	var hasIsDirect int
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('signals') WHERE name = 'is_direct')`).Scan(&hasIsDirect); err != nil {
		t.Fatalf("check signals.is_direct: %v", err)
	}
	if hasIsDirect != 1 {
		t.Fatalf("SQLite signals table missing is_direct column")
	}

	var hasCandidates int
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_candidates')`).Scan(&hasCandidates); err != nil {
		t.Fatalf("check memory_candidates table: %v", err)
	}
	if hasCandidates != 1 {
		t.Fatalf("SQLite schema missing memory_candidates table")
	}

	var hasIndex int
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_memory_candidates_owner_status_updated')`).Scan(&hasIndex); err != nil {
		t.Fatalf("check memory_candidates index: %v", err)
	}
	if hasIndex != 1 {
		t.Fatalf("SQLite schema missing idx_memory_candidates_owner_status_updated index")
	}

	// Real SQLite E2E: stage, fold near-duplicate, approve concurrently with SQLLedger (no deadlock), and dismiss.
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatalf("NewSQLLedger: %v", err)
	}
	n1 := SubmitLane1MemoryProposals(ctx, ledger, "owner-sqlite", "sig-1", []MemoryProposalOp{
		{Scope: "core", RecordType: "preference", Subject: "reply_style", Statement: "Prefer concise Cantonese replies"},
		{Scope: "core", RecordType: "preference", Subject: "reply_style", Statement: "prefer concise cantonese replies", Rationale: "repeated"},
		{Scope: "work", RecordType: "fact", Subject: "temp_focus", Statement: "Busy with release this week", Durability: "temporary", TTLDays: 5},
	})
	if n1 != 2 {
		t.Fatalf("expected 2 distinct candidates staged (near-dup folded), got %d", n1)
	}
	pending, err := ledger.MemoryCandidateStore().ListPending(ctx, "owner-sqlite")
	if err != nil || len(pending) != 2 {
		t.Fatalf("ListPending: len=%d err=%v", len(pending), err)
	}
	var prefCand, tempCand MemoryCandidate
	for _, c := range pending {
		if c.Subject == "reply_style" {
			prefCand = c
		} else if c.Subject == "temp_focus" {
			tempCand = c
		}
	}
	if prefCand.EvidenceCount != 2 {
		t.Fatalf("expected folded evidence_count=2, got %d", prefCand.EvidenceCount)
	}
	if tempCand.Durability != "temporary" || tempCand.ValidTo == nil {
		t.Fatalf("expected temporary candidate with valid_to, got %+v", tempCand)
	}
	// Must NOT appear in automatic Lane 1 context notes before approval.
	notesBefore, err := BuildSharedMemoryContextNotes(ctx, SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner-sqlite"})
	if err != nil {
		t.Fatalf("BuildSharedMemoryContextNotes before approval: %v", err)
	}
	if len(notesBefore) > 0 {
		t.Fatalf("pending candidates leaked into context notes before approval: %v", notesBefore)
	}
	// Approve against real SQLite SQLLedger (must not deadlock on single connection).
	approved, err := ledger.MemoryCandidateStore().Approve(ctx, "owner-sqlite", prefCand.ID, ledger)
	if err != nil || approved.Status != "approved" || approved.ApprovedMemoryID == "" {
		t.Fatalf("Approve failed: %+v err=%v", approved, err)
	}
	// Second approval must fail as no longer pending.
	if _, err := ledger.MemoryCandidateStore().Approve(ctx, "owner-sqlite", prefCand.ID, ledger); err == nil {
		t.Fatalf("expected second Approve on same candidate to fail")
	}
	// Approved claim must now appear in automatic Lane 1 context notes.
	notesAfter, err := BuildSharedMemoryContextNotes(ctx, SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner-sqlite"})
	if err != nil || len(notesAfter) == 0 || !strings.Contains(notesAfter[0], "Prefer concise Cantonese replies") {
		t.Fatalf("expected approved claim in context notes, got %v err=%v", notesAfter, err)
	}
	// Dismiss remaining candidate.
	dismissed, err := ledger.MemoryCandidateStore().Dismiss(ctx, "owner-sqlite", tempCand.ID)
	if err != nil || dismissed.Status != "dismissed" {
		t.Fatalf("Dismiss failed: %+v err=%v", dismissed, err)
	}
}
