package assistant_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestMemoryTagsRoundTripAndFilterSQLiteAndMemory(t *testing.T) {
	ctx := context.Background()

	runSuite := func(t *testing.T, name string, ledger assistant.SharedMemoryStore) {
		t.Helper()
		_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID:           "owner-1",
			DeviceID:          "dev-1",
			ClientMutationID:  "mut-tags-1",
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordPreference,
			Scope:             "infra",
			Subject:           "GPU scheduling",
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			DataClass:         contracts.DataClassPersonal,
			Tags:              []string{"#GPU", "Infra ", "gpu", "Work Flow"},
			ContentBody:       "Prefer local worker when gaming guard is idle",
			Actor:             "owner-1",
			SourceType:        "companion_explicit",
		})
		if err != nil {
			t.Fatalf("%s create tagged claim: %v", name, err)
		}
		_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID:           "owner-1",
			DeviceID:          "dev-1",
			ClientMutationID:  "mut-tags-2",
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordFact,
			Scope:             "daily",
			Subject:           "Coffee",
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			DataClass:         contracts.DataClassPersonal,
			Tags:              []string{"personal"},
			ContentBody:       "Black coffee in the morning",
			Actor:             "owner-1",
			SourceType:        "companion_explicit",
		})
		if err != nil {
			t.Fatalf("%s create second claim: %v", name, err)
		}

		// Sync returns normalized sorted tags.
		syncResp, err := ledger.SyncSince(ctx, "owner-1", "dev-2", 0, 50, false)
		if err != nil {
			t.Fatalf("%s sync: %v", name, err)
		}
		if len(syncResp.Revisions) != 2 {
			t.Fatalf("%s expected 2 revisions, got %d", name, len(syncResp.Revisions))
		}
		gotTags := syncResp.Revisions[0].Tags
		wantTags := []string{"gpu", "infra", "work-flow"}
		if len(gotTags) != len(wantTags) || gotTags[0] != wantTags[0] || gotTags[1] != wantTags[1] || gotTags[2] != wantTags[2] {
			t.Fatalf("%s tags = %v, want %v", name, gotTags, wantTags)
		}

		// Retrieve filtered by tag matches only tagged item.
		ret, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
			RequestID:  "req-tag-1",
			OwnerID:    "owner-1",
			Purpose:    "assist",
			ModelRoute: "local/default",
			Tags:       []string{"GPU", "infra"},
		})
		if err != nil {
			t.Fatalf("%s retrieve by tags: %v", name, err)
		}
		if len(ret.Items) != 1 || ret.Items[0].Subject != "GPU scheduling" {
			t.Fatalf("%s retrieve by tags got %+v", name, ret.Items)
		}

		// Retrieve by keyword matching tag name.
		retKW, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
			RequestID:  "req-tag-kw",
			OwnerID:    "owner-1",
			Purpose:    "assist",
			ModelRoute: "local/default",
			Keyword:    "work-flow",
		})
		if err != nil {
			t.Fatalf("%s retrieve by tag keyword: %v", name, err)
		}
		if len(retKW.Items) != 1 || retKW.Items[0].Subject != "GPU scheduling" {
			t.Fatalf("%s retrieve by tag keyword got %+v", name, retKW.Items)
		}

		// Forget scrubs tags from claim and revisions.
		memID := syncResp.Revisions[0].MemoryID
		if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID:          "owner-1",
			DeviceID:         "dev-1",
			ClientMutationID: "mut-forget-tags-1",
			Operation:        contracts.MutationForget,
			MemoryID:         memID,
			Actor:            "owner-1",
		}); err != nil {
			t.Fatalf("%s forget claim: %v", name, err)
		}
		claim, err := ledger.GetClaim(ctx, "owner-1", memID)
		if err != nil {
			t.Fatalf("%s get forgotten claim: %v", name, err)
		}
		if len(claim.Tags) != 0 {
			t.Fatalf("%s expected forgotten claim tags scrubbed, got %v", name, claim.Tags)
		}
	}

	t.Run("MemoryLedger", func(t *testing.T) {
		runSuite(t, "memory", assistant.NewMemoryLedger())
	})
	t.Run("SQLiteLedger", func(t *testing.T) {
		db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "tags.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		sqlLedger, err := assistant.NewSQLLedger(db)
		if err != nil {
			t.Fatal(err)
		}
		runSuite(t, "sqlite", sqlLedger)
	})
}
