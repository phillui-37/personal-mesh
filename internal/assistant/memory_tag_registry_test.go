package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func openTestSQLiteLedger(t *testing.T) (*SQLLedger, func()) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "phase3_tags.db")
	db, _, err := OpenDatabase(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	ledger, err := NewSQLLedger(db)
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewSQLLedger: %v", err)
	}
	return ledger, func() { _ = db.Close() }
}

func TestMemoryTagRegistryLifecycleAndBackfill(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-tags"
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Create claim with tags -> normalized memory_tags & memory_claim_tags populated.
	r1, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "m-create-1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "gpu-box",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"Infra", "gpu_node"},
		ContentBody:       "RTX GPU worker runs local embeddings.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create claim 1: %v", err)
	}

	tags, err := ledger.ListTags(ctx, ownerID, false, "pool/local-fast")
	if err != nil {
		t.Fatalf("ListTags: %v", err)
	}
	if len(tags) != 2 {
		t.Fatalf("expected 2 tags, got %d: %+v", len(tags), tags)
	}

	// 2. Correct claim -> drops gpu_node, adds docker; dictionary preserves gpu_node with count 0.
	r2, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "m-correct-1",
		Operation:         contracts.MutationCorrect,
		MemoryID:          r1.MemoryID,
		BaseRevision:      r1.ServerRevision,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "gpu-box",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra", "docker"},
		ContentBody:       "GPU worker uses docker containers.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("correct claim 1: %v", err)
	}

	tags, err = ledger.ListTags(ctx, ownerID, false, "pool/local-fast")
	if err != nil {
		t.Fatalf("ListTags after correct: %v", err)
	}
	bySlug := map[string]MemoryTag{}
	for _, tg := range tags {
		bySlug[tg.Slug] = tg
	}
	if bySlug["gpu_node"].ClaimCount != 0 || bySlug["infra"].ClaimCount != 1 || bySlug["docker"].ClaimCount != 1 {
		t.Fatalf("unexpected tag counts after correct: %+v", bySlug)
	}

	// 3. Supersede claim -> superseded claim's tag links cleared, reusable dictionary preserved.
	r3, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "m-supersede-1",
		Operation:         contracts.MutationSupersede,
		MemoryID:          r1.MemoryID,
		BaseRevision:      r2.ServerRevision,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "gpu-box-v2",
		ClaimStatus:       contracts.ClaimSuperseded,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra"},
		ContentBody:       "Superseded GPU worker.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("supersede claim 1: %v", err)
	}
	tags, _ = ledger.ListTags(ctx, ownerID, false, "pool/local-fast")
	bySlug = map[string]MemoryTag{}
	for _, tg := range tags {
		bySlug[tg.Slug] = tg
	}
	if bySlug["infra"].ClaimCount != 0 || bySlug["docker"].ClaimCount != 0 {
		t.Fatalf("expected superseded claim links cleared: %+v", bySlug)
	}

	// Create a new active claim reusing "infra" and then Forget it -> links removed, reusable memory_tags preserved!
	r4, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "m-create-2",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "gpu-box-v3",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra"},
		ContentBody:       "Active GPU worker v3.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create claim 2: %v", err)
	}
	_ = r3

	// 4. Forget active claim -> links removed, reusable memory_tags rows preserved!
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:          ownerID,
		DeviceID:         "dev-1",
		ClientMutationID: "m-forget-1",
		Operation:        contracts.MutationForget,
		MemoryID:         r4.MemoryID,
		BaseRevision:     r4.ServerRevision,
		Actor:            "owner",
		SourceType:       "companion_explicit",
	}); err != nil {
		t.Fatalf("forget claim: %v", err)
	}
	tags, _ = ledger.ListTags(ctx, ownerID, false, "pool/local-fast")
	if len(tags) != 3 {
		t.Fatalf("expected all 3 reusable tags preserved after forget, got %d", len(tags))
	}
	for _, tg := range tags {
		if tg.ClaimCount != 0 {
			t.Fatalf("expected 0 active claim count for %s after forget, got %d", tg.Slug, tg.ClaimCount)
		}
	}

	// 5. Backfill idempotency: insert a legacy claim with JSON tags directly and backfill twice.
	if _, err := ledger.db.ExecContext(ctx, `
		INSERT INTO memory_claims (
			memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
			claim_status, verification_state, data_class, allowed_purposes, permitted_routes,
			tags, pinned, content_type, content_body, artifact_refs, actor, source_device_id,
			source_type, imported, recorded_at, search_tokens
		) VALUES (
			'mem-legacy-1', $1, '1', 'fact', 'private', 'secret-note', 1,
			'supported', 'user_verified', 'restricted', '["assistant_context"]', '["local_only"]',
			'["legacy-secret"]', FALSE, 'text/plain', 'Private local note', '[]', 'owner', 'dev-1',
			'companion_explicit', FALSE, $2, 'private secret note'
		)`, ownerID, t0); err != nil {
		t.Fatalf("insert legacy claim: %v", err)
	}
	if err := ledger.BackfillMemoryTags(ctx); err != nil {
		t.Fatalf("BackfillMemoryTags #1: %v", err)
	}
	if err := ledger.BackfillMemoryTags(ctx); err != nil {
		t.Fatalf("BackfillMemoryTags #2 (idempotent): %v", err)
	}
	localTags, err := ledger.ListTags(ctx, ownerID, false, "pool/local-fast")
	if err != nil {
		t.Fatalf("ListTags local: %v", err)
	}
	var legacyTag *MemoryTag
	for i := range localTags {
		if localTags[i].Slug == "legacy-secret" {
			legacyTag = &localTags[i]
			break
		}
	}
	if legacyTag == nil || legacyTag.Visibility != MemoryTagVisibilityLocalOnly || legacyTag.ClaimCount != 1 {
		t.Fatalf("expected legacy-secret backfilled as local_only with count 1, got %+v", legacyTag)
	}
}

func TestMemoryTagBulkOpsPreserveRecordedAtAndSyncRevisions(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-bulk"
	tCreate := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	tLater := tCreate.Add(30 * 24 * time.Hour)

	rec, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "bulk-c1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "ops",
		Subject:           "cluster",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"old-slug", "target-slug"},
		ContentBody:       "Cluster notes.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create claim: %v", err)
	}
	origRev := rec.ServerRevision
	if _, err := ledger.db.ExecContext(ctx, `UPDATE memory_claims SET recorded_at = $1 WHERE memory_id = $2`, tCreate, rec.MemoryID); err != nil {
		t.Fatalf("set recorded_at: %v", err)
	}

	tags, _ := ledger.ListTags(ctx, ownerID, true, "pool/local-fast")
	bySlug := map[string]MemoryTag{}
	for _, tg := range tags {
		bySlug[tg.Slug] = tg
	}

	// Rename old-slug -> renamed-slug
	newSlug := "renamed-slug"
	updated, err := ledger.UpdateTag(ctx, ownerID, bySlug["old-slug"].TagID, MemoryTagUpdateRequest{
		Slug: &newSlug,
	})
	if err != nil {
		t.Fatalf("UpdateTag rename: %v", err)
	}
	if updated.Slug != "renamed-slug" {
		t.Fatalf("expected renamed-slug, got %s", updated.Slug)
	}

	ret, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-after-rename",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"renamed-slug"},
		AtTime:     &tLater,
	})
	if err != nil || len(ret.Items) != 1 {
		t.Fatalf("expected 1 claim under renamed-slug, got %+v err=%v", ret.Items, err)
	}
	if ret.Items[0].ServerRevision <= origRev {
		t.Fatalf("expected revision bump on tag rename: orig=%d new=%d", origRev, ret.Items[0].ServerRevision)
	}
	if !ret.Items[0].RecordedAt.UTC().Equal(tCreate) {
		t.Fatalf("expected original recorded_at %v preserved, got %v", tCreate, ret.Items[0].RecordedAt)
	}

	// Archive renamed-slug -> hidden from materialized tags & default queries, links preserved for unarchive.
	tr, fa := true, false
	if _, err := ledger.UpdateTag(ctx, ownerID, updated.TagID, MemoryTagUpdateRequest{Archived: &tr}); err != nil {
		t.Fatalf("archive tag: %v", err)
	}
	retArch, _ := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-after-archive",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"renamed-slug"},
		AtTime:     &tLater,
	})
	if len(retArch.Items) != 0 {
		t.Fatalf("expected archived tag excluded from query, got %+v", retArch.Items)
	}
	if _, err := ledger.UpdateTag(ctx, ownerID, updated.TagID, MemoryTagUpdateRequest{Archived: &fa}); err != nil {
		t.Fatalf("unarchive tag: %v", err)
	}
	retUnarch, _ := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-after-unarchive",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"renamed-slug"},
		AtTime:     &tLater,
	})
	if len(retUnarch.Items) != 1 {
		t.Fatalf("expected unarchived tag restored on claim, got %+v", retUnarch.Items)
	}

	// Merge renamed-slug into target-slug (deduplicates overlap on same claim)
	mergedTag, err := ledger.MergeTag(ctx, ownerID, updated.TagID, bySlug["target-slug"].TagID)
	if err != nil {
		t.Fatalf("MergeTag: %v", err)
	}
	if mergedTag.Slug != "target-slug" || mergedTag.ClaimCount != 1 {
		t.Fatalf("unexpected merge result: tag=%+v", mergedTag)
	}

	// Delete target-slug -> claim still exists with empty tags, recorded_at preserved.
	if err := ledger.DeleteTag(ctx, ownerID, bySlug["target-slug"].TagID); err != nil {
		t.Fatalf("DeleteTag: %v", err)
	}
	retAfterDel, _ := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-after-del",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		AtTime:     &tLater,
	})
	if len(retAfterDel.Items) != 1 || len(retAfterDel.Items[0].Tags) != 0 || !retAfterDel.Items[0].RecordedAt.UTC().Equal(tCreate) {
		t.Fatalf("unexpected claim state after tag delete: %+v", retAfterDel.Items)
	}
}

func TestMemoryTagVisibilityAndZeroExistenceOracle(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-oracle"
	now := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)

	// Create explicit local_only tag
	if _, err := ledger.CreateTag(ctx, ownerID, MemoryTagCreateRequest{
		Slug:       "vault-secret",
		Visibility: MemoryTagVisibilityLocalOnly,
	}, 200); err != nil {
		t.Fatalf("CreateTag local_only: %v", err)
	}

	// Shared claim carrying both a shared tag and a local_only tag
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "oracle-c1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "work",
		Subject:           "deploy",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"deploy", "vault-secret"},
		ContentBody:       "Standard deployment note.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatalf("create shared claim: %v", err)
	}

	// Local-only claim carrying an otherwise shared tag ("health")
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "oracle-c2",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "health",
		Subject:           "checkup",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassRestricted,
		PermittedRoutes:   []string{"local_only"},
		Tags:              []string{"health"},
		ContentBody:       "Private checkup note.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatalf("create local_only claim: %v", err)
	}

	// 1. External route ListTags hides local_only tag AND shows 0 visible claim_count for health.
	extTags, err := ledger.ListTags(ctx, ownerID, false, "pool/cloud-default")
	if err != nil {
		t.Fatalf("ListTags external: %v", err)
	}
	for _, tg := range extTags {
		if tg.Slug == "vault-secret" {
			t.Fatalf("local_only tag leaked to external ListTags: %+v", tg)
		}
		if tg.Slug == "health" && tg.ClaimCount != 0 {
			t.Fatalf("local_only claim counted in external ListTags for health: %+v", tg)
		}
	}

	// 2. External route Retrieve strips local_only tag from returned item.Tags!
	extRet, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ext-deploy",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/cloud-default",
		Tags:       []string{"deploy"},
		AtTime:     &now,
	})
	if err != nil || len(extRet.Items) != 1 {
		t.Fatalf("expected 1 deploy claim on cloud route, got %+v err=%v", extRet.Items, err)
	}
	for _, tg := range extRet.Items[0].Tags {
		if tg == "vault-secret" {
			t.Fatalf("local_only tag leaked in item.Tags on cloud route: %+v", extRet.Items[0].Tags)
		}
	}

	// 3. Zero existence oracle: probing local_only tag OR local_only-claim-only tag on external route
	// returns Items:[] and ExcludedCount:0, identical to probing a nonexistent tag.
	for _, probe := range []string{"vault-secret", "health", "does-not-exist"} {
		res, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
			RequestID:  "probe-" + probe,
			OwnerID:    ownerID,
			Purpose:    "assistant_context",
			ModelRoute: "pool/cloud-default",
			Tags:       []string{probe},
			AtTime:     &now,
		})
		if err != nil {
			t.Fatalf("probe %s failed: %v", probe, err)
		}
		if len(res.Items) != 0 || res.ExcludedCount != 0 {
			t.Fatalf("existence oracle leak for probe %q: items=%d excluded=%d", probe, len(res.Items), res.ExcludedCount)
		}
	}
}

func TestMemoryDecayWeightedGrepAndMultiTagFilter(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-decay"
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	oldRec, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "dec-old",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "backup",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra", "backup"},
		ContentBody:       "Cluster backup schedule runs nightly.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create old claim: %v", err)
	}
	_, _ = ledger.db.ExecContext(ctx, `UPDATE memory_claims SET recorded_at = $1 WHERE memory_id = $2`, now.Add(-180*24*time.Hour), oldRec.MemoryID)

	pinRec, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "dec-pin",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "backup-rule",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra", "backup"},
		Pinned:            true,
		ContentBody:       "Cluster backup schedule must encrypt snapshots.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create pinned claim: %v", err)
	}
	_, _ = ledger.db.ExecContext(ctx, `UPDATE memory_claims SET recorded_at = $1 WHERE memory_id = $2`, now.Add(-200*24*time.Hour), pinRec.MemoryID)

	newRec, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "dec-new",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "backup-v2",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra", "backup"},
		ContentBody:       "Cluster backup schedule runs hourly.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create fresh claim: %v", err)
	}
	_, _ = ledger.db.ExecContext(ctx, `UPDATE memory_claims SET recorded_at = $1 WHERE memory_id = $2`, now.Add(-2*24*time.Hour), newRec.MemoryID)

	// Unrelated single-tag claim to verify multi-tag AND filtering
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "dec-other",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "infra",
		Subject:           "network",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"infra"},
		ContentBody:       "Cluster backup note without backup tag.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatalf("create other claim: %v", err)
	}

	res, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:         "decay-grep-1",
		OwnerID:           ownerID,
		Purpose:           "assistant_context",
		ModelRoute:        "pool/local-fast",
		Keyword:           "backup schedule",
		Tags:              []string{"infra", "backup"},
		SortMode:          MemorySortDecayWeighted,
		DecayHalfLifeDays: 45,
		DecayFloor:        0.35,
		AtTime:            &now,
		MaxItems:          10,
	})
	if err != nil {
		t.Fatalf("Retrieve decay_weighted: %v", err)
	}
	if len(res.Items) != 3 {
		t.Fatalf("expected 3 multi-tag matches, got %d", len(res.Items))
	}
	if res.Items[0].MemoryID != pinRec.MemoryID || res.Items[1].MemoryID != newRec.MemoryID || res.Items[2].MemoryID != oldRec.MemoryID {
		t.Fatalf("expected order [pinned, fresh, old], got [%s, %s, %s]", res.Items[0].MemoryID, res.Items[1].MemoryID, res.Items[2].MemoryID)
	}

	// Verify MemoryDecayWeight floor & pinned immunity directly
	if w := MemoryDecayWeight(true, nil, now.Add(-3650*24*time.Hour), now, 45, 0.35); w != 1.0 {
		t.Fatalf("expected pinned decay weight 1.0, got %v", w)
	}
	if w := MemoryDecayWeight(false, nil, now.Add(-3650*24*time.Hour), now, 45, 0.35); w < 0.35 || w > 0.36 {
		t.Fatalf("expected floor ~0.35 for very old claim, got %v", w)
	}
}

func TestAssistantAutoTaggingCandidatesAndWorldTags(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-auto"
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// 1. Candidate staging with Tags + Approve + RecoverInterruptedCandidates
	candStore := ledger.MemoryCandidateStore()
	staged, err := candStore.Stage(ctx, MemoryCandidate{
		ID:            "cand-auto-1",
		OwnerID:       ownerID,
		RecordType:    string(contracts.ClaimRecordPreference),
		Scope:         "workflow",
		Subject:       "editor",
		Statement:     "Prefers dark mode everywhere.",
		NormalizedKey: "workflow|preference|editor|dark-mode",
		Tags:          []string{"ui-theme", "preference"},
		EvidenceCount: 1,
	})
	if err != nil || !staged {
		t.Fatalf("Stage candidate: staged=%v err=%v", staged, err)
	}
	pending, err := candStore.ListPending(ctx, ownerID)
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListPending: %+v err=%v", pending, err)
	}
	if len(pending[0].Tags) != 2 || pending[0].Tags[0] != "preference" || pending[0].Tags[1] != "ui-theme" {
		t.Fatalf("expected candidate tags persisted, got %+v", pending[0].Tags)
	}

	approved, err := candStore.Approve(ctx, ownerID, pending[0].ID, ledger)
	if err != nil || approved.ApprovedMemoryID == "" {
		t.Fatalf("Approve candidate: %+v err=%v", approved, err)
	}
	ret, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-approved-cand",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"ui-theme"},
		AtTime:     &now,
	})
	if err != nil || len(ret.Items) != 1 || ret.Items[0].MemoryID != approved.ApprovedMemoryID {
		t.Fatalf("expected approved candidate queryable by tag ui-theme, got %+v err=%v", ret.Items, err)
	}

	// Simulate interrupted 'approving' candidate from a previous boot -> RecoverInterruptedCandidates resets to pending.
	if _, err := ledger.db.ExecContext(ctx, `
		INSERT INTO memory_candidates (
			id, owner_id, record_type, scope, subject, statement, rationale, durability,
			status, evidence_count, normalized_key, tags, claim_instance_id, created_at, updated_at
		) VALUES (
			'cand-stuck-1', $1, 'fact', 'ops', 'stuck', 'Recovered statement', '', 'durable',
			'approving', 1, 'dedupe-stuck-1', '["ops"]', 'old-boot-instance', $2, $2
		)`, ownerID, now); err != nil {
		t.Fatalf("insert stuck candidate: %v", err)
	}
	recCount, err := candStore.RecoverInterruptedCandidates(ctx)
	if err != nil || recCount != 1 {
		t.Fatalf("RecoverInterruptedCandidates: count=%d err=%v", recCount, err)
	}

	// 2. ApplyAssistantTagOps enforces revision, route, and cap; adds tags cleanly when valid.
	applied, err := ledger.ApplyAssistantTagOps(ctx, ownerID, "pool/local-fast", "sig-1", []MemoryTagOp{
		{
			MemoryID:         approved.ApprovedMemoryID,
			ExpectedRevision: ret.Items[0].ServerRevision,
			AddTags:          []string{"dark-mode"},
		},
	}, 200)
	if err != nil || applied != 1 {
		t.Fatalf("ApplyAssistantTagOps valid: applied=%d err=%v", applied, err)
	}
	// Stale revision must be skipped cleanly (no overwrite).
	staleApplied, err := ledger.ApplyAssistantTagOps(ctx, ownerID, "pool/local-fast", "sig-2", []MemoryTagOp{
		{
			MemoryID:         approved.ApprovedMemoryID,
			ExpectedRevision: ret.Items[0].ServerRevision, // now stale!
			AddTags:          []string{"stale-tag"},
		},
	}, 200)
	if err != nil || staleApplied != 0 {
		t.Fatalf("expected stale expected_revision skipped, got applied=%d err=%v", staleApplied, err)
	}

	// 3. SelfEvolveProposal WorldTags merged with "self-evolve" on ApproveProposal.
	seStore, err := NewSelfEvolveStore(ledger.db, ledger)
	if err != nil {
		t.Fatalf("NewSelfEvolveStore: %v", err)
	}
	propID := "seprop-world-tag-1"
	if _, err := ledger.db.ExecContext(ctx, `
		INSERT INTO self_evolve_proposals (
			id, owner_id, persona_id, target_layer, status, base_version,
			world_scope, world_subject, world_statement, world_tags, rationale, source_diary_ids, created_at
		) VALUES (
			$1, $2, 'default', 'world_memory', 'pending', 0,
			'projects', 'mesh-v3', 'Personal mesh supports normalized M-M tags.', '["architecture","memory"]',
			'Observed during design review.', '[]', $3
		)`, propID, ownerID, now); err != nil {
		t.Fatalf("insert world_memory proposal: %v", err)
	}
	if _, _, err := seStore.ApproveProposal(ctx, ownerID, propID); err != nil {
		t.Fatalf("ApproveProposal: %v", err)
	}
	worldRet, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-world-tags",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"self-evolve", "architecture"},
		AtTime:     &now,
	})
	if err != nil || len(worldRet.Items) != 1 {
		t.Fatalf("expected approved self-evolve world claim indexed with self-evolve + world_tags, got %+v err=%v", worldRet.Items, err)
	}
}

func TestMemoryTagsHTTPAndSkillEndToEnd(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-http"
	store := NewMemoryStore()
	srv := NewServerWithOptions(store, ledger, "test-auth-token", map[string]DeviceIdentity{
		"dev-token": {DeviceID: "dev-1", OwnerID: ownerID, Role: "user"},
	}, nil)
	srv.SetMemoryTagSettings(func() int { return 50 })

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var r bytes.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			r = *bytes.NewReader(raw)
		}
		req := httptest.NewRequest(method, path, &r)
		req.Header.Set("Authorization", "Bearer dev-token")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// POST create tag
	c1 := doReq(http.MethodPost, "/v1/memory/tags", map[string]any{
		"slug":         "homelab",
		"display_name": "Homelab",
		"description":  "Local cluster",
		"visibility":   "shared",
	})
	if c1.Code != http.StatusCreated {
		t.Fatalf("POST /v1/memory/tags status=%d body=%s", c1.Code, c1.Body.String())
	}
	var created1 MemoryTag
	_ = json.Unmarshal(c1.Body.Bytes(), &created1)

	c2 := doReq(http.MethodPost, "/v1/memory/tags", map[string]any{"slug": "infra"})
	if c2.Code != http.StatusCreated {
		t.Fatalf("POST /v1/memory/tags #2 status=%d body=%s", c2.Code, c2.Body.String())
	}
	var created2 MemoryTag
	_ = json.Unmarshal(c2.Body.Bytes(), &created2)

	// GET list tags
	listRec := doReq(http.MethodGet, "/v1/memory/tags?include_archived=true", nil)
	if listRec.Code != http.StatusOK || !strings.Contains(listRec.Body.String(), "homelab") {
		t.Fatalf("GET /v1/memory/tags status=%d body=%s", listRec.Code, listRec.Body.String())
	}

	// PUT archive tag
	putRec := doReq(http.MethodPut, "/v1/memory/tags/"+created1.TagID, map[string]any{"archived": true})
	if putRec.Code != http.StatusOK || !strings.Contains(putRec.Body.String(), "archived_at") {
		t.Fatalf("PUT archive status=%d body=%s", putRec.Code, putRec.Body.String())
	}

	// POST merge tag
	mergeRec := doReq(http.MethodPost, "/v1/memory/tags/"+created1.TagID+"/merge", map[string]any{"target_tag_id": created2.TagID})
	if mergeRec.Code != http.StatusOK {
		t.Fatalf("POST merge status=%d body=%s", mergeRec.Code, mergeRec.Body.String())
	}

	// MemoryQuerySkill action: "tags"
	skill := NewMemoryQuerySkill(SharedMemoryContextConfig{
		Ledger:     ledger,
		OwnerID:    ownerID,
		ModelRoute: "pool/local-fast",
	})
	tagsOut, err := skill.Execute(ctx, json.RawMessage(`{"action":"tags"}`))
	if err != nil || !strings.Contains(tagsOut, "- infra (0)") {
		t.Fatalf("memory_query action=tags unexpected output: %q err=%v", tagsOut, err)
	}

	// DELETE remaining tag
	delRec := doReq(http.MethodDelete, "/v1/memory/tags/"+created2.TagID, nil)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE tag status=%d body=%s", delRec.Code, delRec.Body.String())
	}
}

func TestPhase3AstraReviewRegressions(t *testing.T) {
	ctx := context.Background()
	ledger, cleanup := openTestSQLiteLedger(t)
	defer cleanup()

	ownerID := "owner-reg"
	now := time.Date(2026, 12, 17, 14, 0, 0, 0, time.UTC)

	// 1. Archived tag link survives claim correction & unarchive restores it.
	r1, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "reg-c1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "work",
		Subject:           "arch-test",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"keep-me", "arch-me"},
		ContentBody:       "Initial statement.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	})
	if err != nil {
		t.Fatalf("create claim: %v", err)
	}
	tags, _ := ledger.ListTags(ctx, ownerID, true, "pool/local-fast")
	var archTagID string
	for _, tg := range tags {
		if tg.Slug == "arch-me" {
			archTagID = tg.TagID
		}
	}
	tr, fa := true, false
	if _, err := ledger.UpdateTag(ctx, ownerID, archTagID, MemoryTagUpdateRequest{Archived: &tr}); err != nil {
		t.Fatalf("archive arch-me: %v", err)
	}
	curClaim, _ := ledger.GetClaim(ctx, ownerID, r1.MemoryID)
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "reg-correct-1",
		Operation:         contracts.MutationCorrect,
		MemoryID:          r1.MemoryID,
		BaseRevision:      curClaim.CurrentRevision,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "work",
		Subject:           "arch-test",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Tags:              []string{"keep-me"},
		ContentBody:       "Edited statement while arch-me is archived.",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatalf("correct claim while tag archived: %v", err)
	}
	// Cap check on unarchive: set cap to 1 (keep-me already active) -> unarchive must hit cap.
	ledger.SetMaxActiveTagsFn(func() int { return 1 })
	if _, err := ledger.UpdateTag(ctx, ownerID, archTagID, MemoryTagUpdateRequest{Archived: &fa}); err == nil || !strings.Contains(err.Error(), "active tag limit") {
		t.Fatalf("expected cap hit on unarchive, got %v", err)
	}
	ledger.SetMaxActiveTagsFn(func() int { return 200 })
	if _, err := ledger.UpdateTag(ctx, ownerID, archTagID, MemoryTagUpdateRequest{Archived: &fa}); err != nil {
		t.Fatalf("unarchive arch-me: %v", err)
	}
	retRestored, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-arch-restored",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		Tags:       []string{"arch-me"},
		AtTime:     &now,
	})
	if err != nil || len(retRestored.Items) != 1 {
		t.Fatalf("expected archived tag link preserved across claim edit and restored on unarchive, got %+v err=%v", retRestored.Items, err)
	}

	// 2. External ApplyAssistantTagOps cannot remove or add a local_only tag on a shared claim.
	if _, err := ledger.CreateTag(ctx, ownerID, MemoryTagCreateRequest{Slug: "priv-only", Visibility: MemoryTagVisibilityLocalOnly}, 200); err != nil {
		t.Fatalf("create priv-only tag: %v", err)
	}
	curClaim, _ = ledger.GetClaim(ctx, ownerID, r1.MemoryID)
	if n, err := ledger.ApplyAssistantTagOps(ctx, ownerID, "pool/local-fast", "sig-local", []MemoryTagOp{{
		MemoryID: r1.MemoryID, ExpectedRevision: curClaim.CurrentRevision, AddTags: []string{"priv-only"},
	}}, 200); err != nil || n != 1 {
		t.Fatalf("local turn attach priv-only: n=%d err=%v", n, err)
	}
	curClaim, _ = ledger.GetClaim(ctx, ownerID, r1.MemoryID)
	if n, err := ledger.ApplyAssistantTagOps(ctx, ownerID, "pool/cloud-default", "sig-cloud", []MemoryTagOp{{
		MemoryID: r1.MemoryID, ExpectedRevision: curClaim.CurrentRevision, RemoveTags: []string{"priv-only"},
	}}, 200); err != nil || n != 0 {
		t.Fatalf("external turn must not remove local_only tag: n=%d err=%v", n, err)
	}

	// 3. External keyword probe against restricted claim must NOT leak existence via ExcludedCount.
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "dev-1",
		ClientMutationID:  "reg-priv-kw",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordFact,
		Scope:             "vault",
		Subject:           "secret",
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassRestricted,
		PermittedRoutes:   []string{"local_only"},
		ContentBody:       "unique-restricted-probe-token",
		Actor:             "owner",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatalf("create restricted claim: %v", err)
	}
	kwProbe, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "kw-oracle-probe",
		OwnerID:    ownerID,
		Purpose:    "assistant_context",
		ModelRoute: "pool/cloud-default",
		Keyword:    "unique-restricted-probe-token",
		AtTime:     &now,
	})
	if err != nil || len(kwProbe.Items) != 0 || kwProbe.ExcludedCount != 0 {
		t.Fatalf("external keyword probe leaked existence: items=%d excluded=%d err=%v", len(kwProbe.Items), kwProbe.ExcludedCount, err)
	}

	// 4. SQLite >500 eligible rows closes cursor before audit insert (no MaxOpenConns(1) deadlock).
	for i := 0; i < 505; i++ {
		id := deterministicID("mem", "bulk505", string(rune('a'+(i%26))), time.Duration(i).String())
		if _, err := ledger.db.ExecContext(ctx, `
			INSERT INTO memory_claims (
				memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
				claim_status, verification_state, data_class, allowed_purposes, permitted_routes,
				tags, pinned, content_type, content_body, artifact_refs, actor, source_device_id,
				source_type, imported, recorded_at, search_tokens
			) VALUES (
				$1, 'owner-505', '1', 'fact', 'load', 's', 1,
				'supported', 'user_verified', 'personal', '["assistant_context"]', '["*"]',
				'[]', FALSE, 'text/plain', 'bulk row', '[]', 'owner', 'dev-1',
				'companion_explicit', FALSE, $2, 'load bulk row'
			)`, id, now.Add(-time.Duration(i)*time.Minute)); err != nil {
			t.Fatalf("insert bulk row %d: %v", i, err)
		}
	}
	ret505, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "ret-505",
		OwnerID:    "owner-505",
		Purpose:    "assistant_context",
		ModelRoute: "pool/local-fast",
		MaxItems:   10,
		AtTime:     &now,
	})
	if err != nil || len(ret505.Items) != 10 {
		t.Fatalf("505-row Retrieve failed or deadlocked: len=%d err=%v", len(ret505.Items), err)
	}

	// 5. MemoryLedger MemoryTagRegistry parity check.
	mem := NewMemoryLedger()
	m1, err := mem.CreateTag(ctx, ownerID, MemoryTagCreateRequest{Slug: "mem-tag", Visibility: MemoryTagVisibilityShared}, 50)
	if err != nil {
		t.Fatalf("MemoryLedger.CreateTag: %v", err)
	}
	if _, err := mem.CreateTag(ctx, ownerID, MemoryTagCreateRequest{Slug: "mem-priv", Visibility: MemoryTagVisibilityLocalOnly}, 50); err != nil {
		t.Fatalf("MemoryLedger.CreateTag local_only: %v", err)
	}
	extMemTags, err := mem.ListTags(ctx, ownerID, false, "pool/cloud-default")
	if err != nil || len(extMemTags) != 1 || extMemTags[0].TagID != m1.TagID {
		t.Fatalf("MemoryLedger external ListTags leaked local_only: %+v err=%v", extMemTags, err)
	}

	// 6. LLMSleepConsolidator injects TagVocabFn and decodes world_tags.
	var capturedPrompt string
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, m := range body.Messages {
			capturedPrompt += m.Content + "\n"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"{\"world_memory\":[{\"scope\":\"infra\",\"subject\":\"k8s\",\"statement\":\"Runs local cluster\",\"world_tags\":[\"Infra\",\"homelab\"],\"rationale\":\"noted\",\"source_diary_ids\":[\"d1\"]}]}"}}]}`))
	}))
	defer mockLLM.Close()
	consolidator := NewLLMSleepConsolidator(mockLLM.URL, "", func() string { return "pool/local-fast" }, nil, mockLLM.Client())
	consolidator.TagVocabFn = func(context.Context, string, string) string {
		return "REUSABLE MEMORY TAGS:\nhomelab (3)"
	}
	props, err := consolidator.Consolidate(ctx, SelfEvolvePersonaState{OwnerID: ownerID}, []SelfEvolveDiaryEntry{
		{ID: "d1", DiaryDate: "2026-12-16", Content: "Worked on homelab cluster."},
	})
	if err != nil || len(props) != 1 || len(props[0].WorldTags) != 2 || !strings.Contains(capturedPrompt, "REUSABLE MEMORY TAGS") {
		t.Fatalf("LLMSleepConsolidator world_tags/vocab failed: props=%+v err=%v prompt=%q", props, err, capturedPrompt)
	}
}
