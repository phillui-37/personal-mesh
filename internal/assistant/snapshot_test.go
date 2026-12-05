package assistant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestSnapshotCompileIdempotencyCASAndWatermark(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	epoch := ledger.LedgerEpoch()
	first, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile-1",
		CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 0,
	})
	if err != nil || first.SnapshotVersion != 1 || first.BaseRevision != 0 {
		t.Fatalf("first compile: %#v, %v", first, err)
	}
	replay, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile-1",
		CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 0,
	})
	if err != nil || replay.SnapshotVersion != first.SnapshotVersion {
		t.Fatalf("exact replay: %#v, %v", replay, err)
	}
	changed := contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile-1",
		CompiledByModel: "different", ParentVersion: 0, FromRevision: 0, ThroughRevision: 0,
	}
	if _, err = ledger.Compile(ctx, changed); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("changed replay error = %v", err)
	}
	stale := changed
	stale.CommandID = "compile-2"
	if _, err = ledger.Compile(ctx, stale); !errors.Is(err, ErrSnapshotVersionMismatch) {
		t.Fatalf("parent CAS error = %v", err)
	}
	emptyDelta := contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile-3",
		CompiledByModel: "worker", ParentVersion: 1, FromRevision: 0, ThroughRevision: 0,
	}
	advanced, err := ledger.Compile(ctx, emptyDelta)
	if err != nil || advanced.SnapshotVersion != 2 || advanced.BaseRevision != 0 {
		t.Fatalf("empty delta: %#v, %v", advanced, err)
	}
}

func TestSnapshotRoleScopedNonContradictionAndCoreFallback(t *testing.T) {
	selected := SelectAspects(
		[]contracts.AspectID{contracts.AspectCore, contracts.AspectWork, contracts.AspectPersonalDev},
		[]contracts.AspectCandidateScore{{Aspect: contracts.AspectWork, Confidence: 0.91}},
	)
	if len(selected) != 2 || selected[0] != contracts.AspectCore || selected[1] != contracts.AspectWork {
		t.Fatalf("confident selection = %#v", selected)
	}
	ambiguous := SelectAspects(
		[]contracts.AspectID{contracts.AspectCore, contracts.AspectWork},
		[]contracts.AspectCandidateScore{
			{Aspect: contracts.AspectWork, Confidence: 0.81},
			{Aspect: contracts.AspectDaily, Confidence: 0.72},
		},
	)
	if len(ambiguous) != 1 || ambiguous[0] != contracts.AspectCore {
		t.Fatalf("ambiguous selection = %#v", ambiguous)
	}
}

func TestSnapshotControlledAspectProposals(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	epoch := ledger.LedgerEpoch()
	request := contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "proposal",
		CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 0,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpProposeNewAspect, SlotID: "proposal-1", Aspect: contracts.AspectID("finance"),
		}, {
			Op: contracts.OpProposeNewAspect, SlotID: "proposal-2", Aspect: contracts.AspectID("finance"),
		}},
	}
	if _, err := ledger.Compile(ctx, request); err != nil {
		t.Fatal(err)
	}
	list, err := ledger.ListProposals(ctx, contracts.Identity{OwnerID: "owner", DeviceID: "worker"})
	if err != nil || len(list.Proposals) != 1 || list.Proposals[0].Status != "pending" {
		t.Fatalf("proposal list = %#v, %v", list, err)
	}
	rejected, err := ledger.DecideAspect(ctx, contracts.AspectDecision{
		Write: contracts.Write{
			Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: epoch, CommandID: "reject-finance", ParentVersion: 1,
		},
		ProposalID: "proposal-1", Decision: "reject",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"},
		Aspect: contracts.AspectID("finance"),
	}); !errors.Is(err, ErrSnapshotNotFound) || rejected.SnapshotVersion != 2 {
		t.Fatalf("rejected aspect read error = %v, snapshot = %#v", err, rejected)
	}
	confirmedLedger := NewMemoryLedger()
	confirmedEpoch := confirmedLedger.LedgerEpoch()
	proposal, err := confirmedLedger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: confirmedEpoch,
		CommandID: "propose-finance", CompiledByModel: "worker", ParentVersion: 0,
		FromRevision: 0, ThroughRevision: 0,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpProposeNewAspect, SlotID: "finance-proposal", Aspect: contracts.AspectID("finance"),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := confirmedLedger.DecideAspect(ctx, contracts.AspectDecision{
		Write: contracts.Write{
			Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: confirmedEpoch, CommandID: "confirm-finance",
			ParentVersion: proposal.SnapshotVersion,
		},
		ProposalID: "finance-proposal", Decision: "confirm",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = confirmedLedger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"},
		Aspect: contracts.AspectID("finance"),
	}); err != nil || confirmed.SnapshotVersion != 2 {
		t.Fatalf("confirmed aspect read error = %v, snapshot = %#v", err, confirmed)
	}
}

func TestSnapshotDynamicKAndSessionDedup(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	seedClaim(t, ledger, "memory-a", "session-a", contracts.DataClassPublic)
	seedClaim(t, ledger, "memory-b", "session-a", contracts.DataClassPublic)
	epoch := ledger.LedgerEpoch()
	snapshot, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "candidate",
		CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 2,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "layout", Key: "layout", ValueCode: "compact",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier1,
			Sources: []contracts.SnapshotSource{
				{MemoryID: "memory-a", ServerRevision: 1},
				{MemoryID: "memory-b", ServerRevision: 2},
			},
		}},
	})
	if err != nil || len(snapshot.Slots) != 1 || snapshot.Slots[0].EvidenceCount != 1 ||
		snapshot.Slots[0].State != contracts.StateCandidate {
		t.Fatalf("same-session evidence: %#v, %v", snapshot, err)
	}
}

func TestSnapshotDigestRejectPinAndRollback(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	first, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "empty", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := ledger.PublishSnapshotDigest(ctx, "owner")
	if err != nil || digest == nil {
		t.Fatalf("digest: %#v, %v", digest, err)
	}
	if repeated, err := ledger.PublishSnapshotDigest(ctx, "owner"); err != nil || repeated != nil {
		t.Fatalf("digest replay = %#v, %v", repeated, err)
	}
	rollback, err := ledger.Rollback(ctx, contracts.RollbackRequest{
		Write: contracts.Write{
			Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "rollback", ParentVersion: first.SnapshotVersion,
		},
		TargetVersion: 0,
	})
	if err != nil || rollback.BaseRevision != first.BaseRevision || rollback.SnapshotVersion != 2 {
		t.Fatalf("rollback: %#v, %v", rollback, err)
	}
}

func TestSnapshotDigestKeepsOrderedTransitionsAndRedactsRollback(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	seedClaim(t, ledger, "digest-source", "digest-session", contracts.DataClassPublic)
	created, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "digest-create", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 1,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "digest-slot", Key: "layout", ValueCode: "compact",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier1,
			Sources: []contracts.SnapshotSource{{MemoryID: "digest-source", ServerRevision: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.DecideSlot(ctx, contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "digest-reject", ParentVersion: created.SnapshotVersion},
		SlotID: "digest-slot", Decision: "reject",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "digest-unrelated", CompiledByModel: "worker", ParentVersion: 2, FromRevision: 1, ThroughRevision: 1,
	}); err != nil {
		t.Fatal(err)
	}
	rollback, err := ledger.Rollback(ctx, contracts.RollbackRequest{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "digest-rollback", ParentVersion: 3},
		TargetVersion: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rollback.SnapshotVersion != 4 {
		t.Fatalf("rollback version = %d", rollback.SnapshotVersion)
	}
	digest, err := ledger.PublishSnapshotDigest(ctx, "owner")
	if err != nil {
		t.Fatal(err)
	}
	if len(digest.Changes) != 3 ||
		digest.Changes[0].Change != "promoted" ||
		digest.Changes[1].Change != "rejected" ||
		digest.Changes[2].Change != "rolled_back" ||
		len(digest.Changes[2].SourceMemoryIDs) != 1 ||
		digest.Changes[2].SourceMemoryIDs[0] != "digest-source" {
		t.Fatalf("ordered digest changes = %+v", digest.Changes)
	}
	if _, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "digest-forget",
		Operation: contracts.MutationForget, MemoryID: "digest-source", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	digests, err := ledger.ListDigests(ctx, contracts.DigestQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"},
	})
	if err != nil || len(digests.Digests) != 1 || len(digests.Digests[0].Changes) != 0 {
		t.Fatalf("forgotten rollback digest = %+v, %v", digests.Digests, err)
	}
}

func TestSnapshotImmediateForgetSupersedeAndTurnTrace(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	ledger.SetClock(func() time.Time { return time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC) })
	seedClaim(t, ledger, "memory", "session", contracts.DataClassPublic)
	if _, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "compile", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 1,
	}); err != nil {
		t.Fatal(err)
	}
	manifest, err := ledger.RecordManifest(ctx, contracts.TurnContextManifest{
		OwnerID: "owner", DeviceID: "worker", LedgerEpoch: ledger.LedgerEpoch(),
		TurnID: "turn", RequestID: "request", ModelRoute: "local", Purpose: "assist",
		SnapshotVersion: 1, LoadedAspects: []contracts.AspectID{contracts.AspectCore},
		Materials: []contracts.TurnMaterial{{
			MaterialID: "material", Kind: "revision", RefID: "opaque",
			SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Sources: []contracts.SnapshotSource{{MemoryID: "memory", ServerRevision: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.RecordManifest(ctx, manifest); err != nil {
		t.Fatalf("manifest replay: %v", err)
	}
	_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "forget", SchemaVersion: "1",
		Operation: contracts.MutationForget, MemoryID: "memory", Actor: "user",
	})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := ledger.Trace(ctx, contracts.TurnTraceQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
		TurnID: "turn", LedgerEpoch: ledger.LedgerEpoch(), Passage: "invented",
	})
	if err != nil || len(trace.SuppliedContext) != 1 ||
		trace.SuppliedContext[0].Display != "[forgotten]" || trace.SuppliedContext[0].Material != nil ||
		len(trace.BestEffortAttribution) != 0 {
		t.Fatalf("forgotten trace: %#v, %v", trace, err)
	}
	read, err := ledger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"},
		Purpose: "assist", ModelRoute: "local", Aspect: contracts.AspectWork,
	})
	if err != nil || len(read.Slots) != 0 {
		t.Fatalf("read after forget: %#v, %v", read, err)
	}
}

func TestSnapshotForgetCannotResurrectOnEmptyCompileOrRollback(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	seedClaim(t, ledger, "forgotten-memory", "session", contracts.DataClassPublic)
	created, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "create-slot", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 1,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "forgotten-slot", Key: "layout", ValueCode: "compact",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier1,
			Sources: []contracts.SnapshotSource{{MemoryID: "forgotten-memory", ServerRevision: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.DecideSlot(ctx, contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "adopt-slot", ParentVersion: created.SnapshotVersion},
		SlotID: "forgotten-slot", Decision: "adopt",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "forget-slot-source",
		Operation: contracts.MutationForget, MemoryID: "forgotten-memory", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	compiled, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "empty-after-forget", CompiledByModel: "worker", ParentVersion: 2, FromRevision: 1, ThroughRevision: 2,
	})
	if err != nil || len(compiled.Slots) != 0 {
		t.Fatalf("empty compile resurrected forgotten slot: %+v, %v", compiled.Slots, err)
	}
	rollback, err := ledger.Rollback(ctx, contracts.RollbackRequest{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "rollback-after-forget", ParentVersion: 3},
		TargetVersion: 1,
	})
	if err != nil || len(rollback.Slots) != 0 {
		t.Fatalf("rollback exposed forgotten slot: %+v, %v", rollback.Slots, err)
	}
	replay, err := ledger.Rollback(ctx, contracts.RollbackRequest{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "rollback-after-forget", ParentVersion: 3},
		TargetVersion: 1,
	})
	if err != nil || len(replay.Slots) != 0 {
		t.Fatalf("rollback replay exposed forgotten slot: %+v, %v", replay.Slots, err)
	}
}

func TestSnapshotPinRetainsEverySourceAndRestrictedSensitivity(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	publicSource, restrictedSource := make([]contracts.SnapshotSource, 0, 2), make([]contracts.SnapshotSource, 0, 2)
	for _, source := range []struct {
		id        string
		dataClass contracts.DataClass
	}{
		{id: "public-source", dataClass: contracts.DataClassPublic},
		{id: "restricted-source", dataClass: contracts.DataClassRestricted},
	} {
		receipt, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: "owner", DeviceID: "user", ClientMutationID: "create-" + source.id,
			Operation: contracts.MutationCreate, MemoryID: source.id, RecordType: contracts.ClaimRecordPreference,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: source.dataClass, ContentType: "text/plain", ContentBody: "evidence", Actor: "user", PermittedRoutes: []string{"local-fast"},
			SourceType: "conversation", SourceID: source.id, AllowedPurposes: []string{"assist"},
		})
		if err != nil {
			t.Fatal(err)
		}
		entry := contracts.SnapshotSource{MemoryID: source.id, ServerRevision: receipt.ServerRevision}
		if source.id == "public-source" {
			publicSource = append(publicSource, entry)
		} else {
			restrictedSource = append(restrictedSource, entry)
		}
	}
	epoch := ledger.LedgerEpoch()
	created, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "multi-source-slot",
		CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 2,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "multi-source", Key: "layout", ValueCode: "compact",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier1,
			Sources: append(publicSource, restrictedSource...),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := ledger.DecideSlot(ctx, contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: epoch, CommandID: "pin-multi-source", ParentVersion: created.SnapshotVersion},
		SlotID: "multi-source", Decision: "pin",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(pinned.Slots) != 1 || len(pinned.Slots[0].Sources) != 2 {
		t.Fatalf("pin lost dependencies: %+v", pinned.Slots)
	}
	replayedPin, err := ledger.DecideSlot(ctx, contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: epoch, CommandID: "pin-multi-source", ParentVersion: created.SnapshotVersion},
		SlotID: "multi-source", Decision: "pin",
	})
	if err != nil || len(replayedPin.Slots) != 1 || len(replayedPin.Slots[0].Sources) != 2 {
		t.Fatalf("replayed pin: %+v, %v", replayedPin, err)
	}
	sourceIDs := map[string]bool{}
	for _, source := range pinned.Slots[0].Sources {
		sourceIDs[source.MemoryID] = true
	}
	if !sourceIDs["public-source"] || !sourceIDs["restricted-source"] {
		t.Fatalf("pin source IDs = %+v", pinned.Slots[0].Sources)
	}
	for _, source := range pinned.Slots[0].Sources {
		if source.MemoryID == "public-source" && source.ServerRevision != publicSource[0].ServerRevision+2 {
			t.Fatalf("pinned public source revision = %+v", source)
		}
	}
	read, err := ledger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"}, Aspect: contracts.AspectWork,
		Purpose: "assist", ModelRoute: "local-fast",
	})
	if err != nil || len(read.Slots) != 1 || read.Slots[0].SensitivityClass != contracts.DataClassRestricted {
		t.Fatalf("pinned sensitivity lost: %+v, %v", read.Slots, err)
	}
	cloudRead, err := ledger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"}, Aspect: contracts.AspectWork,
		Purpose: "assist", ModelRoute: "cloud-remote",
	})
	if err != nil || len(cloudRead.Slots) != 0 {
		t.Fatalf("restricted slot reached cloud route: %+v, %v", cloudRead.Slots, err)
	}
	slotManifest, err := ledger.RecordManifest(ctx, contracts.TurnContextManifest{
		OwnerID: "owner", DeviceID: "dispatcher", LedgerEpoch: epoch,
		TurnID: "pinned-slot-turn", RequestID: "pinned-slot-request",
		ModelRoute: "local-fast", Purpose: "assist", SnapshotVersion: pinned.SnapshotVersion,
		Materials: []contracts.TurnMaterial{{
			MaterialID: "pinned-slot-material", Kind: "slot", RefID: "multi-source",
			SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		}},
	})
		if err != nil || len(slotManifest.Materials) != 1 || len(slotManifest.Materials[0].Sources) != 2 {
		t.Fatalf("slot manifest sources = %+v, %v", slotManifest.Materials, err)
	}
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "forget-restricted-source",
		Operation: contracts.MutationForget, MemoryID: "restricted-source", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	read, err = ledger.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"}, Aspect: contracts.AspectWork,
		Purpose: "assist", ModelRoute: "local-fast",
	})
	if err != nil || len(read.Slots) != 0 {
		t.Fatalf("forget did not invalidate pinned dependencies: %+v, %v", read.Slots, err)
	}
	trace, err := ledger.Trace(ctx, contracts.TurnTraceQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"}, TurnID: "pinned-slot-turn",
	})
	if err != nil || len(trace.SuppliedContext) != 1 ||
		trace.SuppliedContext[0].Display != "[forgotten]" || trace.SuppliedContext[0].Material != nil {
		t.Fatalf("forgotten slot material trace = %+v, %v", trace, err)
	}
}

func TestSnapshotWorkerCannotExpireProtectedOrLiveSlots(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	protectedSource, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "create-protected-source",
		Operation: contracts.MutationCreate, MemoryID: "protected-source", RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPublic, ContentType: "text/plain", ContentBody: "evidence", Actor: "user",
		SourceType: "conversation", SourceID: "session", AllowedPurposes: []string{"assist"},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	ledger.SetClock(func() time.Time { return now })
	expiry := now.Add(time.Hour)
	created, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "protected-candidate", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 1,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "pinned-rule", Key: "external_send", ValueCode: "ask",
			Scope: "work", Aspect: contracts.AspectCore, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier3, Sources: []contracts.SnapshotSource{{MemoryID: "protected-source", ServerRevision: protectedSource.ServerRevision}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := ledger.DecideSlot(ctx, contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "pin-pinned-rule", ParentVersion: created.SnapshotVersion},
		SlotID: "pinned-rule", Decision: "pin",
	})
	if err != nil {
		t.Fatal(err)
	}
	if pinned.SnapshotVersion != 2 || pinned.BaseRevision != 1 {
		t.Fatalf("pinned snapshot = %+v", pinned)
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "expire-old-pinned-revision", CompiledByModel: "worker", ParentVersion: pinned.SnapshotVersion,
		FromRevision: 1, ThroughRevision: 2,
		Patches: []contracts.SnapshotPatch{{Op: contracts.OpExpire, SlotID: "pinned-rule"}},
	})
	if !errors.Is(err, ErrInvalidMutation) {
		t.Fatalf("expire slot with older pinned source revision error = %v", err)
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{
			OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
			CommandID: "expire-pinned-rule", CompiledByModel: "worker", ParentVersion: pinned.SnapshotVersion,
			FromRevision: 1, ThroughRevision: 2,
			Patches: []contracts.SnapshotPatch{{Op: contracts.OpExpire, SlotID: "pinned-rule"}},
		})
	if !errors.Is(err, ErrInvalidMutation) {
		t.Fatalf("expire protected slot error = %v", err)
	}
	liveSource, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "create-live-source",
		Operation: contracts.MutationCreate, MemoryID: "live-source", RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPublic, ContentType: "text/plain", ContentBody: "live", Actor: "user",
		SourceType: "conversation", SourceID: "live-session", AllowedPurposes: []string{"assist"},
	})
	if err != nil {
		t.Fatal(err)
	}
	live, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "create-live-context", CompiledByModel: "worker", ParentVersion: pinned.SnapshotVersion,
		FromRevision: pinned.BaseRevision, ThroughRevision: liveSource.ServerRevision,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "live-context", Key: "layout", ValueCode: "compact",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotActiveContext,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier1, Sources: []contracts.SnapshotSource{{MemoryID: "live-source", ServerRevision: liveSource.ServerRevision}},
			ExpiresAt: &expiry,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "expire-live-context", CompiledByModel: "worker", ParentVersion: live.SnapshotVersion,
		FromRevision: liveSource.ServerRevision, ThroughRevision: liveSource.ServerRevision,
		Patches: []contracts.SnapshotPatch{{Op: contracts.OpExpire, SlotID: "live-context"}},
	})
	if !errors.Is(err, ErrInvalidMutation) {
		t.Fatalf("expire live context error = %v", err)
	}
}

func TestSnapshotTier3AndReplayRedaction(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()
	seedClaim(t, ledger, "tier3-source", "tier3-session", contracts.DataClassPublic)
	created, err := ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "tier3-slot", CompiledByModel: "worker", ParentVersion: 0, FromRevision: 0, ThroughRevision: 1,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: "tier3-slot", Key: "external_send", ValueCode: "ask",
			Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences,
			Tag: contracts.TagObservedPattern, Tier: contracts.Tier3,
			Sources: []contracts.SnapshotSource{{MemoryID: "tier3-source", ServerRevision: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "expire-tier3", CompiledByModel: "worker", ParentVersion: created.SnapshotVersion,
		FromRevision: 1, ThroughRevision: 1,
		Patches: []contracts.SnapshotPatch{{Op: contracts.OpExpire, SlotID: "tier3-slot"}},
	})
	if !errors.Is(err, ErrInvalidMutation) {
		t.Fatalf("expire unpinned Tier3 slot error = %v", err)
	}
	decision := contracts.SlotDecision{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
			ExpectedLedgerEpoch: ledger.LedgerEpoch(), CommandID: "reject-tier3", ParentVersion: created.SnapshotVersion},
		SlotID: "tier3-slot", Decision: "reject",
	}
	if _, err := ledger.DecideSlot(ctx, decision); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "forget-tier3-source",
		Operation: contracts.MutationForget, MemoryID: "tier3-source", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	replay, err := ledger.DecideSlot(ctx, decision)
	if err != nil || len(replay.Slots) != 0 {
		t.Fatalf("decision replay disclosed forgotten slot: %+v, %v", replay.Slots, err)
	}
}

func seedClaim(t *testing.T, ledger *MemoryLedger, memoryID, session string, dataClass contracts.DataClass) {
	t.Helper()
	_, err := ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "device", ClientMutationID: memoryID, SchemaVersion: "1",
		Operation: contracts.MutationCreate, MemoryID: memoryID, RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
		DataClass: dataClass, ContentType: "text/plain", ContentBody: "evidence", Actor: "user",
		SourceType: "conversation", SourceID: session, AllowedPurposes: []string{"assist"},
	})
	if err != nil {
		t.Fatal(err)
	}
}
