package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type MemoryLedgerSnapshotState struct {
	versions   map[string][]contracts.UserSnapshot
	commands   map[string]commandReceipt
	proposals  map[string][]contracts.AspectProposal
	registered map[string]map[contracts.AspectID]bool
	rejected   map[string]map[string]bool
	manifests  map[string]manifestReceipt
	requests   map[string]string
	digests    map[string][]contracts.SnapshotDigest
	invalidated map[string]bool
}

type commandReceipt struct {
	hash   string
	result contracts.UserSnapshot
}

type manifestReceipt struct {
	requestHash string
	resultHash  string
	result      contracts.TurnContextManifest
}

func (m *MemoryLedger) snapshotStateLocked() *MemoryLedgerSnapshotState {
	if m.snapshot == nil {
		m.snapshot = &MemoryLedgerSnapshotState{
			versions:   map[string][]contracts.UserSnapshot{},
			commands:   map[string]commandReceipt{},
			proposals:  map[string][]contracts.AspectProposal{},
			registered: map[string]map[contracts.AspectID]bool{},
			rejected:   map[string]map[string]bool{},
			manifests:  map[string]manifestReceipt{},
			requests:   map[string]string{},
			digests:    map[string][]contracts.SnapshotDigest{},
			invalidated: map[string]bool{},
		}
	}
	return m.snapshot
}

func snapKey(owner, epoch string) string { return owner + "\x00" + epoch }

func cloneSnapshot(s contracts.UserSnapshot) contracts.UserSnapshot {
	s.Slots = append([]contracts.SnapshotSlot{}, s.Slots...)
	for i := range s.Slots {
		s.Slots[i].Sources = append([]contracts.SnapshotSource{}, s.Slots[i].Sources...)
		if s.Slots[i].ExpiresAt != nil {
			expiry := *s.Slots[i].ExpiresAt
			s.Slots[i].ExpiresAt = &expiry
		}
	}
	return s
}

func (m *MemoryLedger) redactInvalidSlotsLocked(ctx context.Context, snapshot contracts.UserSnapshot) contracts.UserSnapshot {
	snapshot = cloneSnapshot(snapshot)
	slots := snapshot.Slots[:0]
	for _, slot := range snapshot.Slots {
		live := len(slot.Sources) > 0 && memoryScopeAllowed(ctx, slot.Scope)
		for _, source := range slot.Sources {
			claim, revision := m.liveSourceLocked(snapshot.OwnerID, source)
			if claim == nil || revision == nil || !memoryScopeAllowed(ctx, claim.Scope) {
				live = false
				break
			}
		}
		if live {
			slots = append(slots, slot)
		}
	}
	snapshot.Slots = slots
	return snapshot
}

func (m *MemoryLedger) currentSnapshotLocked(owner string) contracts.UserSnapshot {
	state := m.snapshotStateLocked()
	key := snapKey(owner, m.ledgerEpoch)
	if len(state.versions[key]) == 0 {
		state.registered[key] = map[contracts.AspectID]bool{
			contracts.AspectCore: true, contracts.AspectWork: true,
			contracts.AspectPersonalDev: true, contracts.AspectDaily: true,
		}
		state.rejected[key] = map[string]bool{}
		state.versions[key] = []contracts.UserSnapshot{{
			OwnerID: owner, LedgerEpoch: m.ledgerEpoch, Slots: []contracts.SnapshotSlot{},
		}}
	}
	return state.versions[key][len(state.versions[key])-1]
}

func snapshotHeadRevision(m *MemoryLedger, owner string) int64 {
	var head int64
	for _, revision := range m.revisions {
		if revision.OwnerID == owner && revision.ServerRevision > head {
			head = revision.ServerRevision
		}
	}
	return head
}

func (m *MemoryLedger) liveSourceLocked(owner string, source contracts.SnapshotSource) (*contracts.SharedMemoryClaim, *contracts.SharedMemoryRevision) {
	invalidatedKey := snapKey(owner, m.ledgerEpoch) + "\x00" + source.MemoryID + "\x00" + fmt.Sprint(source.ServerRevision)
	if m.snapshot != nil && m.snapshot.invalidated[invalidatedKey] {
		return nil, nil
	}
	var revision *contracts.SharedMemoryRevision
	for i := range m.revisions {
		candidate := &m.revisions[i]
		if candidate.OwnerID == owner && candidate.MemoryID == source.MemoryID && candidate.ServerRevision == source.ServerRevision {
			revision = candidate
			break
		}
	}
	claim := m.claims[source.MemoryID]
	if claim == nil || claim.OwnerID != owner || claim.ForgottenAt != nil ||
		claim.ClaimStatus == contracts.ClaimForgotten || claim.ClaimStatus == contracts.ClaimSuperseded || revision == nil {
		return nil, revision
	}
	for _, newer := range m.revisions {
		if newer.OwnerID == owner && newer.MemoryID == source.MemoryID &&
			newer.ServerRevision > source.ServerRevision &&
			(newer.Operation == contracts.MutationCorrect || newer.Operation == contracts.MutationSupersede ||
				newer.Operation == contracts.MutationConflictResolve || newer.Operation == contracts.MutationForget) {
			return nil, revision
		}
	}
	return claim, revision
}

func (m *MemoryLedger) sourceInvalidationLocked(owner string, source contracts.SnapshotSource) string {
	if tombstone, ok := m.tombstones[source.MemoryID]; ok && tombstone.OwnerID == owner {
		return "[forgotten]"
	}
	claim := m.claims[source.MemoryID]
	if claim != nil && claim.OwnerID == owner && (claim.ForgottenAt != nil || claim.ClaimStatus == contracts.ClaimForgotten) {
		return "[forgotten]"
	}
	if claim != nil && claim.OwnerID == owner && claim.ClaimStatus == contracts.ClaimSuperseded {
		return "[superseded]"
	}
	if _, revision := m.liveSourceLocked(owner, source); revision == nil {
		return "[superseded]"
	}
	return ""
}

func (m *MemoryLedger) invalidateSnapshotSourcesLocked(owner, memoryID string, beforeRevision int64) {
	state := m.snapshotStateLocked()
	for _, revision := range m.revisions {
		if revision.OwnerID == owner && revision.MemoryID == memoryID &&
			(beforeRevision == 0 || revision.ServerRevision <= beforeRevision) {
			indexKey := snapKey(owner, m.ledgerEpoch) + "\x00" + memoryID + "\x00" + fmt.Sprint(revision.ServerRevision)
			state.invalidated[indexKey] = true
		}
	}
}

func (m *MemoryLedger) ReadSnapshot(ctx context.Context, query contracts.SnapshotQuery) (contracts.UserSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := snapshotIdentity(query.Identity); err != nil {
		return contracts.UserSnapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	snapshot := cloneSnapshot(m.currentSnapshotLocked(query.Identity.OwnerID))
	state := m.snapshotStateLocked()
	key := snapKey(query.Identity.OwnerID, m.ledgerEpoch)
	selected, err := ResolveSnapshotAspect(state.registered[key], query.Aspect, query.TaskTags)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	now := m.nowFn().UTC()
	visible := make([]contracts.SnapshotSlot, 0, len(snapshot.Slots))
	for _, slot := range snapshot.Slots {
		if slot.State != contracts.StateActive || !isLiveAt(slot.ExpiresAt, now) || !memoryScopeAllowed(ctx, slot.Scope) ||
			(slot.Aspect != contracts.AspectCore && slot.Aspect != selected) || state.rejected[key][slot.SlotID] {
			continue
		}
		live := len(slot.Sources) > 0
		permitted := true
		effectiveClass := contracts.DataClassPublic
		for _, source := range slot.Sources {
			claim, _ := m.liveSourceLocked(query.Identity.OwnerID, source)
			if claim == nil || !memoryScopeAllowed(ctx, claim.Scope) {
				live = false
				break
			}
			if classRank(claim.DataClass) > classRank(effectiveClass) {
				effectiveClass = claim.DataClass
			}
			if !contracts.PurposePermitted(query.Purpose, claim.AllowedPurposes) ||
				!contracts.RoutePermitsClaim(query.ModelRoute, claim.PermittedRoutes, claim.DataClass) {
				permitted = false
			}
		}
		if live && permitted {
			slot.SensitivityClass = effectiveClass
			visible = append(visible, slot)
		}
	}
	snapshot.Slots = visible
	return snapshot, nil
}

func classRank(class contracts.DataClass) int {
	switch class {
	case contracts.DataClassPublic:
		return 0
	case contracts.DataClassPersonal:
		return 1
	case contracts.DataClassSensitive:
		return 2
	case contracts.DataClassRestricted:
		return 3
	default:
		return 4
	}
}

func commandHash(payload any) string {
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (m *MemoryLedger) Compile(ctx context.Context, request contracts.CompileRequest) (contracts.UserSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if strings.TrimSpace(request.OwnerID) == "" || request.DeviceID == "" || request.CommandID == "" ||
		request.CompiledByModel == "" || request.ExpectedLedgerEpoch == "" {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	if request.ExpectedLedgerEpoch != m.ledgerEpoch {
		return contracts.UserSnapshot{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	hash := commandHash(request)
	state := m.snapshotStateLocked()
	key := snapKey(request.OwnerID, m.ledgerEpoch)
	commandKey := key + "\x00" + request.CommandID
	if previous, ok := state.commands[commandKey]; ok {
		if previous.hash != hash {
			return contracts.UserSnapshot{}, ErrIdempotencyMismatch
		}
		return m.redactInvalidSlotsLocked(ctx, previous.result), nil
	}
	parent := m.currentSnapshotLocked(request.OwnerID)
	if request.ParentVersion != parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	if request.FromRevision != parent.BaseRevision || request.ThroughRevision < request.FromRevision ||
		request.ThroughRevision > snapshotHeadRevision(m, request.OwnerID) {
		return contracts.UserSnapshot{}, fmt.Errorf("%w: invalid revision interval", ErrInvalidMutation)
	}
	slots := cloneSnapshot(parent).Slots
	proposals := append([]contracts.AspectProposal{}, state.proposals[key]...)
	now := m.nowFn().UTC()
	for _, patch := range request.Patches {
		if patch.Op == contracts.OpProposeNewAspect {
			if !validAspect(patch.Aspect) || patch.Aspect == contracts.AspectCore || patch.SlotID == "" ||
				state.registered[key][patch.Aspect] {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			pending := false
			for i := range proposals {
				if proposals[i].Aspect == patch.Aspect && proposals[i].Status == "pending" {
					pending = true
				}
			}
			if !pending {
				proposals = append(proposals, contracts.AspectProposal{
					ProposalID: patch.SlotID, Aspect: patch.Aspect,
					Sources: uniqueSources(patch.Sources), Status: "pending",
				})
			}
			continue
		}
		slotIndex := -1
		for i := range slots {
			if slots[i].SlotID == patch.SlotID {
				slotIndex = i
				break
			}
		}
		if patch.Op == contracts.OpExpire {
			if slotIndex < 0 || slots[slotIndex].Tier == contracts.Tier3 ||
				slots[slotIndex].Tag == contracts.TagUserStated || slots[slotIndex].Kind == contracts.SlotPinnedRules {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			hasUnliveSource := len(slots[slotIndex].Sources) == 0
			for _, source := range slots[slotIndex].Sources {
				storedClaim := m.claims[source.MemoryID]
				if storedClaim != nil && storedClaim.OwnerID == request.OwnerID && storedClaim.Pinned {
					return contracts.UserSnapshot{}, ErrInvalidMutation
				}
				claim, _ := m.liveSourceLocked(request.OwnerID, source)
				if claim != nil && claim.Pinned {
					return contracts.UserSnapshot{}, ErrInvalidMutation
				}
				if claim == nil {
					hasUnliveSource = true
				}
			}
			expiredContext := slots[slotIndex].Kind == contracts.SlotActiveContext &&
				!isLiveAt(slots[slotIndex].ExpiresAt, now)
			if !expiredContext && !hasUnliveSource {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			slots[slotIndex].State = contracts.StateExpired
			continue
		}
		if !state.registered[key][patch.Aspect] || !validPreference(patch.Key, patch.ValueCode, patch.Tier) ||
			patch.Tag == contracts.TagUserStated || patch.Kind == contracts.SlotPinnedRules {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		sources := uniqueSources(patch.Sources)
		for _, source := range sources {
			existingSource := false
			if slotIndex >= 0 {
				for _, oldSource := range slots[slotIndex].Sources {
					if oldSource == source {
						existingSource = true
					}
				}
			}
			if existingSource {
				continue
			}
			if source.ServerRevision <= request.FromRevision || source.ServerRevision > request.ThroughRevision {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			if _, revision := m.liveSourceLocked(request.OwnerID, source); revision == nil {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
		}
		if patch.Op != contracts.OpAddCandidate && patch.Op != contracts.OpReinforce && patch.Op != contracts.OpProposeSupersede {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if slotIndex >= 0 && (slots[slotIndex].Tag == contracts.TagUserStated || slots[slotIndex].Kind == contracts.SlotPinnedRules) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if slotIndex >= 0 && (slots[slotIndex].Aspect != patch.Aspect || slots[slotIndex].Key != patch.Key ||
			slots[slotIndex].Scope != patch.Scope || slots[slotIndex].ValueCode != patch.ValueCode) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		contradiction := false
		for _, slot := range slots {
			if slot.State != contracts.StateActive && slot.State != contracts.StateCandidate {
				continue
			}
			if slot.Aspect == patch.Aspect && slot.Key == patch.Key && slot.Scope == patch.Scope && slot.ValueCode != patch.ValueCode {
				contradiction = true
			}
			if slot.Aspect == contracts.AspectCore && slot.Kind == contracts.SlotPinnedRules &&
				slot.Key == patch.Key && slot.Scope == patch.Scope && slot.ValueCode != patch.ValueCode {
				contradiction = true
			}
		}
		if slotIndex < 0 {
			slots = append(slots, contracts.SnapshotSlot{
				SlotID: patch.SlotID, Key: patch.Key, ValueCode: patch.ValueCode, Scope: patch.Scope,
				Aspect: patch.Aspect, Kind: patch.Kind, Tag: patch.Tag, Tier: patch.Tier,
				State: contracts.StateCandidate, Sources: []contracts.SnapshotSource{},
				LastReinforcedAt: now, ExpiresAt: patch.ExpiresAt,
			})
			slotIndex = len(slots) - 1
		}
		slots[slotIndex].Sources = uniqueSources(append(slots[slotIndex].Sources, sources...))
		slots[slotIndex].EvidenceCount = len(sessionsForSlot(m, request.OwnerID, slots[slotIndex]))
		slots[slotIndex].LastReinforcedAt = now
		if contradiction {
			slots[slotIndex].State = contracts.StateReview
		} else if slots[slotIndex].Tier == contracts.Tier3 {
			slots[slotIndex].State = contracts.StateCandidate
		} else if slots[slotIndex].Tier == contracts.Tier1 && slots[slotIndex].EvidenceCount >= 2 ||
			slots[slotIndex].Tier == contracts.Tier2 && slots[slotIndex].EvidenceCount >= 3 {
			slots[slotIndex].State = contracts.StateActive
		} else {
			slots[slotIndex].State = contracts.StateCandidate
		}
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i].SlotID < slots[j].SlotID })
	next := contracts.UserSnapshot{
		OwnerID: request.OwnerID, LedgerEpoch: m.ledgerEpoch, SnapshotVersion: parent.SnapshotVersion + 1,
		ParentVersion: parent.SnapshotVersion, BaseRevision: request.ThroughRevision,
		CompiledByModel: request.CompiledByModel, CreatedAt: now, Slots: slots,
	}
	state.versions[key] = append(state.versions[key], next)
	state.proposals[key] = proposals
	state.commands[commandKey] = commandReceipt{hash: hash, result: cloneSnapshot(next)}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.UserSnapshot{}, err
	}
	return m.redactInvalidSlotsLocked(ctx, next), nil
}

func sessionsForSlot(m *MemoryLedger, owner string, slot contracts.SnapshotSlot) map[string]bool {
	sessions := map[string]bool{}
	for _, source := range slot.Sources {
		_, revision := m.liveSourceLocked(owner, source)
		if revision == nil {
			continue
		}
		session := revision.SourceID
		if session == "" {
			session = revision.SourceDeviceID
		}
		if session != "" {
			sessions[session] = true
		}
	}
	return sessions
}

func (m *MemoryLedger) ListProposals(ctx context.Context, identity contracts.Identity) (contracts.ProposalList, error) {
	if err := ctx.Err(); err != nil {
		return contracts.ProposalList{}, err
	}
	if err := snapshotIdentity(identity); err != nil {
		return contracts.ProposalList{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentSnapshotLocked(identity.OwnerID)
	proposals := append([]contracts.AspectProposal{}, m.snapshotStateLocked().proposals[snapKey(identity.OwnerID, m.ledgerEpoch)]...)
	pending := make([]contracts.AspectProposal, 0, len(proposals))
	for _, proposal := range proposals {
		if proposal.Status == "pending" {
			pending = append(pending, proposal)
		}
	}
	return contracts.ProposalList{Proposals: pending}, nil
}

func (m *MemoryLedger) controlCommitLocked(key string, parent contracts.UserSnapshot, slots []contracts.SnapshotSlot) contracts.UserSnapshot {
	next := contracts.UserSnapshot{
		OwnerID: parent.OwnerID, LedgerEpoch: parent.LedgerEpoch, SnapshotVersion: parent.SnapshotVersion + 1,
		ParentVersion: parent.SnapshotVersion, BaseRevision: parent.BaseRevision, CompiledByModel: parent.CompiledByModel,
		CreatedAt: m.nowFn().UTC(), Slots: slots,
	}
	state := m.snapshotStateLocked()
	state.versions[key] = append(state.versions[key], next)
	return next
}

func validateWrite(write contracts.Write) error {
	if err := snapshotIdentity(write.Identity); err != nil {
		return err
	}
	if write.CommandID == "" {
		return ErrSnapshotInvalid
	}
	return nil
}

func (m *MemoryLedger) commandReplayLocked(ctx context.Context, key, commandID, hash string) (contracts.UserSnapshot, bool, error) {
	if previous, ok := m.snapshotStateLocked().commands[key+"\x00"+commandID]; ok {
		if previous.hash != hash {
			return contracts.UserSnapshot{}, true, ErrIdempotencyMismatch
		}
		return m.redactInvalidSlotsLocked(ctx, previous.result), true, nil
	}
	return contracts.UserSnapshot{}, false, nil
}

func (m *MemoryLedger) DecideAspect(ctx context.Context, request contracts.AspectDecision) (contracts.UserSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := validateWrite(request.Write); err != nil || request.ProposalID == "" ||
		(request.Decision != "confirm" && request.Decision != "reject") {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	if request.Write.ExpectedLedgerEpoch != "" && request.Write.ExpectedLedgerEpoch != m.ledgerEpoch {
		return contracts.UserSnapshot{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	hash := commandHash(request)
	key := snapKey(request.Write.Identity.OwnerID, m.ledgerEpoch)
	if replay, ok, err := m.commandReplayLocked(ctx, key, request.Write.CommandID, hash); err != nil || ok {
		return replay, err
	}
	parent := m.currentSnapshotLocked(request.Write.Identity.OwnerID)
	if request.Write.ParentVersion != parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	state := m.snapshotStateLocked()
	proposalIndex := -1
	for i, proposal := range state.proposals[key] {
		if proposal.ProposalID == request.ProposalID && proposal.Status == "pending" {
			proposalIndex = i
			break
		}
	}
	if proposalIndex < 0 {
		return contracts.UserSnapshot{}, ErrInvalidMutation
	}
	proposal := state.proposals[key][proposalIndex]
	if request.Decision == "confirm" {
		state.registered[key][proposal.Aspect] = true
	}
	state.proposals[key][proposalIndex].Status = map[bool]string{true: "confirmed", false: "rejected"}[request.Decision == "confirm"]
	next := m.controlCommitLocked(key, parent, cloneSnapshot(parent).Slots)
	state.commands[key+"\x00"+request.Write.CommandID] = commandReceipt{hash: hash, result: cloneSnapshot(next)}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.UserSnapshot{}, err
	}
	return m.redactInvalidSlotsLocked(ctx, next), nil
}

func (m *MemoryLedger) DecideSlot(ctx context.Context, request contracts.SlotDecision) (contracts.UserSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := validateWrite(request.Write); err != nil || request.SlotID == "" ||
		(request.Decision != "adopt" && request.Decision != "reject" && request.Decision != "pin") {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	if request.Write.ExpectedLedgerEpoch != "" && request.Write.ExpectedLedgerEpoch != m.ledgerEpoch {
		return contracts.UserSnapshot{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	hash := commandHash(request)
	key := snapKey(request.Write.Identity.OwnerID, m.ledgerEpoch)
	if replay, ok, err := m.commandReplayLocked(ctx, key, request.Write.CommandID, hash); err != nil || ok {
		return replay, err
	}
	parent := m.currentSnapshotLocked(request.Write.Identity.OwnerID)
	if request.Write.ParentVersion != parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	slots := cloneSnapshot(parent).Slots
	index := -1
	for i := range slots {
		if slots[i].SlotID == request.SlotID {
			index = i
			break
		}
	}
	if index < 0 {
		return contracts.UserSnapshot{}, ErrSnapshotNotFound
	}
	state := m.snapshotStateLocked()
	switch request.Decision {
	case "adopt":
		if slots[index].Tier == contracts.Tier3 || (slots[index].State != contracts.StateCandidate && slots[index].State != contracts.StateReview) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if slots[index].Tier == contracts.Tier2 && slots[index].EvidenceCount < 1 {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		slots[index].State = contracts.StateActive
	case "reject":
		slots[index].State = contracts.StateRejected
	case "pin":
		if len(slots[index].Sources) == 0 {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		var pinnedClaim *contracts.SharedMemoryClaim
		for _, source := range slots[index].Sources {
			claim, _ := m.liveSourceLocked(request.Write.Identity.OwnerID, source)
			if claim == nil {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			if claim.VerificationState == contracts.VerifyUserVerified && pinnedClaim == nil {
				pinnedClaim = claim
			}
		}
		if pinnedClaim == nil {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		updatedClaim := *pinnedClaim
		updatedClaim.Pinned = true
		updatedClaim.VerificationState = contracts.VerifyUserVerified
		updatedClaim.RecordType = contracts.ClaimRecordPreference
		m.nextRev++
		prior := m.claims[pinnedClaim.MemoryID].CurrentRevision
		updatedClaim.CurrentRevision = m.nextRev
		m.claims[pinnedClaim.MemoryID] = &updatedClaim
		revision := contracts.SharedMemoryRevision{
			ServerRevision: m.nextRev, MemoryID: updatedClaim.MemoryID, OwnerID: updatedClaim.OwnerID,
			SchemaVersion: updatedClaim.SchemaVersion, Operation: contracts.MutationCorrect, BaseRevision: prior,
			PriorRevision: &prior, DeviceID: request.Write.Identity.DeviceID, ClientMutationID: request.Write.CommandID,
			PayloadSHA256: hash, RecordType: contracts.ClaimRecordPreference, Scope: updatedClaim.Scope,
			Subject: updatedClaim.Subject, ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: updatedClaim.DataClass, AllowedPurposes: updatedClaim.AllowedPurposes, PermittedRoutes: updatedClaim.PermittedRoutes,
			Tags: append([]string(nil), updatedClaim.Tags...),
			Pinned: true, ContentType: updatedClaim.ContentType, ContentBody: updatedClaim.ContentBody,
			ContentJSON: updatedClaim.ContentJSON, ArtifactRefs: updatedClaim.ArtifactRefs, Actor: updatedClaim.Actor,
			SourceDeviceID: updatedClaim.SourceDeviceID, SourceType: updatedClaim.SourceType, SourceID: updatedClaim.SourceID,
			RecordedAt: m.nowFn().UTC(),
		}
		m.revisions = append(m.revisions, revision)
		m.invalidateSnapshotSourcesLocked(pinnedClaim.OwnerID, pinnedClaim.MemoryID, prior)
		updatedSources := make([]contracts.SnapshotSource, 0, len(slots[index].Sources))
		for _, source := range slots[index].Sources {
			if source.MemoryID == pinnedClaim.MemoryID {
				source = contracts.SnapshotSource{MemoryID: pinnedClaim.MemoryID, ServerRevision: m.nextRev}
			}
			updatedSources = append(updatedSources, source)
		}
		slots[index].Sources = uniqueSources(updatedSources)
		slots[index].SensitivityClass = contracts.DataClassPublic
		for _, source := range slots[index].Sources {
			claim, _ := m.liveSourceLocked(request.Write.Identity.OwnerID, source)
			if claim != nil && classRank(claim.DataClass) > classRank(slots[index].SensitivityClass) {
				slots[index].SensitivityClass = claim.DataClass
			}
		}
		slots[index].Kind = contracts.SlotPinnedRules
		slots[index].Tag = contracts.TagUserStated
		slots[index].State = contracts.StateActive
	}
	if state.rejected[key] == nil {
		state.rejected[key] = map[string]bool{}
	}
	if request.Decision == "reject" {
		state.rejected[key][request.SlotID] = true
	}
	next := m.controlCommitLocked(key, parent, slots)
	state.commands[key+"\x00"+request.Write.CommandID] = commandReceipt{hash: hash, result: cloneSnapshot(next)}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.UserSnapshot{}, err
	}
	return m.redactInvalidSlotsLocked(ctx, next), nil
}

func (m *MemoryLedger) Rollback(ctx context.Context, request contracts.RollbackRequest) (contracts.UserSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := validateWrite(request.Write); err != nil || request.TargetVersion < 0 {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	if request.Write.ExpectedLedgerEpoch != "" && request.Write.ExpectedLedgerEpoch != m.ledgerEpoch {
		return contracts.UserSnapshot{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	hash := commandHash(request)
	key := snapKey(request.Write.Identity.OwnerID, m.ledgerEpoch)
	if replay, ok, err := m.commandReplayLocked(ctx, key, request.Write.CommandID, hash); err != nil || ok {
		return replay, err
	}
	parent := m.currentSnapshotLocked(request.Write.Identity.OwnerID)
	if request.Write.ParentVersion != parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	if request.TargetVersion >= parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrInvalidMutation
	}
	state := m.snapshotStateLocked()
	slots := cloneSnapshot(state.versions[key][request.TargetVersion]).Slots
	now := m.nowFn().UTC()
	for i := range slots {
		if state.rejected[key][slots[i].SlotID] {
			slots[i].State = contracts.StateRejected
			continue
		}
		if !isLiveAt(slots[i].ExpiresAt, now) {
			slots[i].State = contracts.StateExpired
			continue
		}
		for _, source := range slots[i].Sources {
			if m.sourceInvalidationLocked(request.Write.Identity.OwnerID, source) != "" {
				slots[i].State = contracts.StateExpired
				break
			}
		}
	}
	filtered := slots[:0]
	for _, slot := range slots {
		if len(slot.Sources) == 0 {
			continue
		}
		valid := true
		for _, source := range slot.Sources {
			if m.sourceInvalidationLocked(request.Write.Identity.OwnerID, source) != "" {
				valid = false
				break
			}
		}
		if valid {
			filtered = append(filtered, slot)
		}
	}
	slots = filtered
	next := m.controlCommitLocked(key, parent, slots)
	state.commands[key+"\x00"+request.Write.CommandID] = commandReceipt{hash: hash, result: cloneSnapshot(next)}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.UserSnapshot{}, err
	}
	return m.redactInvalidSlotsLocked(ctx, next), nil
}

var lowerSHA256 = regexp.MustCompile(`^[0-9a-f]{64}$`)

func cloneManifest(manifest contracts.TurnContextManifest) contracts.TurnContextManifest {
	manifest.LoadedAspects = append([]contracts.AspectID{}, manifest.LoadedAspects...)
	manifest.Materials = append([]contracts.TurnMaterial{}, manifest.Materials...)
	for i := range manifest.Materials {
		manifest.Materials[i].Sources = append([]contracts.SnapshotSource{}, manifest.Materials[i].Sources...)
	}
	return manifest
}

func canonicalManifestHash(manifest contracts.TurnContextManifest, epoch string) string {
	canonical := cloneManifest(manifest)
	canonical.RecordedAt = time.Time{}
	canonical.LedgerEpoch = epoch
	sort.Slice(canonical.LoadedAspects, func(i, j int) bool { return canonical.LoadedAspects[i] < canonical.LoadedAspects[j] })
	for i := range canonical.Materials {
		canonical.Materials[i].Sources = uniqueSources(canonical.Materials[i].Sources)
	}
	return commandHash(canonical)
}

func (m *MemoryLedger) RecordManifest(ctx context.Context, manifest contracts.TurnContextManifest) (contracts.TurnContextManifest, error) {
	if err := ctx.Err(); err != nil {
		return contracts.TurnContextManifest{}, err
	}
	if manifest.OwnerID == "" || manifest.DeviceID == "" || manifest.TurnID == "" || manifest.RequestID == "" ||
		manifest.ModelRoute == "" || manifest.Purpose == "" || manifest.LedgerEpoch == "" {
		return contracts.TurnContextManifest{}, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	if manifest.LedgerEpoch != m.ledgerEpoch {
		return contracts.TurnContextManifest{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	state := m.snapshotStateLocked()
	key := snapKey(manifest.OwnerID, manifest.LedgerEpoch)
	m.currentSnapshotLocked(manifest.OwnerID)
	requestHash := canonicalManifestHash(manifest, m.ledgerEpoch)
	turnKey := key + "\x00" + manifest.TurnID
	reqKey := key + "\x00" + manifest.RequestID
	if previous, ok := state.manifests[turnKey]; ok {
		if previous.requestHash != requestHash && previous.resultHash != requestHash {
			return contracts.TurnContextManifest{}, ErrManifestConflict
		}
		return cloneManifest(previous.result), nil
	}
	if oldTurn, ok := state.requests[reqKey]; ok {
		if oldTurn != manifest.TurnID {
			return contracts.TurnContextManifest{}, ErrManifestConflict
		}
		previous := state.manifests[key+"\x00"+oldTurn]
		if previous.requestHash != requestHash && previous.resultHash != requestHash {
			return contracts.TurnContextManifest{}, ErrManifestConflict
		}
		return cloneManifest(previous.result), nil
	}
	if manifest.SnapshotVersion < 0 || manifest.SnapshotVersion >= int64(len(state.versions[key])) {
		return contracts.TurnContextManifest{}, ErrSnapshotNotFound
	}
	seen := map[string]bool{}
	version := state.versions[key][manifest.SnapshotVersion]
	normalized := make([]contracts.TurnMaterial, len(manifest.Materials))
	copy(normalized, manifest.Materials)
	for i := range normalized {
		material := &normalized[i]
		if material.MaterialID == "" || material.RefID == "" || !lowerSHA256.MatchString(material.SHA256) || seen[material.MaterialID] {
			return contracts.TurnContextManifest{}, ErrSnapshotInvalid
		}
		seen[material.MaterialID] = true
		switch material.Kind {
		case "slot", "revision", "attachment", "external", "tool":
		default:
			return contracts.TurnContextManifest{}, ErrSnapshotInvalid
		}
		if material.Kind == "slot" {
			if len(material.Sources) != 0 {
				return contracts.TurnContextManifest{}, ErrSnapshotInvalid
			}
			var found *contracts.SnapshotSlot
			for j := range version.Slots {
				if version.Slots[j].SlotID == material.RefID {
					found = &version.Slots[j]
					break
				}
			}
			if found == nil || found.State != contracts.StateActive || !isLiveAt(found.ExpiresAt, m.nowFn().UTC()) ||
				len(found.Sources) == 0 {
				return contracts.TurnContextManifest{}, ErrSnapshotInvalid
			}
			for _, source := range found.Sources {
				if _, revision := m.liveSourceLocked(manifest.OwnerID, source); revision == nil {
					return contracts.TurnContextManifest{}, ErrSnapshotInvalid
				}
			}
			material.Sources = uniqueSources(append(material.Sources, found.Sources...))
		}
		if len(material.Sources) == 0 && (material.Kind == "revision" || material.Kind == "slot") {
			return contracts.TurnContextManifest{}, ErrSnapshotInvalid
		}
		for _, source := range material.Sources {
			claim, revision := m.liveSourceLocked(manifest.OwnerID, source)
			if claim == nil || revision == nil ||
				!contracts.PurposePermitted(manifest.Purpose, claim.AllowedPurposes) ||
				!contracts.RoutePermitsClaim(manifest.ModelRoute, claim.PermittedRoutes, claim.DataClass) {
				return contracts.TurnContextManifest{}, ErrSnapshotInvalid
			}
		}
	}
	manifest.Materials = normalized
	manifest.RecordedAt = m.nowFn().UTC()
	resultHash := canonicalManifestHash(manifest, m.ledgerEpoch)
	state.manifests[turnKey] = manifestReceipt{requestHash: requestHash, resultHash: resultHash, result: cloneManifest(manifest)}
	state.requests[reqKey] = manifest.TurnID
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.TurnContextManifest{}, err
	}
	return cloneManifest(manifest), nil
}

func (m *MemoryLedger) Trace(ctx context.Context, query contracts.TurnTraceQuery) (contracts.TurnContextTraceResponse, error) {
	if err := ctx.Err(); err != nil {
		return contracts.TurnContextTraceResponse{}, err
	}
	if err := snapshotIdentity(query.Identity); err != nil {
		return contracts.TurnContextTraceResponse{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	epoch := strings.TrimSpace(query.LedgerEpoch)
	if epoch == "" {
		epoch = m.ledgerEpoch
	}
	key := snapKey(query.Identity.OwnerID, epoch) + "\x00" + query.TurnID
	receipt, ok := m.snapshotStateLocked().manifests[key]
	if !ok {
		return contracts.TurnContextTraceResponse{}, ErrSnapshotNotFound
	}
	manifest := receipt.result
	response := contracts.TurnContextTraceResponse{
		TurnID: manifest.TurnID, RequestID: manifest.RequestID, LedgerEpoch: manifest.LedgerEpoch,
		ModelRoute: manifest.ModelRoute, Purpose: manifest.Purpose, SnapshotVersion: manifest.SnapshotVersion,
		LoadedAspects: append([]contracts.AspectID{}, manifest.LoadedAspects...),
		SuppliedContext: []contracts.TraceMaterial{}, BestEffortAttribution: []contracts.TurnAttribution{},
	}
	visible := map[string]bool{}
	for _, material := range manifest.Materials {
		display := "supplied"
		for _, source := range material.Sources {
			status := m.sourceInvalidationLocked(manifest.OwnerID, source)
			if status == "[forgotten]" {
				display = status
				break
			}
			if status == "[superseded]" && display != "[forgotten]" {
				display = status
			}
		}
		var materialCopy *contracts.TurnMaterial
		if display == "supplied" {
			copy := material
			materialCopy = &copy
			visible[material.MaterialID] = true
		}
		response.SuppliedContext = append(response.SuppliedContext, contracts.TraceMaterial{
			MaterialID: material.MaterialID, Kind: material.Kind, Display: display, Material: materialCopy,
		})
	}
	if query.Passage != "" {
		ids := make([]string, 0, len(visible))
		for _, material := range manifest.Materials {
			if visible[material.MaterialID] {
				ids = append(ids, material.MaterialID)
			}
		}
		if len(ids) > 0 {
			response.BestEffortAttribution = append(response.BestEffortAttribution, contracts.TurnAttribution{
				Passage: query.Passage, MaterialIDs: ids,
			})
		}
	}
	return response, nil
}

func (m *MemoryLedger) ListDigests(ctx context.Context, query contracts.DigestQuery) (contracts.DigestList, error) {
	if err := ctx.Err(); err != nil {
		return contracts.DigestList{}, err
	}
	if err := snapshotIdentity(query.Identity); err != nil {
		return contracts.DigestList{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	digests := []contracts.SnapshotDigest{}
	for _, digest := range m.snapshotStateLocked().digests[snapKey(query.Identity.OwnerID, m.ledgerEpoch)] {
		if digest.ToVersion > query.AfterVersion {
			digest.Changes = append([]contracts.SnapshotChange{}, digest.Changes...)
			changes := digest.Changes[:0]
			for _, change := range digest.Changes {
				if !m.digestChangeInvalidLocked(query.Identity.OwnerID, change) {
					changes = append(changes, change)
				}
			}
			digest.Changes = changes
			digests = append(digests, digest)
		}
	}
	return contracts.DigestList{Digests: digests}, nil
}

func (m *MemoryLedger) digestChangeInvalidLocked(owner string, change contracts.SnapshotChange) bool {
	for _, memoryID := range change.SourceMemoryIDs {
		if tombstone, ok := m.tombstones[memoryID]; ok && tombstone.OwnerID == owner {
			return true
		}
		if claim := m.claims[memoryID]; claim != nil && claim.OwnerID == owner &&
			(claim.ForgottenAt != nil || claim.ClaimStatus == contracts.ClaimForgotten ||
				claim.ClaimStatus == contracts.ClaimSuperseded) {
			return true
		}
		for _, revision := range m.revisions {
			if revision.OwnerID == owner && revision.MemoryID == memoryID &&
				m.sourceInvalidationLocked(owner, contracts.SnapshotSource{MemoryID: memoryID, ServerRevision: revision.ServerRevision}) != "" {
				return true
			}
		}
	}
	return false
}

func (m *MemoryLedger) PublishSnapshotDigest(ctx context.Context, owner string) (*contracts.SnapshotDigest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(owner) == "" {
		return nil, ErrSnapshotInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.snapshotStateLocked()
	key := snapKey(owner, m.ledgerEpoch)
	versions := state.versions[key]
	if len(versions) < 2 {
		return nil, nil
	}
	from := int64(0)
	if count := len(state.digests[key]); count > 0 {
		from = state.digests[key][count-1].ToVersion
	}
	to := versions[len(versions)-1].SnapshotVersion
	if from >= to {
		return nil, nil
	}
	changes := make([]contracts.SnapshotChange, 0)
	for version := from + 1; version <= to; version++ {
		previous := map[string]contracts.SnapshotSlot{}
		for _, slot := range versions[version-1].Slots {
			previous[slot.SlotID] = slot
		}
		current := map[string]contracts.SnapshotSlot{}
		stepChanges := make([]contracts.SnapshotChange, 0)
		for _, slot := range versions[version].Slots {
			current[slot.SlotID] = slot
			old, existed := previous[slot.SlotID]
			if existed && old.ValueCode == slot.ValueCode && old.State == slot.State && old.Kind == slot.Kind {
				continue
			}
			change := "promoted"
			if slot.State == contracts.StateRejected {
				change = "rejected"
			} else if slot.Kind == contracts.SlotPinnedRules {
				change = "pinned"
			} else if existed {
				change = "modified"
			}
			ids := make([]string, 0, len(slot.Sources))
			forgotten := false
			for _, source := range slot.Sources {
				status := m.sourceInvalidationLocked(owner, source)
				if status == "[forgotten]" || status == "[superseded]" {
					forgotten = true
					break
				}
				ids = append(ids, source.MemoryID)
			}
			if forgotten {
				continue
			}
			sort.Strings(ids)
			stepChanges = append(stepChanges, contracts.SnapshotChange{
				SlotID: slot.SlotID, Change: change, SourceMemoryIDs: uniqueStrings(ids),
			})
		}
		for slotID, slot := range previous {
			if _, exists := current[slotID]; !exists {
				ids := make([]string, 0, len(slot.Sources))
				for _, source := range slot.Sources {
					ids = append(ids, source.MemoryID)
				}
				stepChanges = append(stepChanges, contracts.SnapshotChange{
					SlotID: slotID, Change: "rolled_back", SourceMemoryIDs: uniqueStrings(ids),
				})
			}
		}
		sort.Slice(stepChanges, func(i, j int) bool { return stepChanges[i].SlotID < stepChanges[j].SlotID })
		for _, change := range stepChanges {
			if !m.digestChangeInvalidLocked(owner, change) {
				changes = append(changes, change)
			}
		}
	}
	digest := contracts.SnapshotDigest{
		DigestID: deterministicID("digest", owner, m.ledgerEpoch, fmt.Sprint(to)),
		LedgerEpoch: m.ledgerEpoch, FromVersion: from, ToVersion: to, Changes: changes,
	}
	state.digests[key] = append(state.digests[key], digest)
	m.appendOutboxLocked(contracts.DeviceOutboxEvent{
		EventID: digest.DigestID, OwnerID: owner, TargetDeviceID: "",
		OriginKind: contracts.OutboxOriginSnapshotDiff, SourceLabel: "snapshot",
		Payload: mustJSON(digest), CreatedAt: m.nowFn().UTC(),
	})
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return nil, err
	}
	return &digest, nil
}

func uniqueStrings(values []string) []string {
	seen := map[string]bool{}
	result := make([]string, 0, len(values))
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			result = append(result, value)
		}
	}
	return result
}

var _ SnapshotStore = (*MemoryLedger)(nil)
