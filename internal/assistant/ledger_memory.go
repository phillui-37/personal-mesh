package assistant

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type deviceMutationKey struct {
	deviceID         string
	clientMutationID string
}

type deviceOwnerKey struct {
	deviceID string
	ownerID  string
}

func (key deviceMutationKey) MarshalText() ([]byte, error) {
	return []byte(key.deviceID + "\x00" + key.clientMutationID), nil
}

func (key *deviceMutationKey) UnmarshalText(text []byte) error {
	parts := strings.SplitN(string(text), "\x00", 2)
	if len(parts) != 2 {
		return errors.New("invalid persisted memory mutation key")
	}
	key.deviceID, key.clientMutationID = parts[0], parts[1]
	return nil
}

func (key deviceOwnerKey) MarshalText() ([]byte, error) {
	return []byte(key.deviceID + "\x00" + key.ownerID), nil
}

func (key *deviceOwnerKey) UnmarshalText(text []byte) error {
	parts := strings.SplitN(string(text), "\x00", 2)
	if len(parts) != 2 {
		return errors.New("invalid persisted device owner key")
	}
	key.deviceID, key.ownerID = parts[0], parts[1]
	return nil
}

// MemoryLedger is a thread-safe in-memory SharedMemoryStore implementing D16/M1 semantics.
type MemoryLedger struct {
	mu            sync.Mutex
	nowFn         func() time.Time
	ledgerEpoch   string
	nextRev       int64
	nextOutbox    int64
	claims        map[string]*contracts.SharedMemoryClaim
	revisions     []contracts.SharedMemoryRevision
	tombstones    map[string]contracts.MemoryTombstone
	conflicts     map[string]*contracts.MemoryConflict
	receipts      map[deviceMutationKey]contracts.MemoryMutationReceipt
	cursors       map[deviceOwnerKey]int64
	audits        []contracts.MemoryRetrievalAudit
	outbox        []contracts.DeviceOutboxEvent
	outboxByID    map[string]int64
	outboxAcks    map[int64]map[string]time.Time
	snapshot      *MemoryLedgerSnapshotState
	handoffState  *handoffRoutineMemoryState
	routeResolver RouteEnvelopeResolver
	statePath     string
	persistErr    error
	candidates      *MemoryCandidateStore
	tags            map[string]*MemoryTag
	claimTags       map[string]map[string]struct{}
	maxActiveTagsFn func() int
}

// NewMemoryLedger creates an initialized in-memory SharedMemoryStore.
func NewMemoryLedger() *MemoryLedger {
	epochBytes := make([]byte, 8)
	if _, err := rand.Read(epochBytes); err != nil {
		panic(fmt.Errorf("generate memory ledger epoch: %w", err))
	}
	return &MemoryLedger{
		nowFn:       func() time.Time { return time.Now().UTC() },
		ledgerEpoch: "epoch-" + hex.EncodeToString(epochBytes),
		claims:      make(map[string]*contracts.SharedMemoryClaim),
		tombstones:  make(map[string]contracts.MemoryTombstone),
		conflicts:   make(map[string]*contracts.MemoryConflict),
		receipts:    make(map[deviceMutationKey]contracts.MemoryMutationReceipt),
		cursors:     make(map[deviceOwnerKey]int64),
		outboxByID:  make(map[string]int64),
		outboxAcks:  make(map[int64]map[string]time.Time),
		candidates:  NewMemoryCandidateStore(nil),
		tags:        make(map[string]*MemoryTag),
		claimTags:   make(map[string]map[string]struct{}),
	}
}

func (m *MemoryLedger) memoryCandidateStore() *MemoryCandidateStore { return m.candidates }

func (m *MemoryLedger) LedgerEpoch() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ledgerEpoch
}

func (m *MemoryLedger) SetLedgerEpoch(epoch string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldEpoch, oldCursors := m.ledgerEpoch, m.cursors
	m.ledgerEpoch = epoch
	m.cursors = make(map[deviceOwnerKey]int64)
	if err := m.persistLocked(); err != nil {
		m.ledgerEpoch, m.cursors = oldEpoch, oldCursors
	}
}

func (m *MemoryLedger) RotateLedgerEpoch(epoch string) { m.SetLedgerEpoch(epoch) }

func (m *MemoryLedger) ExportLedger(ctx context.Context, ownerID string) (contracts.LedgerBundle, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return contracts.LedgerBundle{}, ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return contracts.LedgerBundle{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bundle := contracts.LedgerBundle{
		FormatVersion: 1, OwnerID: ownerID, LedgerEpoch: m.ledgerEpoch,
		Claims: []contracts.SharedMemoryClaim{}, Revisions: []contracts.SharedMemoryRevision{},
		Tombstones: []contracts.MemoryTombstone{}, Receipts: []contracts.MemoryMutationReceipt{},
		Conflicts: []contracts.MemoryConflict{}, Artifacts: []contracts.ArtifactHashRef{},
	}
	for _, claim := range m.claims {
		if claim.OwnerID == ownerID {
			bundle.Claims = append(bundle.Claims, cloneSharedClaim(*claim))
			bundle.HeadRevision = max(bundle.HeadRevision, claim.CurrentRevision)
			bundle.Artifacts = append(bundle.Artifacts, claim.ArtifactRefs...)
			if claim.ForgottenAt != nil && (claim.Subject != "" || claim.ContentBody != "" || len(claim.ContentJSON) > 0 || len(claim.ArtifactRefs) > 0) {
				return contracts.LedgerBundle{}, fmt.Errorf("forgotten claim %q retains payload", claim.MemoryID)
			}
		}
	}
	sort.Slice(bundle.Claims, func(i, j int) bool { return bundle.Claims[i].MemoryID < bundle.Claims[j].MemoryID })
	for _, revision := range m.revisions {
		if revision.OwnerID == ownerID {
			bundle.Revisions = append(bundle.Revisions, cloneSharedRevision(revision))
			bundle.HeadRevision = max(bundle.HeadRevision, revision.ServerRevision)
			bundle.Artifacts = append(bundle.Artifacts, revision.ArtifactRefs...)
			if tombstone, forgotten := m.tombstones[revision.MemoryID]; forgotten && revision.ServerRevision <= tombstone.ForgetRevision &&
				(revision.Subject != "" || revision.ContentBody != "" || len(revision.ContentJSON) > 0 || len(revision.ArtifactRefs) > 0 || revision.CorrectionReason != "") {
				return contracts.LedgerBundle{}, fmt.Errorf("forgotten revision %d retains payload", revision.ServerRevision)
			}
		}
	}
	sort.Slice(bundle.Revisions, func(i, j int) bool {
		if bundle.Revisions[i].ServerRevision == bundle.Revisions[j].ServerRevision {
			return bundle.Revisions[i].MemoryID < bundle.Revisions[j].MemoryID
		}
		return bundle.Revisions[i].ServerRevision < bundle.Revisions[j].ServerRevision
	})
	for _, tombstone := range m.tombstones {
		if tombstone.OwnerID == ownerID {
			bundle.Tombstones = append(bundle.Tombstones, tombstone)
			bundle.HeadRevision = max(bundle.HeadRevision, tombstone.ForgetRevision)
		}
	}
	sort.Slice(bundle.Tombstones, func(i, j int) bool { return bundle.Tombstones[i].MemoryID < bundle.Tombstones[j].MemoryID })
	for _, receipt := range m.receipts {
		for _, revision := range bundle.Revisions {
			if receipt.DeviceID == revision.DeviceID &&
				receipt.ClientMutationID == revision.ClientMutationID &&
				receipt.MemoryID == revision.MemoryID {
				bundle.Receipts = append(bundle.Receipts, receipt)
				break
			}
		}
	}
	sort.Slice(bundle.Receipts, func(i, j int) bool {
		if bundle.Receipts[i].DeviceID == bundle.Receipts[j].DeviceID {
			return bundle.Receipts[i].ClientMutationID < bundle.Receipts[j].ClientMutationID
		}
		return bundle.Receipts[i].DeviceID < bundle.Receipts[j].DeviceID
	})
	for _, conflict := range m.conflicts {
		if conflict.OwnerID == ownerID {
			bundle.Conflicts = append(bundle.Conflicts, cloneConflict(*conflict))
		}
	}
	sort.Slice(bundle.Conflicts, func(i, j int) bool { return bundle.Conflicts[i].ConflictID < bundle.Conflicts[j].ConflictID })
	sort.Slice(bundle.Artifacts, func(i, j int) bool {
		if bundle.Artifacts[i].URI == bundle.Artifacts[j].URI {
			return bundle.Artifacts[i].SHA256 < bundle.Artifacts[j].SHA256
		}
		return bundle.Artifacts[i].URI < bundle.Artifacts[j].URI
	})
	return bundle, nil
}

func (m *MemoryLedger) VerifyRestore(ctx context.Context, bundle contracts.LedgerBundle, openArtifact ArtifactOpener) error {
	target, err := m.ExportLedger(ctx, bundle.OwnerID)
	if err != nil {
		return err
	}
	return verifyLedgerBundle(ctx, bundle, target, openArtifact)
}

// SetClock overrides the ledger clock for deterministic testing.
func (m *MemoryLedger) SetClock(fn func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn != nil {
		m.nowFn = fn
	}
}

func (m *MemoryLedger) persistLocked() error {
	if m.statePath == "" {
		return nil
	}
	if err := m.saveStateLocked(); err != nil {
		m.persistErr = err
		return err
	}
	m.persistErr = nil
	return nil
}

func (m *MemoryLedger) ApplyMutation(ctx context.Context, rawReq contracts.MemoryMutationRequest) (contracts.MemoryMutationReceipt, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryMutationReceipt{}, err
	}
	req, err := validateMutationRequest(rawReq)
	if err != nil {
		return contracts.MemoryMutationReceipt{}, err
	}
	payloadHash, err := hashMutationRequest(req)
	if err != nil {
		return contracts.MemoryMutationReceipt{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()

	if req.ExpectedLedgerEpoch != "" && req.ExpectedLedgerEpoch != m.ledgerEpoch {
		return contracts.MemoryMutationReceipt{}, &LedgerEpochMismatchError{Current: m.ledgerEpoch}
	}
	key := deviceMutationKey{deviceID: req.DeviceID, clientMutationID: req.ClientMutationID}
	if prev, ok := m.receipts[key]; ok {
		if prev.PayloadSHA256 != payloadHash {
			return contracts.MemoryMutationReceipt{}, ErrIdempotencyMismatch
		}
		replayed := prev
		replayed.Replayed = true
		if replayed.Status == "conflict" {
			return replayed, ErrEditConflict
		}
		return replayed, nil
	}

	if _, forgotten := m.tombstones[req.MemoryID]; forgotten {
		return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
	}

	now := m.nowFn().UTC()

	switch req.Operation {
	case contracts.MutationCreate:
		if existing, exists := m.claims[req.MemoryID]; exists {
			if existing.ForgottenAt != nil {
				return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
			}
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: claim %q already exists", ErrInvalidMutation, req.MemoryID)
		}
		m.nextRev++
		revNum := m.nextRev
		claim := claimFromMutation(req, revNum, now)
		activeSlugs, sharedSlugs := m.syncClaimTagsLocked(req.OwnerID, req.MemoryID, req.Tags, req.DataClass, req.PermittedRoutes, MemoryTagSourceOwner, false, m.effectiveMaxActiveTagsLocked(), now)
		claim.Tags = activeSlugs
		claim.SearchTokens = FormatSearchTokens(claim.Scope, claim.Subject, claim.ContentBody, sharedSlugs)
		rev := revisionFromMutation(req, revNum, nil, payloadHash, now)
		rev.Tags = append([]string(nil), activeSlugs...)
		m.claims[req.MemoryID] = &claim
		m.revisions = append(m.revisions, rev)

		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           "committed",
			MemoryID:         req.MemoryID,
			ServerRevision:   revNum,
			PayloadSHA256:    payloadHash,
			Replayed:         false,
			RecordedAt:       now,
		}
		m.receipts[key] = receipt
		m.appendOutboxLocked(contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "server_revision": revNum}),
			CreatedAt:       now,
		})
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.MemoryMutationReceipt{}, err
		}
		return receipt, nil

	case contracts.MutationSupersede, contracts.MutationCorrect:
		existing, exists := m.claims[req.MemoryID]
		if !exists {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if existing.OwnerID != req.OwnerID {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if existing.ForgottenAt != nil {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}

		if req.BaseRevision != existing.CurrentRevision {
			conflictID := deterministicID("conf", req.DeviceID, req.ClientMutationID, req.MemoryID)
			proposedRaw, _ := json.Marshal(req)
			conf := &contracts.MemoryConflict{
				ConflictID:       conflictID,
				MemoryID:         req.MemoryID,
				OwnerID:          req.OwnerID,
				BaseRevision:     req.BaseRevision,
				CurrentRevision:  existing.CurrentRevision,
				DeviceID:         req.DeviceID,
				ClientMutationID: req.ClientMutationID,
				PayloadSHA256:    payloadHash,
				ProposedPayload:  proposedRaw,
				Status:           "open",
				CreatedAt:        now,
			}
			m.conflicts[conflictID] = conf
			receipt := contracts.MemoryMutationReceipt{
				DeviceID:         req.DeviceID,
				ClientMutationID: req.ClientMutationID,
				Status:           "conflict",
				MemoryID:         req.MemoryID,
				ServerRevision:   existing.CurrentRevision,
				ConflictID:       conflictID,
				PayloadSHA256:    payloadHash,
				Replayed:         false,
				RecordedAt:       now,
			}
			m.receipts[key] = receipt
			m.appendOutboxLocked(contracts.DeviceOutboxEvent{
				EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "conflict"),
				OwnerID:         req.OwnerID,
				OriginKind:      contracts.OutboxOriginConflictAlert,
				SourceLabel:     "conflict_alert",
				RelatedMemoryID: req.MemoryID,
				RelatedRevision: existing.CurrentRevision,
				Payload:         mustJSON(map[string]any{"conflict_id": conflictID, "base_revision": req.BaseRevision, "current_revision": existing.CurrentRevision}),
				CreatedAt:       now,
			})
			if err := m.persistLocked(); err != nil {
				m.restoreStateLocked(before)
				return contracts.MemoryMutationReceipt{}, err
			}
			return receipt, ErrEditConflict
		}

		prior := existing.CurrentRevision
		m.nextRev++
		revNum := m.nextRev
		claim := claimFromMutation(req, revNum, now)
		var activeSlugs, sharedSlugs []string
		if claim.ClaimStatus == contracts.ClaimSuperseded {
			m.clearClaimTagsLocked(req.MemoryID)
		} else {
			activeSlugs, sharedSlugs = m.syncClaimTagsLocked(req.OwnerID, req.MemoryID, req.Tags, req.DataClass, req.PermittedRoutes, MemoryTagSourceOwner, false, m.effectiveMaxActiveTagsLocked(), now)
		}
		claim.Tags = activeSlugs
		claim.SearchTokens = FormatSearchTokens(claim.Scope, claim.Subject, claim.ContentBody, sharedSlugs)
		rev := revisionFromMutation(req, revNum, &prior, payloadHash, now)
		rev.Tags = append([]string(nil), activeSlugs...)
		m.claims[req.MemoryID] = &claim
		m.revisions = append(m.revisions, rev)
		m.invalidateSnapshotSourcesLocked(req.OwnerID, req.MemoryID, prior)
		if req.SupersedesID != "" {
			if superseded := m.claims[req.SupersedesID]; superseded != nil && superseded.OwnerID == req.OwnerID {
				m.invalidateSnapshotSourcesLocked(req.OwnerID, req.SupersedesID, 0)
			}
		}

		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           "committed",
			MemoryID:         req.MemoryID,
			ServerRevision:   revNum,
			PayloadSHA256:    payloadHash,
			Replayed:         false,
			RecordedAt:       now,
		}
		m.receipts[key] = receipt
		m.appendOutboxLocked(contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "server_revision": revNum}),
			CreatedAt:       now,
		})
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.MemoryMutationReceipt{}, err
		}
		return receipt, nil

	case contracts.MutationConflictResolve:
		existing, exists := m.claims[req.MemoryID]
		if !exists || existing.OwnerID != req.OwnerID {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if existing.ForgottenAt != nil {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}
		conf, ok := m.conflicts[req.TargetConflictID]
		if !ok || conf.OwnerID != req.OwnerID || conf.MemoryID != req.MemoryID || conf.Status != "open" {
			return contracts.MemoryMutationReceipt{}, ErrConflictNotFound
		}
		if req.BaseRevision != existing.CurrentRevision {
			return contracts.MemoryMutationReceipt{}, ErrEditConflict
		}

		prior := existing.CurrentRevision
		m.nextRev++
		revNum := m.nextRev
		claim := claimFromMutation(req, revNum, now)
		var activeSlugs, sharedSlugs []string
		if claim.ClaimStatus == contracts.ClaimSuperseded {
			m.clearClaimTagsLocked(req.MemoryID)
		} else {
			activeSlugs, sharedSlugs = m.syncClaimTagsLocked(req.OwnerID, req.MemoryID, req.Tags, req.DataClass, req.PermittedRoutes, MemoryTagSourceOwner, false, m.effectiveMaxActiveTagsLocked(), now)
		}
		claim.Tags = activeSlugs
		claim.SearchTokens = FormatSearchTokens(claim.Scope, claim.Subject, claim.ContentBody, sharedSlugs)
		rev := revisionFromMutation(req, revNum, &prior, payloadHash, now)
		rev.Tags = append([]string(nil), activeSlugs...)
		m.claims[req.MemoryID] = &claim
		m.revisions = append(m.revisions, rev)
		m.invalidateSnapshotSourcesLocked(req.OwnerID, req.MemoryID, prior)
		if req.SupersedesID != "" {
			if superseded := m.claims[req.SupersedesID]; superseded != nil && superseded.OwnerID == req.OwnerID {
				m.invalidateSnapshotSourcesLocked(req.OwnerID, req.SupersedesID, 0)
			}
		}

		conf.Status = "resolved"
		conf.ResolvedRevision = &revNum
		conf.ResolutionNote = req.ResolutionNote
		conf.ResolvedAt = &now

		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           "committed",
			MemoryID:         req.MemoryID,
			ServerRevision:   revNum,
			ConflictID:       conf.ConflictID,
			PayloadSHA256:    payloadHash,
			Replayed:         false,
			RecordedAt:       now,
		}
		m.receipts[key] = receipt
		m.appendOutboxLocked(contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "resolved_conflict_id": conf.ConflictID, "server_revision": revNum}),
			CreatedAt:       now,
		})
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.MemoryMutationReceipt{}, err
		}
		return receipt, nil

	case contracts.MutationForget:
		existing, exists := m.claims[req.MemoryID]
		if !exists || existing.OwnerID != req.OwnerID {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if existing.ForgottenAt != nil {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}
		prior := existing.CurrentRevision
		m.nextRev++
		revNum := m.nextRev

		// Scrub protected content across all historical revisions and open conflicts.
		for i := range m.revisions {
			if m.revisions[i].MemoryID != req.MemoryID {
				continue
			}
			m.revisions[i].Subject = ""
			m.revisions[i].ContentBody = ""
			m.revisions[i].ContentJSON = nil
			m.revisions[i].ArtifactRefs = nil
			m.revisions[i].Tags = nil
			m.revisions[i].CorrectionReason = ""
		}
		for _, c := range m.conflicts {
			if c.MemoryID == req.MemoryID {
				c.ProposedPayload = json.RawMessage(`{}`)
				if c.Status == "open" {
					c.Status = "dismissed"
					c.ResolutionNote = "forgotten"
					c.ResolvedAt = &now
				}
			}
		}

		// Update claim view without retaining protected body.
		existing.CurrentRevision = revNum
		existing.ClaimStatus = contracts.ClaimForgotten
		existing.Subject = ""
		existing.ContentBody = ""
		existing.ContentJSON = nil
		existing.ArtifactRefs = nil
		existing.Tags = nil
		existing.CorrectionReason = ""
		existing.Pinned = false
		existing.ForgottenAt = &now
		m.clearClaimTagsLocked(req.MemoryID)

		forgetRev := contracts.SharedMemoryRevision{
			ServerRevision:    revNum,
			MemoryID:          req.MemoryID,
			OwnerID:           req.OwnerID,
			SchemaVersion:     req.SchemaVersion,
			Operation:         contracts.MutationForget,
			BaseRevision:      prior,
			PriorRevision:     &prior,
			DeviceID:          req.DeviceID,
			ClientMutationID:  req.ClientMutationID,
			PayloadSHA256:     payloadHash,
			RecordType:        existing.RecordType,
			Scope:             existing.Scope,
			ClaimStatus:       contracts.ClaimForgotten,
			VerificationState: existing.VerificationState,
			DataClass:         existing.DataClass,
			ContentType:       "application/x-tombstone",
			Actor:             req.Actor,
			SourceDeviceID:    req.DeviceID,
			SourceType:        "forget_request",
			RecordedAt:        now,
		}
		m.revisions = append(m.revisions, forgetRev)

		m.tombstones[req.MemoryID] = contracts.MemoryTombstone{
			MemoryID:         req.MemoryID,
			OwnerID:          req.OwnerID,
			ForgetRevision:   revNum,
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			DeletedAt:        now,
		}
		m.invalidateSnapshotSourcesLocked(req.OwnerID, req.MemoryID, prior)

		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           "forgotten",
			MemoryID:         req.MemoryID,
			ServerRevision:   revNum,
			PayloadSHA256:    payloadHash,
			Replayed:         false,
			RecordedAt:       now,
		}
		m.receipts[key] = receipt
		m.appendOutboxLocked(contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "forget"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": "forget", "forget_revision": revNum}),
			CreatedAt:       now,
		})
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.MemoryMutationReceipt{}, err
		}
		return receipt, nil
	}

	return contracts.MemoryMutationReceipt{}, ErrInvalidMutation
}

func (m *MemoryLedger) GetClaim(ctx context.Context, ownerID, memoryID string) (*contracts.SharedMemoryClaim, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.claims[memoryID]
	if !ok || c.OwnerID != ownerID || !memoryScopeAllowed(ctx, c.Scope) {
		return nil, ErrNotFound
	}
	cp := cloneSharedClaim(*c)
	return &cp, nil
}

func (m *MemoryLedger) ListRevisions(ctx context.Context, ownerID, memoryID string) ([]contracts.SharedMemoryRevision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]contracts.SharedMemoryRevision, 0)
	for _, r := range m.revisions {
		if r.OwnerID == ownerID && r.MemoryID == memoryID && memoryScopeAllowed(ctx, r.Scope) {
			out = append(out, cloneSharedRevision(r))
		}
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

func (m *MemoryLedger) SyncSince(ctx context.Context, ownerID, deviceID string, sinceRevision int64, limit int, advanceCursor bool) (contracts.MemorySyncResponse, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return contracts.MemorySyncResponse{}, ErrForbidden
	}
	if strings.TrimSpace(ownerID) == "" || strings.TrimSpace(deviceID) == "" {
		return contracts.MemorySyncResponse{}, fmt.Errorf("%w: owner_id and device_id are required", ErrInvalidMutation)
	}
	if limit <= 0 {
		limit = 100
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	revs := make([]contracts.SharedMemoryRevision, 0)
	hasMore := false
	cursor := sinceRevision
	latestRev := int64(0)

	for _, r := range m.revisions {
		if r.OwnerID == ownerID && r.ServerRevision > latestRev {
			latestRev = r.ServerRevision
		}
	}
	for _, r := range m.revisions {
		if r.OwnerID != ownerID || r.ServerRevision <= sinceRevision {
			continue
		}
		if len(revs) >= limit {
			hasMore = true
			break
		}
		revs = append(revs, cloneSharedRevision(r))
		if r.ServerRevision > cursor {
			cursor = r.ServerRevision
		}
	}
	if sinceRevision > latestRev {
		cursor = latestRev
		revs = revs[:0]
		hasMore = false
	}

	tombstones := make([]contracts.MemoryTombstone, 0)
	for _, tb := range m.tombstones {
		if tb.OwnerID == ownerID && tb.ForgetRevision > sinceRevision && tb.ForgetRevision <= cursor {
			tombstones = append(tombstones, tb)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].ForgetRevision < tombstones[j].ForgetRevision
	})

	if advanceCursor && sinceRevision <= latestRev {
		dk := deviceOwnerKey{deviceID: deviceID, ownerID: ownerID}
		if cursor > m.cursors[dk] {
			m.cursors[dk] = cursor
		}
	}

	return contracts.MemorySyncResponse{
		OwnerID:        ownerID,
		DeviceID:       deviceID,
		SinceRevision:  sinceRevision,
		CursorRevision: cursor,
		LedgerEpoch:    m.ledgerEpoch,
		LatestRevision: latestRev,
		HasMore:        hasMore,
		Revisions:      revs,
		Tombstones:     tombstones,
	}, nil
}

func (m *MemoryLedger) GetDeviceCursor(_ context.Context, ownerID, deviceID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cursors[deviceOwnerKey{deviceID: deviceID, ownerID: ownerID}], nil
}

func (m *MemoryLedger) ListConflicts(ctx context.Context, ownerID, status string) ([]contracts.MemoryConflict, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return nil, ErrForbidden
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]contracts.MemoryConflict, 0)
	for _, c := range m.conflicts {
		if c.OwnerID != ownerID {
			continue
		}
		if status != "" && c.Status != status {
			continue
		}
		out = append(out, cloneConflict(*c))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ConflictID < out[j].ConflictID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

func (m *MemoryLedger) Retrieve(ctx context.Context, req contracts.MemoryRetrieveRequest) (contracts.MemoryRetrieveResponse, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MemoryRetrieveResponse{}, err
	}
	if strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.OwnerID) == "" ||
		strings.TrimSpace(req.Purpose) == "" || strings.TrimSpace(req.ModelRoute) == "" {
		return contracts.MemoryRetrieveResponse{}, fmt.Errorf("%w: request_id, owner_id, purpose, and model_route are required", ErrInvalidMutation)
	}
	maxItems := req.MaxItems
	if maxItems <= 0 {
		maxItems = 20
	}
	maxChars := req.MaxChars
	if maxChars <= 0 {
		maxChars = 4000
	}
	includeUnverified := true
	if req.IncludeUnverified != nil {
		includeUnverified = *req.IncludeUnverified
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.nowFn().UTC()
	atTime := now
	if req.AtTime != nil {
		atTime = req.AtTime.UTC()
	}

	typeFilter := make(map[contracts.ClaimRecordType]struct{}, len(req.RecordTypes))
	for _, rt := range req.RecordTypes {
		typeFilter[rt] = struct{}{}
	}
	kw := strings.ToLower(strings.TrimSpace(req.Keyword))
	queryTokens := TokenizeBilingual(req.Keyword)
	reqTags := contracts.NormalizeMemoryTags(req.Tags)
	isLocalRoute := IsLocalModelRoute(req.ModelRoute)
	const maxEligibleCandidates = 500
	var allowedSharedSlugs map[string]bool
	if !isLocalRoute {
		allowedSharedSlugs = m.activeSharedSlugsLocked(req.OwnerID)
	}
	termRank := func(c contracts.SharedMemoryClaim, visibleTags []string) int {
		var haystack string
		if isLocalRoute {
			haystack = strings.ToLower(c.Scope + " " + c.Subject + " " + c.ContentBody + " " + strings.Join(visibleTags, " "))
		} else {
			haystack = strings.ToLower(c.Scope + " " + c.Subject + " " + c.ContentBody)
		}
		if kw != "" && strings.Contains(haystack, kw) {
			return 2
		}
		docTokens := c.SearchTokens
		if docTokens == "" {
			docTokens = FormatSearchTokens(c.Scope, c.Subject, c.ContentBody, visibleTags)
		}
		docSet := make(map[string]struct{})
		for _, token := range strings.Fields(docTokens) {
			docSet[token] = struct{}{}
		}
		for _, token := range queryTokens {
			if _, ok := docSet[token]; ok {
				return 1
			}
		}
		return 0
	}

	// Scan claims in deterministic SQL-equivalent order before applying the 500-eligible-candidate cap.
	orderedClaims := make([]*contracts.SharedMemoryClaim, 0, len(m.claims))
	for _, c := range m.claims {
		if c.OwnerID != req.OwnerID || c.ForgottenAt != nil || c.ClaimStatus == contracts.ClaimForgotten || c.ClaimStatus == contracts.ClaimSuperseded ||
			!memoryScopeAllowed(ctx, c.Scope) {
			continue
		}
		orderedClaims = append(orderedClaims, c)
	}
	sort.Slice(orderedClaims, func(i, j int) bool {
		a, b := orderedClaims[i], orderedClaims[j]
		if a.Pinned != b.Pinned {
			return a.Pinned
		}
		if kw == "" && verificationRank(a.VerificationState) != verificationRank(b.VerificationState) {
			return verificationRank(a.VerificationState) > verificationRank(b.VerificationState)
		}
		if !a.RecordedAt.Equal(b.RecordedAt) {
			return a.RecordedAt.After(b.RecordedAt)
		}
		if a.CurrentRevision != b.CurrentRevision {
			return a.CurrentRevision > b.CurrentRevision
		}
		return a.MemoryID < b.MemoryID
	})

	candidates := make([]rankedMemoryClaim, 0)
	excluded := 0
	suppressPolicyExcluded := len(reqTags) > 0 || (kw != "" && !isLocalRoute)

	for _, c := range orderedClaims {
		if len(candidates) >= maxEligibleCandidates {
			break
		}
		if c.ValidFrom != nil && atTime.Before(*c.ValidFrom) {
			continue
		}
		if c.ValidTo != nil && !atTime.Before(*c.ValidTo) {
			continue
		}
		if req.Scope != "" && c.Scope != req.Scope {
			continue
		}
		if len(typeFilter) > 0 {
			if _, ok := typeFilter[c.RecordType]; !ok {
				continue
			}
		}
		if req.PinnedOnly && !c.Pinned {
			continue
		}
		if !includeUnverified && (c.VerificationState == contracts.VerifyInferred || c.VerificationState == contracts.VerifyUnverified) {
			excluded++
			continue
		}
		cl := cloneSharedClaim(*c)
		if !isLocalRoute {
			cl.Tags = filterTagsAllowlist(cl.Tags, allowedSharedSlugs)
		}
		if len(reqTags) > 0 && !contracts.ClaimHasAllTags(cl.Tags, reqTags) {
			continue
		}
		match := 0
		if kw != "" {
			match = termRank(cl, cl.Tags)
			if match == 0 {
				continue
			}
		}
		if !contracts.PurposePermitted(req.Purpose, cl.AllowedPurposes) ||
			!contracts.RoutePermitsClaim(req.ModelRoute, cl.PermittedRoutes, cl.DataClass) {
			if !suppressPolicyExcluded {
				excluded++
			}
			continue
		}
		if cl.SearchTokens == "" {
			cl.SearchTokens = FormatSearchTokens(cl.Scope, cl.Subject, cl.ContentBody, cl.Tags)
		}
		candidates = append(candidates, rankedMemoryClaim{claim: cl, match: match})
	}

	rankEligibleMemoryClaims(candidates, queryTokens, req.SortMode, atTime, req.DecayHalfLifeDays, req.DecayFloor)

	items := make([]contracts.MemoryRetrieveItem, 0, min(len(candidates), maxItems))
	supplied := make([]contracts.SuppliedRevisionRef, 0, min(len(candidates), maxItems))
	usedChars := 0

	for _, candidate := range candidates {
		c := candidate.claim
		if len(items) >= maxItems {
			excluded++
			continue
		}
		item := retrieveItemFromClaim(c)
		itemLen := utf8.RuneCountInString(c.Subject) + utf8.RuneCountInString(c.ContentBody) +
			utf8.RuneCountInString(string(c.ContentJSON)) + 32
		if usedChars+itemLen > maxChars {
			excluded++
			continue
		}
		usedChars += itemLen
		items = append(items, item)
		supplied = append(supplied, contracts.SuppliedRevisionRef{
			MemoryID:       c.MemoryID,
			ServerRevision: c.CurrentRevision,
			DataClass:      c.DataClass,
		})
	}

	auditID := deterministicID("aud", req.OwnerID, req.RequestID, fmt.Sprintf("%d", len(m.audits)))
	qp, _ := json.Marshal(map[string]any{
		"scope":              req.Scope,
		"keyword":            req.Keyword,
		"pinned_only":        req.PinnedOnly,
		"include_unverified": includeUnverified,
		"max_items":          maxItems,
		"max_chars":          maxChars,
	})
	m.audits = append(m.audits, contracts.MemoryRetrievalAudit{
		AuditID:           auditID,
		RequestID:         req.RequestID,
		OwnerID:           req.OwnerID,
		Actor:             req.Actor,
		DeviceID:          req.DeviceID,
		Purpose:           req.Purpose,
		ModelRoute:        req.ModelRoute,
		QueryParams:       qp,
		SuppliedRevisions: append([]contracts.SuppliedRevisionRef(nil), supplied...),
		ExcludedCount:     excluded,
		RecordedAt:        now,
	})

	return contracts.MemoryRetrieveResponse{
		AuditID:           auditID,
		RequestID:         req.RequestID,
		ModelRoute:        req.ModelRoute,
		Items:             items,
		SuppliedRevisions: supplied,
		ExcludedCount:     excluded,
	}, nil
}

func (m *MemoryLedger) ListRetrievalAudits(ctx context.Context, ownerID string, limit int) ([]contracts.MemoryRetrievalAudit, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return nil, ErrForbidden
	}
	if limit <= 0 {
		limit = 50
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]contracts.MemoryRetrievalAudit, 0)
	for i := len(m.audits) - 1; i >= 0; i-- {
		a := m.audits[i]
		if ownerID != "" && a.OwnerID != ownerID {
			continue
		}
		cp := a
		cp.QueryParams = cloneRawJSON(a.QueryParams)
		cp.SuppliedRevisions = append([]contracts.SuppliedRevisionRef(nil), a.SuppliedRevisions...)
		out = append(out, cp)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemoryLedger) EmitDeviceOutbox(_ context.Context, ev contracts.DeviceOutboxEvent) (contracts.DeviceOutboxEvent, error) {
	if strings.TrimSpace(ev.EventID) == "" || strings.TrimSpace(ev.OwnerID) == "" || strings.TrimSpace(ev.SourceLabel) == "" {
		return contracts.DeviceOutboxEvent{}, fmt.Errorf("%w: event_id, owner_id, and source_label are required", ErrInvalidMutation)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if seq, exists := m.outboxByID[ev.EventID]; exists {
		for _, existing := range m.outbox {
			if existing.EventSeq == seq {
				cp := existing
				cp.Payload = cloneRawJSON(existing.Payload)
				return cp, nil
			}
		}
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = m.nowFn().UTC()
	}
	return m.appendOutboxLocked(ev), nil
}

func (m *MemoryLedger) PullDeviceOutbox(_ context.Context, ownerID, deviceID string, sinceSeq int64, limit int, includeAcked bool) ([]contracts.DeviceOutboxEvent, error) {
	if strings.TrimSpace(ownerID) == "" || strings.TrimSpace(deviceID) == "" {
		return nil, fmt.Errorf("%w: owner_id and device_id are required", ErrInvalidMutation)
	}
	if limit <= 0 {
		limit = 50
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]contracts.DeviceOutboxEvent, 0)
	for _, ev := range m.outbox {
		if ev.OwnerID != ownerID || ev.EventSeq <= sinceSeq {
			continue
		}
		if ev.TargetDeviceID != "" && ev.TargetDeviceID != deviceID {
			continue
		}
		acked := false
		if ackMap, ok := m.outboxAcks[ev.EventSeq]; ok {
			_, acked = ackMap[deviceID]
		}
		if acked && !includeAcked {
			continue
		}
		cp := ev
		cp.Acked = acked
		cp.Payload = cloneRawJSON(ev.Payload)
		if ev.OriginKind == contracts.OutboxOriginSnapshotDiff {
			var digest contracts.SnapshotDigest
			if err := json.Unmarshal(cp.Payload, &digest); err == nil {
				changes := digest.Changes[:0]
				for _, change := range digest.Changes {
					if !m.digestChangeInvalidLocked(ownerID, change) {
						changes = append(changes, change)
					}
				}
				digest.Changes = changes
				cp.Payload = mustJSON(digest)
			}
		}
		out = append(out, cp)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemoryLedger) AckDeviceOutbox(_ context.Context, ownerID, deviceID string, eventSeq int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	var found bool
	for _, ev := range m.outbox {
		if ev.EventSeq == eventSeq && ev.OwnerID == ownerID && (ev.TargetDeviceID == "" || ev.TargetDeviceID == deviceID) {
			found = true
			break
		}
	}
	if !found {
		return ErrNotFound
	}
	if m.outboxAcks[eventSeq] == nil {
		m.outboxAcks[eventSeq] = make(map[string]time.Time)
	}
	m.outboxAcks[eventSeq][deviceID] = m.nowFn().UTC()
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return err
	}
	return nil
}

func (m *MemoryLedger) appendOutboxLocked(ev contracts.DeviceOutboxEvent) contracts.DeviceOutboxEvent {
	if seq, exists := m.outboxByID[ev.EventID]; exists {
		for _, existing := range m.outbox {
			if existing.EventSeq == seq {
				return existing
			}
		}
	}
	m.nextOutbox++
	ev.EventSeq = m.nextOutbox
	if len(ev.Payload) == 0 {
		ev.Payload = json.RawMessage(`{}`)
	} else {
		ev.Payload = cloneRawJSON(ev.Payload)
	}
	m.outboxByID[ev.EventID] = ev.EventSeq
	m.outbox = append(m.outbox, ev)
	return ev
}

func verificationRank(vs contracts.VerificationState) int {
	switch vs {
	case contracts.VerifyUserVerified:
		return 4
	case contracts.VerifyObserved:
		return 3
	case contracts.VerifyImported:
		return 2
	case contracts.VerifyInferred:
		return 1
	default:
		return 0
	}
}

func claimFromMutation(req contracts.MemoryMutationRequest, rev int64, recordedAt time.Time) contracts.SharedMemoryClaim {
	return contracts.SharedMemoryClaim{
		MemoryID:          req.MemoryID,
		OwnerID:           req.OwnerID,
		SchemaVersion:     req.SchemaVersion,
		RecordType:        req.RecordType,
		Scope:             req.Scope,
		Subject:           req.Subject,
		CurrentRevision:   rev,
		ClaimStatus:       req.ClaimStatus,
		VerificationState: req.VerificationState,
		DataClass:         req.DataClass,
		AllowedPurposes:   append([]string(nil), req.AllowedPurposes...),
		PermittedRoutes:   append([]string(nil), req.PermittedRoutes...),
		Tags:              append([]string(nil), req.Tags...),
		SearchTokens:      FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, req.Tags),
		Pinned:            req.Pinned,
		ContentType:       req.ContentType,
		ContentBody:       req.ContentBody,
		ContentJSON:       cloneRawJSON(req.ContentJSON),
		ArtifactRefs:      append([]contracts.ArtifactHashRef(nil), req.ArtifactRefs...),
		Actor:             req.Actor,
		SourceDeviceID:    req.DeviceID,
		SourceType:        req.SourceType,
		SourceID:          req.SourceID,
		Imported:          req.Imported,
		SourceSentAt:      cloneTimePtr(req.SourceSentAt),
		SourceTimezone:    req.SourceTimezone,
		EventAt:           cloneTimePtr(req.EventAt),
		ValidFrom:         cloneTimePtr(req.ValidFrom),
		ValidTo:           cloneTimePtr(req.ValidTo),
		DueAt:             cloneTimePtr(req.DueAt),
		CompletedAt:       cloneTimePtr(req.CompletedAt),
		RecordedAt:        recordedAt,
		SupersedesID:      req.SupersedesID,
		CorrectionReason:  req.CorrectionReason,
	}
}

func revisionFromMutation(req contracts.MemoryMutationRequest, rev int64, prior *int64, payloadHash string, recordedAt time.Time) contracts.SharedMemoryRevision {
	return contracts.SharedMemoryRevision{
		ServerRevision:    rev,
		MemoryID:          req.MemoryID,
		OwnerID:           req.OwnerID,
		SchemaVersion:     req.SchemaVersion,
		Operation:         req.Operation,
		BaseRevision:      req.BaseRevision,
		PriorRevision:     prior,
		DeviceID:          req.DeviceID,
		ClientMutationID:  req.ClientMutationID,
		PayloadSHA256:     payloadHash,
		RecordType:        req.RecordType,
		Scope:             req.Scope,
		Subject:           req.Subject,
		ClaimStatus:       req.ClaimStatus,
		VerificationState: req.VerificationState,
		DataClass:         req.DataClass,
		AllowedPurposes:   append([]string(nil), req.AllowedPurposes...),
		PermittedRoutes:   append([]string(nil), req.PermittedRoutes...),
		Tags:              append([]string(nil), req.Tags...),
		Pinned:            req.Pinned,
		ContentType:       req.ContentType,
		ContentBody:       req.ContentBody,
		ContentJSON:       cloneRawJSON(req.ContentJSON),
		ArtifactRefs:      append([]contracts.ArtifactHashRef(nil), req.ArtifactRefs...),
		Actor:             req.Actor,
		SourceDeviceID:    req.DeviceID,
		SourceType:        req.SourceType,
		SourceID:          req.SourceID,
		Imported:          req.Imported,
		SourceSentAt:      cloneTimePtr(req.SourceSentAt),
		SourceTimezone:    req.SourceTimezone,
		EventAt:           cloneTimePtr(req.EventAt),
		ValidFrom:         cloneTimePtr(req.ValidFrom),
		ValidTo:           cloneTimePtr(req.ValidTo),
		DueAt:             cloneTimePtr(req.DueAt),
		CompletedAt:       cloneTimePtr(req.CompletedAt),
		RecordedAt:        recordedAt,
		SupersedesID:      req.SupersedesID,
		CorrectionReason:  req.CorrectionReason,
	}
}

func cloneSharedClaim(c contracts.SharedMemoryClaim) contracts.SharedMemoryClaim {
	c.AllowedPurposes = append([]string(nil), c.AllowedPurposes...)
	c.PermittedRoutes = append([]string(nil), c.PermittedRoutes...)
	c.Tags = append([]string(nil), c.Tags...)
	c.ContentJSON = cloneRawJSON(c.ContentJSON)
	c.ArtifactRefs = append([]contracts.ArtifactHashRef(nil), c.ArtifactRefs...)
	c.SourceSentAt = cloneTimePtr(c.SourceSentAt)
	c.EventAt = cloneTimePtr(c.EventAt)
	c.ValidFrom = cloneTimePtr(c.ValidFrom)
	c.ValidTo = cloneTimePtr(c.ValidTo)
	c.DueAt = cloneTimePtr(c.DueAt)
	c.CompletedAt = cloneTimePtr(c.CompletedAt)
	c.ForgottenAt = cloneTimePtr(c.ForgottenAt)
	return c
}

func cloneSharedRevision(r contracts.SharedMemoryRevision) contracts.SharedMemoryRevision {
	r.AllowedPurposes = append([]string(nil), r.AllowedPurposes...)
	r.PermittedRoutes = append([]string(nil), r.PermittedRoutes...)
	r.Tags = append([]string(nil), r.Tags...)
	r.ContentJSON = cloneRawJSON(r.ContentJSON)
	r.ArtifactRefs = append([]contracts.ArtifactHashRef(nil), r.ArtifactRefs...)
	r.SourceSentAt = cloneTimePtr(r.SourceSentAt)
	r.EventAt = cloneTimePtr(r.EventAt)
	r.ValidFrom = cloneTimePtr(r.ValidFrom)
	r.ValidTo = cloneTimePtr(r.ValidTo)
	r.DueAt = cloneTimePtr(r.DueAt)
	r.CompletedAt = cloneTimePtr(r.CompletedAt)
	if r.PriorRevision != nil {
		v := *r.PriorRevision
		r.PriorRevision = &v
	}
	return r
}

func cloneConflict(c contracts.MemoryConflict) contracts.MemoryConflict {
	c.ProposedPayload = cloneRawJSON(c.ProposedPayload)
	if c.ResolvedRevision != nil {
		v := *c.ResolvedRevision
		c.ResolvedRevision = &v
	}
	c.ResolvedAt = cloneTimePtr(c.ResolvedAt)
	return c
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
