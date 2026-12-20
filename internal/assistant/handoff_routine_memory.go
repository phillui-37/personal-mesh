package assistant

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func (m *MemoryLedger) backupStateLocked() memoryLedgerDiskState {
	data, _ := json.Marshal(m.diskStateLocked())
	var copy memoryLedgerDiskState
	_ = json.Unmarshal(data, &copy)
	return copy
}

func (m *MemoryLedger) restoreStateLocked(state memoryLedgerDiskState) {
	m.ledgerEpoch, m.nextRev, m.nextOutbox = state.LedgerEpoch, state.NextRev, state.NextOutbox
	m.claims, m.revisions, m.tombstones = state.Claims, state.Revisions, state.Tombstones
	m.conflicts, m.receipts, m.cursors = state.Conflicts, state.Receipts, state.Cursors
	m.audits, m.outbox, m.outboxAcks = state.Audits, state.Outbox, state.OutboxAcks
	m.snapshot, m.handoffState = restoreSnapshotDisk(state.Snapshot), state.HandoffState
	m.outboxByID = make(map[string]int64, len(m.outbox))
	for _, event := range m.outbox {
		m.outboxByID[event.EventID] = event.EventSeq
	}
}

func occurrenceOpen(state string) bool {
	switch state {
	case "scheduled", "deferred", "uncertain", "dispatched", "worker_claimed":
		return true
	default:
		return false
	}
}

type storedHandoff struct {
	Handoff contracts.HandoffOffer `json:"handoff"`
	Resource contracts.Handoff    `json:"resource"`
	Hash     string               `json:"hash"`
	Route    string               `json:"route"`
	Worker   string               `json:"worker"`
	Generation int64              `json:"generation"`
	ClaimDevice string            `json:"claim_device,omitempty"`
}

type routineHeadMemory struct {
	Owner string `json:"owner"`
	Device string `json:"device"`
	Active int64 `json:"active"`
	Cursor time.Time `json:"cursor"`
	Versions []contracts.Routine `json:"versions"`
	Occurrences map[string]contracts.Occurrence `json:"occurrences"`
}

type handoffRoutineMemoryState struct {
	Handoffs map[string]storedHandoff `json:"handoffs"`
	Idempotency map[string]string `json:"idempotency"`
	Routines map[string]*routineHeadMemory `json:"routines"`
}

type memoryLedgerDiskState struct {
	Version int `json:"version"`
	LedgerEpoch string `json:"ledger_epoch"`
	NextRev int64 `json:"next_rev"`
	NextOutbox int64 `json:"next_outbox"`
	Claims map[string]*contracts.SharedMemoryClaim `json:"claims"`
	Revisions []contracts.SharedMemoryRevision `json:"revisions"`
	Tombstones map[string]contracts.MemoryTombstone `json:"tombstones"`
	Conflicts map[string]*contracts.MemoryConflict `json:"conflicts"`
	Receipts map[deviceMutationKey]contracts.MemoryMutationReceipt `json:"receipts"`
	Cursors map[deviceOwnerKey]int64 `json:"cursors"`
	Audits []contracts.MemoryRetrievalAudit `json:"audits"`
	Outbox []contracts.DeviceOutboxEvent `json:"outbox"`
	OutboxAcks map[int64]map[string]time.Time `json:"outbox_acks"`
	Snapshot *snapshotDiskState `json:"snapshot"`
	HandoffState *handoffRoutineMemoryState `json:"handoff_state"`
}

type snapshotDiskState struct {
	Versions map[string][]contracts.UserSnapshot `json:"versions"`
	Commands map[string]commandDiskState `json:"commands"`
	Proposals map[string][]contracts.AspectProposal `json:"proposals"`
	Registered map[string]map[contracts.AspectID]bool `json:"registered"`
	Rejected map[string]map[string]bool `json:"rejected"`
	Manifests map[string]manifestDiskState `json:"manifests"`
	Requests map[string]string `json:"requests"`
	Digests map[string][]contracts.SnapshotDigest `json:"digests"`
	Invalidated map[string]bool `json:"invalidated"`
}

type commandDiskState struct {
	Hash string `json:"hash"`
	Result contracts.UserSnapshot `json:"result"`
}

type manifestDiskState struct {
	RequestHash string `json:"request_hash"`
	ResultHash string `json:"result_hash"`
	Result contracts.TurnContextManifest `json:"result"`
}

func NewPersistentMemoryLedger(stateDir string) (*MemoryLedger, error) {
	if strings.TrimSpace(stateDir) == "" {
		return nil, errors.New("state directory is required")
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, fmt.Errorf("create ledger state directory: %w", err)
	}
	ledger := NewMemoryLedger()
	ledger.statePath = filepath.Join(stateDir, "ledger-state.json")
	if _, err := os.Stat(ledger.statePath); err == nil {
		if err := ledger.LoadState(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat ledger state: %w", err)
	} else if err := ledger.SaveState(); err != nil {
		return nil, err
	}
	return ledger, nil
}

func (m *MemoryLedger) SaveState() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saveStateLocked()
}

func (m *MemoryLedger) saveStateLocked() error {
	if m.statePath == "" {
		return errors.New("persistent ledger has no state path")
	}
	disk := m.diskStateLocked()
	data, err := json.Marshal(disk)
	if err != nil {
		return fmt.Errorf("marshal ledger state: %w", err)
	}
	temp, err := os.CreateTemp(filepath.Dir(m.statePath), ".ledger-state-*")
	if err != nil {
		return fmt.Errorf("create ledger state temporary file: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0600); err != nil {
		temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return fmt.Errorf("write ledger state: %w", err)
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return fmt.Errorf("sync ledger state: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close ledger state: %w", err)
	}
	if err := os.Rename(tempName, m.statePath); err != nil {
		return fmt.Errorf("replace ledger state: %w", err)
	}
	return nil
}

func (m *MemoryLedger) LoadState() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, err := os.ReadFile(m.statePath)
	if err != nil {
		return fmt.Errorf("read ledger state: %w", err)
	}
	var disk memoryLedgerDiskState
	if err := json.Unmarshal(raw, &disk); err != nil {
		return fmt.Errorf("decode ledger state: %w", err)
	}
	if disk.Version != 1 || disk.LedgerEpoch == "" || disk.Claims == nil || disk.Tombstones == nil ||
		disk.Conflicts == nil || disk.Receipts == nil || disk.Cursors == nil || disk.OutboxAcks == nil {
		return errors.New("ledger state is incomplete or unsupported")
	}
	m.ledgerEpoch, m.nextRev, m.nextOutbox = disk.LedgerEpoch, disk.NextRev, disk.NextOutbox
	m.claims, m.revisions, m.tombstones = disk.Claims, disk.Revisions, disk.Tombstones
	m.conflicts, m.receipts, m.cursors = disk.Conflicts, disk.Receipts, disk.Cursors
	m.audits, m.outbox, m.outboxAcks = disk.Audits, disk.Outbox, disk.OutboxAcks
	m.outboxByID = make(map[string]int64, len(m.outbox))
	for _, event := range m.outbox {
		m.outboxByID[event.EventID] = event.EventSeq
	}
	m.snapshot = restoreSnapshotDisk(disk.Snapshot)
	m.handoffState = disk.HandoffState
	if m.handoffState == nil {
		m.handoffState = newHandoffRoutineMemoryState()
	}
	return nil
}

func (m *MemoryLedger) diskStateLocked() memoryLedgerDiskState {
	return memoryLedgerDiskState{Version: 1, LedgerEpoch: m.ledgerEpoch, NextRev: m.nextRev,
		NextOutbox: m.nextOutbox, Claims: m.claims, Revisions: m.revisions, Tombstones: m.tombstones,
		Conflicts: m.conflicts, Receipts: m.receipts, Cursors: m.cursors, Audits: m.audits,
		Outbox: m.outbox, OutboxAcks: m.outboxAcks, Snapshot: snapshotToDisk(m.snapshot),
		HandoffState: m.handoffState}
}

func snapshotToDisk(state *MemoryLedgerSnapshotState) *snapshotDiskState {
	if state == nil {
		return nil
	}
	out := &snapshotDiskState{
		Versions: state.versions, Commands: make(map[string]commandDiskState, len(state.commands)),
		Proposals: state.proposals, Registered: state.registered, Rejected: state.rejected,
		Manifests: make(map[string]manifestDiskState, len(state.manifests)), Requests: state.requests,
		Digests: state.digests, Invalidated: state.invalidated,
	}
	for key, value := range state.commands {
		out.Commands[key] = commandDiskState{Hash: value.hash, Result: value.result}
	}
	for key, value := range state.manifests {
		out.Manifests[key] = manifestDiskState{RequestHash: value.requestHash, ResultHash: value.resultHash, Result: value.result}
	}
	return out
}

func restoreSnapshotDisk(state *snapshotDiskState) *MemoryLedgerSnapshotState {
	if state == nil {
		return nil
	}
	out := &MemoryLedgerSnapshotState{versions: state.Versions, commands: map[string]commandReceipt{},
		proposals: state.Proposals, registered: state.Registered, rejected: state.Rejected,
		manifests: map[string]manifestReceipt{}, requests: state.Requests, digests: state.Digests,
		invalidated: state.Invalidated}
	for key, value := range state.Commands {
		out.commands[key] = commandReceipt{hash: value.Hash, result: value.Result}
	}
	for key, value := range state.Manifests {
		out.manifests[key] = manifestReceipt{requestHash: value.RequestHash, resultHash: value.ResultHash, result: value.Result}
	}
	return out
}

func newHandoffRoutineMemoryState() *handoffRoutineMemoryState {
	return &handoffRoutineMemoryState{Handoffs: map[string]storedHandoff{}, Idempotency: map[string]string{}, Routines: map[string]*routineHeadMemory{}}
}

func (m *MemoryLedger) handoffsLocked() *handoffRoutineMemoryState {
	if m.handoffState == nil {
		m.handoffState = newHandoffRoutineMemoryState()
	}
	return m.handoffState
}

func (m *MemoryLedger) SetRouteResolver(resolver RouteEnvelopeResolver) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.routeResolver = resolver
}

func (m *MemoryLedger) ResolveRoute(dag, worker string) (contracts.HandoffEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.routeResolver.Resolve(dag, worker)
}

func (m *MemoryLedger) Submit(ctx context.Context, identity DeviceIdentity, offer contracts.HandoffOffer, now time.Time) (contracts.Handoff, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, false, err
	}
	if identity.OwnerID == "" || identity.DeviceID == "" || identity.Role != "" && identity.Role != "user" {
		return contracts.Handoff{}, false, ErrForbidden
	}
	offer.Deadline = offer.Deadline.UTC()
	hash, err := CanonicalOfferHash(offer)
	if err != nil {
		return contracts.Handoff{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	key := identity.OwnerID + "\x00" + identity.DeviceID + "\x00" + offer.ClientRequestID
	if id, exists := state.Idempotency[key]; exists {
		entry := state.Handoffs[id]
		if entry.Hash != hash {
			return contracts.Handoff{}, false, ErrIdempotencyMismatch
		}
		return cloneHandoff(entry.Resource), false, nil
	}
	if !now.Before(offer.Deadline) {
		return contracts.Handoff{}, false, ErrDeadlineExpired
	}
	envelope, err := m.routeResolver.Resolve(offer.DaguDAG, "")
	if err != nil {
		return contracts.Handoff{}, false, err
	}
	if !subset(offer.AllowedTools, envelope.AllowedTools) || !subset(offer.AllowedDestinations, envelope.AllowedDestinations) {
		return contracts.Handoff{}, false, ErrForbidden
	}
	if err := m.validateMemorySourcesLocked(identity.OwnerID, offer, envelope.WorkerRoute, now); err != nil {
		return contracts.Handoff{}, false, err
	}
	id, err := newResourceID("h_")
	if err != nil {
		return contracts.Handoff{}, false, err
	}
	resource := contracts.Handoff{HandoffOffer: offer, HandoffID: id, OwnerID: identity.OwnerID,
		DeviceID: identity.DeviceID, DaguRunID: id, State: "accepted"}
	state.Idempotency[key] = id
	state.Handoffs[id] = storedHandoff{Handoff: offer, Resource: resource, Hash: hash, Route: envelope.WorkerRoute, Worker: envelope.WorkerID}
	if err := m.persistLocked(); err != nil {
                m.restoreStateLocked(before)
		return contracts.Handoff{}, false, err
	}
	return cloneHandoff(resource), true, nil
}

func (m *MemoryLedger) validateMemorySourcesLocked(owner string, offer contracts.HandoffOffer, route string, now time.Time) error {
	for _, source := range offer.SuppliedMemoryRevisions {
		claim, revision := m.liveSourceLocked(owner, source)
		if claim == nil || revision == nil {
			return ErrMemoryRevisionStale
		}
		if claim.CurrentRevision != source.ServerRevision || claim.ValidFrom != nil && now.Before(*claim.ValidFrom) ||
			claim.ValidTo != nil && !now.Before(*claim.ValidTo) || !contracts.PurposePermitted("handoff", claim.AllowedPurposes) ||
			!contracts.RoutePermitsClaim(route, claim.PermittedRoutes, claim.DataClass) {
			return ErrMemoryNotPermitted
		}
	}
	return nil
}

func (m *MemoryLedger) GetHandoff(ctx context.Context, identity DeviceIdentity, id string) (contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.handoffsLocked().Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return contracts.Handoff{}, ErrNotFound
	}
	return cloneHandoff(entry.Resource), nil
}

func (m *MemoryLedger) HandoffRoute(ctx context.Context, identity DeviceIdentity, id string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.handoffsLocked().Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return "", ErrNotFound
	}
	return entry.Route, nil
}

func (m *MemoryLedger) ListHandoffs(ctx context.Context, identity DeviceIdentity) ([]contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]contracts.Handoff, 0)
	for _, entry := range m.handoffsLocked().Handoffs {
		if entry.Resource.OwnerID == identity.OwnerID {
			out = append(out, cloneHandoff(entry.Resource))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HandoffID < out[j].HandoffID })
	return out, nil
}

func (m *MemoryLedger) BeginDispatch(ctx context.Context, identity DeviceIdentity, id string, now time.Time, detached func(string) bool) (DispatchTicket, error) {
	if err := ctx.Err(); err != nil {
		return DispatchTicket{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	entry, ok := state.Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return DispatchTicket{}, ErrNotFound
	}
	if entry.Resource.State == "accepted" {
		if !now.Before(entry.Resource.Deadline) {
			entry.Resource.State = "expired"
			state.Handoffs[id] = entry
			if err := m.terminalHandoffLocked(entry, now, "expired", true); err != nil {
				m.restoreStateLocked(before)
				return DispatchTicket{}, err
			}
			return DispatchTicket{}, ErrDeadlineExpired
		}
		// Check before consuming the one-time enqueue ticket. Later retries only look up the run.
		if detached != nil && detached(entry.Route) {
			return DispatchTicket{}, ErrWorkerUnavailable
		}
		if err := m.validateMemorySourcesLocked(entry.Resource.OwnerID, entry.Handoff, entry.Route, now); err != nil {
			return DispatchTicket{}, err
		}
		entry.Resource.State = "uncertain"
		entry.Generation++
		state.Handoffs[id] = entry
		m.updateLinkedOccurrenceLocked(entry, "uncertain", "", now)
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return DispatchTicket{}, err
		}
		return DispatchTicket{Handoff: cloneHandoff(entry.Resource), Route: entry.Route, Generation: entry.Generation, MayPost: true}, nil
	}
	if (entry.Resource.State == "uncertain" || entry.Resource.State == "dispatched") && !now.Before(entry.Resource.Deadline) {
		entry.Resource.State = "expired"
		state.Handoffs[id] = entry
		if err := m.terminalHandoffLocked(entry, now, "expired", true); err != nil {
			m.restoreStateLocked(before)
			return DispatchTicket{}, err
		}
		return DispatchTicket{}, ErrDeadlineExpired
	}
	return DispatchTicket{Handoff: cloneHandoff(entry.Resource), Route: entry.Route, Generation: entry.Generation}, nil
}

func (m *MemoryLedger) Observe(ctx context.Context, identity DeviceIdentity, ticket DispatchTicket, observation RunObservation, now time.Time) (contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	entry, ok := state.Handoffs[ticket.Handoff.HandoffID]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return contracts.Handoff{}, ErrNotFound
	}
	if ticket.Generation != entry.Generation || ticket.Handoff.DaguRunID != entry.Resource.DaguRunID {
		return contracts.Handoff{}, ErrRunMismatch
	}
	if !observation.Found {
		return cloneHandoff(entry.Resource), nil
	}
	if observation.Status == "" {
		return contracts.Handoff{}, ErrRunMismatch
	}
	if entry.Resource.State == "uncertain" {
		entry.Resource.State = "dispatched"
		state.Handoffs[entry.Resource.HandoffID] = entry
		m.updateLinkedOccurrenceLocked(entry, "dispatched", "", now)
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.Handoff{}, err
		}
	}
	return cloneHandoff(entry.Resource), nil
}

func (m *MemoryLedger) Claim(ctx context.Context, identity DeviceIdentity, id string, claim contracts.WorkerClaim, observation RunObservation, now time.Time) (contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, err
	}
	if err := validateArtifactRefs(claim.OutputRefs); err != nil {
		return contracts.Handoff{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	entry, ok := state.Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return contracts.Handoff{}, ErrNotFound
	}
	if entry.Resource.Claim != nil {
		if equalJSON(*entry.Resource.Claim, claim) && entry.ClaimDevice == identity.DeviceID {
			return cloneHandoff(entry.Resource), nil
		}
		return contracts.Handoff{}, ErrInvalidTransition
	}
	if entry.Resource.State != "dispatched" && entry.Resource.State != "uncertain" {
		return contracts.Handoff{}, ErrInvalidTransition
	}
	if !observation.Found || !isDaguTerminal(observation.Status) || observation.WorkerID == "" ||
		observation.WorkerID != claim.WorkerID || observation.WorkerID != entry.Worker || claim.DaguDAG != entry.Resource.DaguDAG ||
		claim.DaguRunID != entry.Resource.DaguRunID || identity.Role != "worker" && identity.Role != "dispatcher" {
		return contracts.Handoff{}, ErrRunMismatch
	}
	if !now.Before(entry.Resource.Deadline) {
		return m.expireHandoffLocked(entry, now, before)
	}
	entry.Resource.Claim = cloneClaim(&claim)
	entry.Resource.State = "worker_claimed"
	entry.ClaimDevice = identity.DeviceID
	state.Handoffs[id] = entry
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.Handoff{}, err
	}
	return cloneHandoff(entry.Resource), nil
}

func (m *MemoryLedger) Verify(ctx context.Context, identity DeviceIdentity, id string, verification contracts.Verification, now time.Time) (contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	entry, ok := state.Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return contracts.Handoff{}, ErrNotFound
	}
	if entry.Resource.Verification != nil {
		if equalJSON(*entry.Resource.Verification, verification) && entry.Resource.VerifierDeviceID != nil && *entry.Resource.VerifierDeviceID == identity.DeviceID {
			return cloneHandoff(entry.Resource), nil
		}
		return contracts.Handoff{}, ErrInvalidTransition
	}
	if identity.Role != "verifier" || entry.Resource.State != "worker_claimed" || entry.ClaimDevice == identity.DeviceID ||
		entry.Resource.Claim == nil || entry.Resource.Claim.WorkerID == identity.DeviceID {
		return contracts.Handoff{}, ErrForbidden
	}
	if !now.Before(entry.Resource.Deadline) {
		return m.expireHandoffLocked(entry, now, before)
	}
	if err := validateVerification(entry.Handoff.AcceptanceChecks, verification); err != nil {
		return contracts.Handoff{}, err
	}
	copy := verification
	copy.Checks = append([]contracts.CheckEvidence{}, verification.Checks...)
	entry.Resource.Verification = &copy
	device := identity.DeviceID
	entry.Resource.VerifierDeviceID = &device
	entry.Resource.State = verification.Verdict
	state.Handoffs[id] = entry
	occurrenceState := "failed"
	if verification.Verdict == "verified" {
		occurrenceState = "succeeded"
	}
	if err := m.terminalHandoffLocked(entry, now, occurrenceState, true); err != nil {
		m.restoreStateLocked(before)
		return contracts.Handoff{}, err
	}
	return cloneHandoff(entry.Resource), nil
}

func (m *MemoryLedger) Cancel(ctx context.Context, identity DeviceIdentity, id string, now time.Time) (contracts.Handoff, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Handoff{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	state := m.handoffsLocked()
	entry, ok := state.Handoffs[id]
	if !ok || entry.Resource.OwnerID != identity.OwnerID {
		return contracts.Handoff{}, ErrNotFound
	}
	if entry.Resource.State != "accepted" {
		return contracts.Handoff{}, ErrInvalidTransition
	}
	if !now.Before(entry.Resource.Deadline) {
		return m.expireHandoffLocked(entry, now, before)
	}
	entry.Resource.State = "cancelled"
	state.Handoffs[id] = entry
	m.updateLinkedOccurrenceLocked(entry, "skipped", "cancelled", now)
	if err := m.emitLinkedRoutineResultLocked(entry, now); err != nil {
		m.restoreStateLocked(before)
		return contracts.Handoff{}, err
	}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.Handoff{}, err
	}
	return cloneHandoff(entry.Resource), nil
}

func (m *MemoryLedger) expireHandoffLocked(entry storedHandoff, now time.Time, before memoryLedgerDiskState) (contracts.Handoff, error) {
	entry.Resource.State = "expired"
	if err := m.terminalHandoffLocked(entry, now, "expired", true); err != nil {
		m.restoreStateLocked(before)
		return contracts.Handoff{}, err
	}
	return cloneHandoff(entry.Resource), ErrDeadlineExpired
}

func (m *MemoryLedger) terminalHandoffLocked(entry storedHandoff, now time.Time, occurrenceState string, emitResult bool) error {
	m.handoffsLocked().Handoffs[entry.Resource.HandoffID] = entry
	if emitResult {
		if err := m.emitHandoffResultLocked(entry.Resource, now); err != nil { return err }
	}
	m.updateLinkedOccurrenceLocked(entry, occurrenceState, "", now)
	if err := m.emitLinkedRoutineResultLocked(entry, now); err != nil { return err }
	return m.persistLocked()
}

func (m *MemoryLedger) updateLinkedOccurrenceLocked(entry storedHandoff, state, reason string, now time.Time) {
	if entry.Resource.DeviceID != "@routine" { return }
	for _, head := range m.handoffsLocked().Routines {
		for slotKey, occurrence := range head.Occurrences {
			if occurrence.HandoffID != nil && *occurrence.HandoffID == entry.Resource.HandoffID {
				if state == "dispatched" && occurrence.State == "uncertain" {
					reason = occurrence.Reason
				}
				occurrence.State, occurrence.Reason = state, reason
				head.Occurrences[slotKey] = occurrence
			}
		}
	}
}

func (m *MemoryLedger) recordRoutineOutcome(ctx context.Context, privileges PrivilegeStore, h contracts.Handoff, outcome CapabilityOutcome) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, head := range m.handoffsLocked().Routines {
		if head.Owner != h.OwnerID {
			continue
		}
		for key, occ := range head.Occurrences {
			if occ.HandoffID == nil || *occ.HandoffID != h.HandoffID {
				continue
			}
			if occ.Reason != "" || (occ.State != "uncertain" && occ.State != "dispatched") {
				return nil
			}
			if err := privileges.RecordOutcome(ctx, "dagu", "routine:"+h.DaguDAG, outcome); err != nil {
				return ErrPrivilegeStore
			}
			occ.Reason = "dagu_" + string(outcome)
			head.Occurrences[key] = occ
			if err := m.persistLocked(); err != nil {
				return ErrPrivilegeStore
			}
			return nil
		}
	}
	return ErrPrivilegeStore
}

func (m *MemoryLedger) emitLinkedRoutineResultLocked(entry storedHandoff, now time.Time) error {
	if entry.Resource.DeviceID != "@routine" { return nil }
	for _, head := range m.handoffsLocked().Routines {
		for _, occurrence := range head.Occurrences {
			if occurrence.HandoffID != nil && *occurrence.HandoffID == entry.Resource.HandoffID {
				return m.emitRoutineResultLocked(occurrence, now)
			}
		}
	}
	return nil
}

func (m *MemoryLedger) emitHandoffResultLocked(handoff contracts.Handoff, now time.Time) error {
	event := contracts.DeviceOutboxEvent{EventID: "handoff_result:" + handoff.HandoffID, OwnerID: handoff.OwnerID,
		OriginKind: contracts.OutboxOriginHandoffResult, SourceLabel: "handoff", Payload: mustJSON(map[string]string{
			"handoff_id": handoff.HandoffID, "state": handoff.State,
		}), CreatedAt: now.UTC()}
	m.appendOutboxLocked(event)
	return nil
}

func (m *MemoryLedger) CreateRoutine(ctx context.Context, identity DeviceIdentity, definition contracts.RoutineDefinition, now time.Time) (contracts.Routine, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Routine{}, err
	}
	if identity.OwnerID == "" || identity.DeviceID == "" || identity.Role != "" && identity.Role != "user" {
		return contracts.Routine{}, ErrForbidden
	}
	if err := ValidateRoutineDefinition(definition); err != nil {
		return contracts.Routine{}, err
	}
	envelope, err := m.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, "")
	if err != nil || !subset(definition.HandoffTemplate.AllowedTools, envelope.AllowedTools) ||
		!subset(definition.HandoffTemplate.AllowedDestinations, envelope.AllowedDestinations) {
		return contracts.Routine{}, ErrForbidden
	}
	if definition.WorkerUnavailablePolicy == "fallback" {
		fallback, err := m.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, *definition.PermittedFallback)
		if err != nil || fallback.DaguDAG != envelope.DaguDAG {
			return contracts.Routine{}, ErrForbidden
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	id, err := newResourceID("r_")
	if err != nil {
		return contracts.Routine{}, err
	}
	effective := nextUTCMidnightSecond(now)
	routine := contracts.Routine{RoutineDefinition: definition, OwnerID: identity.OwnerID, RoutineID: id, Version: 1, EffectiveAt: effective}
	m.handoffsLocked().Routines[id] = &routineHeadMemory{Owner: identity.OwnerID, Device: identity.DeviceID, Active: 1,
		Cursor: effective.Add(-time.Second), Versions: []contracts.Routine{routine}, Occurrences: map[string]contracts.Occurrence{}}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.Routine{}, err
	}
	return routine, nil
}

func (m *MemoryLedger) UpdateRoutine(ctx context.Context, identity DeviceIdentity, id string, expected int64, definition contracts.RoutineDefinition, now time.Time) (contracts.Routine, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Routine{}, err
	}
	if err := ValidateRoutineDefinition(definition); err != nil {
		return contracts.Routine{}, err
	}
	envelope, err := m.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, "")
	if err != nil || !subset(definition.HandoffTemplate.AllowedTools, envelope.AllowedTools) ||
		!subset(definition.HandoffTemplate.AllowedDestinations, envelope.AllowedDestinations) {
		return contracts.Routine{}, ErrForbidden
	}
	if definition.WorkerUnavailablePolicy == "fallback" {
		fallback, err := m.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, *definition.PermittedFallback)
		if err != nil || fallback.DaguDAG != envelope.DaguDAG {
			return contracts.Routine{}, ErrForbidden
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	head, ok := m.handoffsLocked().Routines[id]
	if !ok || head.Owner != identity.OwnerID {
		return contracts.Routine{}, ErrNotFound
	}
	if head.Active != expected {
		return contracts.Routine{}, ErrVersionConflict
	}
	effective := nextUTCMidnightSecond(now)
	if head.Versions[len(head.Versions)-1].EffectiveAt.Equal(effective) {
		return contracts.Routine{}, ErrVersionConflict
	}
	routine := contracts.Routine{RoutineDefinition: definition, OwnerID: head.Owner, RoutineID: id, Version: head.Active + 1, EffectiveAt: effective}
	head.Active = routine.Version
	head.Versions = append(head.Versions, routine)
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.Routine{}, err
	}
	return routine, nil
}

func (m *MemoryLedger) GetRoutine(ctx context.Context, identity DeviceIdentity, id string) (contracts.Routine, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Routine{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	head, ok := m.handoffsLocked().Routines[id]
	if !ok || head.Owner != identity.OwnerID {
		return contracts.Routine{}, ErrNotFound
	}
	return head.Versions[head.Active-1], nil
}

func (m *MemoryLedger) GetRoutineVersion(ctx context.Context, identity DeviceIdentity, id string, version int64) (contracts.Routine, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Routine{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	head, ok := m.handoffsLocked().Routines[id]
	if !ok || head.Owner != identity.OwnerID || version < 1 || version > int64(len(head.Versions)) {
		return contracts.Routine{}, ErrNotFound
	}
	return head.Versions[version-1], nil
}

func (m *MemoryLedger) ListPendingOccurrences(ctx context.Context, identity DeviceIdentity, routineID string) ([]contracts.Occurrence, error) {
	if err := ctx.Err(); err != nil { return nil, err }
	m.mu.Lock()
	defer m.mu.Unlock()
	head, ok := m.handoffsLocked().Routines[routineID]
	if !ok || head.Owner != identity.OwnerID { return nil, ErrNotFound }
	out := make([]contracts.Occurrence, 0)
	for _, occurrence := range head.Occurrences {
		if occurrence.State == "scheduled" || occurrence.State == "deferred" || occurrence.State == "uncertain" || (occurrence.State == "dispatched" && occurrence.Reason == "") {
			out = append(out, occurrence)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ScheduledFor.Before(out[j].ScheduledFor) })
	return out, nil
}

func (m *MemoryLedger) ListRoutines(ctx context.Context, identity DeviceIdentity) ([]contracts.Routine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []contracts.Routine{}
	for _, head := range m.handoffsLocked().Routines {
		if head.Owner == identity.OwnerID {
			out = append(out, head.Versions[head.Active-1])
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RoutineID < out[j].RoutineID })
	return out, nil
}

func (m *MemoryLedger) Materialize(ctx context.Context, identity DeviceIdentity, id string, now time.Time) ([]contracts.Occurrence, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	head, ok := m.handoffsLocked().Routines[id]
	if !ok || head.Owner != identity.OwnerID {
		return nil, ErrNotFound
	}
	now = now.UTC()
	if !head.Cursor.Before(now) {
		return []contracts.Occurrence{}, nil
	}
	windowEnd := head.Cursor.Add(31 * 24 * time.Hour)
	if windowEnd.After(now) {
		windowEnd = now
	}
	from := head.Cursor.UTC()
	created := []contracts.Occurrence{}
	for _, version := range head.Versions {
		versionEnd := windowEnd
		for _, next := range head.Versions {
			if next.Version > version.Version && next.EffectiveAt.Before(versionEnd) {
				versionEnd = next.EffectiveAt
			}
		}
		windowStart := from
		if version.EffectiveAt.After(windowStart) {
			windowStart = version.EffectiveAt.Add(-time.Second)
		}
		if !windowStart.Before(versionEnd) {
			continue
		}
		slots, err := DueSlots(version.RoutineDefinition, windowStart, versionEnd)
		if err != nil {
			return nil, err
		}
		validSlots := make([]time.Time, 0, len(slots))
		for _, slot := range slots {
			validForVersion := true
			for _, next := range head.Versions {
				if next.Version > version.Version && !slot.Before(next.EffectiveAt) {
					validForVersion = false
					break
				}
			}
			if validForVersion {
				validSlots = append(validSlots, slot)
			}
		}
		newestDue := time.Time{}
		if version.MissedRunPolicy == "run_once" {
			for _, slot := range validSlots {
				if !now.Before(slot.Add(time.Minute)) && slot.After(newestDue) {
					newestDue = slot
				}
			}
		}
		for _, slot := range validSlots {
			key := slot.UTC().Format(time.RFC3339)
			if _, exists := head.Occurrences[key]; exists {
				continue
			}
			occurrence := contracts.Occurrence{OwnerID: head.Owner, RoutineID: id, Version: version.Version,
				ScheduledFor: slot, Deadline: slot.Add(time.Duration(version.DeadlineSeconds) * time.Second), State: "scheduled"}
			if !now.Before(slot.Add(60 * time.Second)) {
				switch version.MissedRunPolicy {
				case "skip":
					occurrence.State, occurrence.Reason = "skipped", "missed"
				case "run_once":
					if slot.Equal(newestDue) {
						occurrence.State = "scheduled"
					} else {
						occurrence.State, occurrence.Reason = "skipped", "superseded_by_newest_due_slot"
					}
				}
			}
			if occurrence.State == "scheduled" && !now.Before(occurrence.Deadline) {
				occurrence.State, occurrence.Reason = "expired", "deadline"
			}
			head.Occurrences[key] = occurrence
			created = append(created, occurrence)
			if occurrence.State == "skipped" || occurrence.State == "expired" {
				if err := m.emitRoutineResultLocked(occurrence, now); err != nil {
					m.restoreStateLocked(before)
					return nil, err
				}
			}
		}
	}
	head.Cursor = windowEnd
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return nil, err
	}
	return created, nil
}

func (m *MemoryLedger) PrepareOccurrence(ctx context.Context, identity DeviceIdentity, id string, scheduled time.Time, primaryAvailable, fallbackAvailable bool, now time.Time) (contracts.Occurrence, error) {
	if err := ctx.Err(); err != nil {
		return contracts.Occurrence{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	head, ok := m.handoffsLocked().Routines[id]
	if !ok || head.Owner != identity.OwnerID {
		return contracts.Occurrence{}, ErrNotFound
	}
	key := scheduled.UTC().Format(time.RFC3339)
	occurrence, ok := head.Occurrences[key]
	if !ok {
		return contracts.Occurrence{}, ErrNotFound
	}
	if occurrence.HandoffID != nil {
		return occurrence, nil
	}
	if !occurrenceOpen(occurrence.State) {
		return occurrence, nil
	}
	for otherKey, other := range head.Occurrences {
		if otherKey != key && other.ScheduledFor.Before(occurrence.ScheduledFor) && occurrenceOpen(other.State) {
			switch head.Versions[occurrence.Version-1].OverlapPolicy {
			case "skip":
				occurrence.State, occurrence.Reason = "skipped", "overlap"
				head.Occurrences[key] = occurrence
				if err := m.emitRoutineResultLocked(occurrence, now); err != nil {
					m.restoreStateLocked(before)
					return contracts.Occurrence{}, err
				}
				if err := m.persistLocked(); err != nil {
					m.restoreStateLocked(before)
					return contracts.Occurrence{}, err
				}
				return occurrence, nil
			case "queue":
				return occurrence, nil
			case "cancel_previous":
				if other.State == "uncertain" || other.State == "dispatched" {
					return occurrence, nil
				}
				if other.HandoffID != nil {
					child := m.handoffsLocked().Handoffs[*other.HandoffID]
					if child.Resource.State == "uncertain" || child.Resource.State == "dispatched" || child.Resource.State == "worker_claimed" {
						return occurrence, nil
					}
					if child.Resource.State == "accepted" {
						child.Resource.State = "cancelled"
						m.handoffsLocked().Handoffs[*other.HandoffID] = child
					}
				}
				other.State, other.Reason = "skipped", "superseded"
				head.Occurrences[otherKey] = other
				_ = m.emitRoutineResultLocked(other, now)
			}
		}
	}
	occurrence.State, occurrence.Reason = "scheduled", ""
	if !now.Before(occurrence.Deadline) {
		occurrence.State, occurrence.Reason = "expired", "deadline"
		head.Occurrences[key] = occurrence
		if err := m.emitRoutineResultLocked(occurrence, now); err != nil {
			m.restoreStateLocked(before)
			return contracts.Occurrence{}, err
		}
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.Occurrence{}, err
		}
		return occurrence, nil
	}
	version := head.Versions[occurrence.Version-1]
	selectedWorker, selectedRoute := "", ""
	versionDefinition := version.RoutineDefinition
	envelope, resolveErr := m.routeResolver.Resolve(versionDefinition.HandoffTemplate.DaguDAG, "")
	if resolveErr != nil {
		occurrence.State, occurrence.Reason = "deferred", "worker_unavailable"
		head.Occurrences[key] = occurrence
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.Occurrence{}, err
		}
		return occurrence, nil
	}
	selectedWorker, selectedRoute = envelope.WorkerID, envelope.WorkerRoute
	if !primaryAvailable {
		switch version.WorkerUnavailablePolicy {
		case "fail":
			occurrence.State, occurrence.Reason = "failed", "worker_unavailable"
		case "fallback":
			if fallbackAvailable && versionDefinition.PermittedFallback != nil {
				fallbackEnvelope, resolveErr := m.routeResolver.Resolve(versionDefinition.HandoffTemplate.DaguDAG, *versionDefinition.PermittedFallback)
				if resolveErr != nil {
					occurrence.State, occurrence.Reason = "deferred", "worker_unavailable"
				} else {
					selectedWorker, selectedRoute = fallbackEnvelope.WorkerID, fallbackEnvelope.WorkerRoute
					primaryAvailable = true
				}
			} else {
				occurrence.State, occurrence.Reason = "deferred", "worker_unavailable"
				head.Occurrences[key] = occurrence
				if err := m.persistLocked(); err != nil {
					m.restoreStateLocked(before)
					return contracts.Occurrence{}, err
				}
				return occurrence, nil
			}
		default:
			occurrence.State, occurrence.Reason = "deferred", "worker_unavailable"
			head.Occurrences[key] = occurrence
			if err := m.persistLocked(); err != nil {
				m.restoreStateLocked(before)
				return contracts.Occurrence{}, err
			}
			return occurrence, nil
		}
		if occurrence.State != "deferred" {
			head.Occurrences[key] = occurrence
		}
		if occurrence.State == "failed" {
			_ = m.emitRoutineResultLocked(occurrence, now)
		}
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.Occurrence{}, err
		}
		if occurrence.State == "failed" || occurrence.State == "deferred" {
			return occurrence, nil
		}
	}
	routineKey := id + "\n" + occurrence.ScheduledFor.UTC().Format(time.RFC3339)
	digest := sha256.Sum256([]byte(routineKey))
	hexKey := hex.EncodeToString(digest[:])
	offer := contracts.HandoffOffer{
		HandoffTemplate: version.HandoffTemplate, ClientRequestID: hexKey, TaskID: hexKey,
		InputRefs: []contracts.ArtifactHashRef{}, Deadline: occurrence.Deadline,
		SuppliedMemoryRevisions: []contracts.SnapshotSource{},
	}
	if selectedRoute == "" {
		occurrence.State, occurrence.Reason = "deferred", "worker_unavailable"
		head.Occurrences[key] = occurrence
		if err := m.persistLocked(); err != nil {
			m.restoreStateLocked(before)
			return contracts.Occurrence{}, err
		}
		return occurrence, nil
	}
	hash, err := CanonicalOfferHash(offer)
	if err != nil {
		return contracts.Occurrence{}, err
	}
	handoffID, err := newResourceID("h_")
	if err != nil {
		return contracts.Occurrence{}, err
	}
	child := contracts.Handoff{HandoffOffer: offer, HandoffID: handoffID, OwnerID: head.Owner, DeviceID: "@routine",
		DaguRunID: handoffID, State: "accepted"}
	m.handoffsLocked().Handoffs[handoffID] = storedHandoff{Handoff: offer, Resource: child, Hash: hash, Route: selectedRoute, Worker: selectedWorker}
	m.handoffsLocked().Idempotency[head.Owner+"\x00@routine\x00"+hexKey] = handoffID
	occurrence.HandoffID = &handoffID
	occurrence.State = "scheduled"
	occurrence.Reason = ""
	head.Occurrences[key] = occurrence
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return contracts.Occurrence{}, err
	}
	return occurrence, nil
}

func (m *MemoryLedger) Sweep(ctx context.Context, identity DeviceIdentity, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.backupStateLocked()
	for _, entry := range m.handoffsLocked().Handoffs {
		if entry.Resource.OwnerID == identity.OwnerID && (entry.Resource.State == "accepted" || entry.Resource.State == "uncertain" || entry.Resource.State == "dispatched" || entry.Resource.State == "worker_claimed") &&
			!now.Before(entry.Resource.Deadline) {
			entry.Resource.State = "expired"
			m.handoffsLocked().Handoffs[entry.Resource.HandoffID] = entry
			if err := m.terminalHandoffLocked(entry, now, "expired", true); err != nil {
				m.restoreStateLocked(before)
				return err
			}
		}
	}
	for _, head := range m.handoffsLocked().Routines {
		if head.Owner != identity.OwnerID {
			continue
		}
		for key, occurrence := range head.Occurrences {
			if occurrence.State == "scheduled" || occurrence.State == "deferred" {
				if !now.Before(occurrence.Deadline) {
					occurrence.State, occurrence.Reason = "expired", "deadline"
					head.Occurrences[key] = occurrence
					if err := m.emitRoutineResultLocked(occurrence, now); err != nil {
						return err
					}
				}
			}
		}
	}
	if err := m.persistLocked(); err != nil {
		m.restoreStateLocked(before)
		return err
	}
	return nil
}

func (m *MemoryLedger) emitRoutineResultLocked(occurrence contracts.Occurrence, now time.Time) error {
	event := contracts.DeviceOutboxEvent{EventID: "routine_result:" + occurrence.RoutineID + ":" + occurrence.ScheduledFor.UTC().Format(time.RFC3339),
		OwnerID: occurrence.OwnerID, OriginKind: contracts.OutboxOriginRoutineResult, SourceLabel: "routine",
		Payload: mustJSON(occurrence), CreatedAt: now.UTC()}
	m.appendOutboxLocked(event)
	return nil
}

func nextUTCMidnightSecond(now time.Time) time.Time {
	return now.UTC().Truncate(time.Second).Add(time.Second)
}

func newResourceID(prefix string) (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(random), nil
}

func cloneHandoff(handoff contracts.Handoff) contracts.Handoff {
	raw, _ := json.Marshal(handoff)
	var copy contracts.Handoff
	_ = json.Unmarshal(raw, &copy)
	return copy
}

func cloneClaim(claim *contracts.WorkerClaim) *contracts.WorkerClaim {
	if claim == nil { return nil }
	copy := *claim
	copy.OutputRefs = append([]contracts.ArtifactHashRef{}, claim.OutputRefs...)
	return &copy
}

func equalJSON(left, right any) bool {
	leftRaw, leftErr := json.Marshal(left)
	rightRaw, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && string(leftRaw) == string(rightRaw)
}

func isDaguTerminal(status string) bool {
	switch strings.ToLower(status) {
	case "succeeded", "success", "failed", "cancelled", "canceled", "aborted":
		return true
	default:
		return false
	}
}

func validateVerification(defined []string, verification contracts.Verification) error {
	if len(verification.Checks) != len(defined) {
		return ErrInvalidContract
	}
	passed := true
	seen := map[string]bool{}
	for _, check := range verification.Checks {
		if seen[check.Check] || !containsString(defined, check.Check) || len(check.Evidence) == 0 ||
			validateArtifactRefs(check.Evidence) != nil {
			return ErrInvalidContract
		}
		seen[check.Check] = true
		passed = passed && check.Passed
	}
	if passed && verification.Verdict != "verified" || !passed && verification.Verdict != "verification_failed" {
		return ErrInvalidContract
	}
	return nil
}

func containsString(values []string, target string) bool {
	for _, value := range values { if value == target { return true } }
	return false
}

func subset(values, envelope []string) bool {
	allowed := make(map[string]bool, len(envelope))
	for _, value := range envelope {
		allowed[value] = true
	}
	for _, value := range values {
		if !allowed[value] {
			return false
		}
	}
	return true
}

var _ HandoffRoutineStore = (*MemoryLedger)(nil)
