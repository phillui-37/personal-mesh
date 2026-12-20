package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func (s *SQLLedger) ReadSnapshot(ctx context.Context, q contracts.SnapshotQuery) (contracts.UserSnapshot, error) {
	if err := snapshotIdentity(q.Identity); err != nil {
		return contracts.UserSnapshot{}, err
	}
	var snapshot contracts.UserSnapshot
	err := s.db.QueryRowContext(ctx, `SELECT owner_id, ledger_epoch, snapshot_version, parent_version,
		base_revision, compiled_by_model, created_at FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=(SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id=1)
		ORDER BY snapshot_version DESC LIMIT 1`, q.Identity.OwnerID).Scan(
		&snapshot.OwnerID, &snapshot.LedgerEpoch, &snapshot.SnapshotVersion, &snapshot.ParentVersion,
		&snapshot.BaseRevision, &snapshot.CompiledByModel, &snapshot.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.UserSnapshot{}, ErrSnapshotNotFound
	}
	if err != nil {
		return snapshot, err
	}
	registered, err := s.registeredSnapshotAspects(ctx, q.Identity.OwnerID, snapshot.LedgerEpoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	selected, err := ResolveSnapshotAspect(registered, q.Aspect, q.TaskTags)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	snapshot, err = readSnapshotVersionDB(ctx, s.db, q.Identity.OwnerID, snapshot.LedgerEpoch, snapshot.SnapshotVersion)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	out := make([]contracts.SnapshotSlot, 0, len(snapshot.Slots))
	for _, slot := range snapshot.Slots {
		if slot.State != contracts.StateActive || !isLiveAt(slot.ExpiresAt, time.Now().UTC()) || !memoryScopeAllowed(ctx, slot.Scope) ||
			(slot.Aspect != contracts.AspectCore && slot.Aspect != selected) {
			continue
		}
		live := len(slot.Sources) > 0
		permitted := true
		for _, source := range slot.Sources {
			var forgotten bool
			var status, dataClass, scope string
			var purposes, routes []byte
			err := s.db.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, data_class,
				allowed_purposes, permitted_routes, scope FROM memory_claims
				WHERE owner_id=$1 AND memory_id=$2`, q.Identity.OwnerID, source.MemoryID).Scan(
				&forgotten, &status, &dataClass, &purposes, &routes, &scope,
			)
			if errors.Is(err, sql.ErrNoRows) || forgotten || status == "forgotten" || status == "superseded" {
				live = false
				break
			}
			if err != nil {
				return contracts.UserSnapshot{}, err
			}
			if !memoryScopeAllowed(ctx, scope) {
				permitted = false
				break
			}
			var exact bool
			if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revisions
				WHERE owner_id=$1 AND memory_id=$2 AND server_revision=$3)`,
				q.Identity.OwnerID, source.MemoryID, source.ServerRevision).Scan(&exact); err != nil {
				return contracts.UserSnapshot{}, err
			}
			if !exact {
				live = false
				break
			}
			var allowedPurposes, permittedRoutes []string
			if err := json.Unmarshal(purposes, &allowedPurposes); err != nil {
				return contracts.UserSnapshot{}, err
			}
			if err := json.Unmarshal(routes, &permittedRoutes); err != nil {
				return contracts.UserSnapshot{}, err
			}
			if !contracts.PurposePermitted(q.Purpose, allowedPurposes) ||
				!contracts.RoutePermitsClaim(q.ModelRoute, permittedRoutes, contracts.DataClass(dataClass)) {
				permitted = false
			}
			var invalidated bool
			err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revisions
				WHERE owner_id=$1 AND memory_id=$2 AND server_revision>$3
				AND operation IN ('forget','correct','supersede','conflict_resolve'))`,
				q.Identity.OwnerID, source.MemoryID, source.ServerRevision).Scan(&invalidated)
			if err != nil {
				return contracts.UserSnapshot{}, err
			}
			if invalidated {
				live = false
				break
			}
		}
		if live && permitted {
			out = append(out, slot)
		}
	}
	snapshot.Slots = out
	return snapshot, nil
}

func readSnapshotVersion(ctx context.Context, tx *sql.Tx, owner, epoch string, version int64) (contracts.UserSnapshot, error) {
	return readSnapshotVersionDB(ctx, tx, owner, epoch, version)
}

type snapshotQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readSnapshotVersionDB(ctx context.Context, db snapshotQueryer, owner, epoch string, version int64) (contracts.UserSnapshot, error) {
	var snapshot contracts.UserSnapshot
	snapshot.Slots = []contracts.SnapshotSlot{}
	err := db.QueryRowContext(ctx, `SELECT owner_id, ledger_epoch, snapshot_version, parent_version,
		base_revision, compiled_by_model, created_at FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2 AND snapshot_version=$3`,
		owner, epoch, version).Scan(&snapshot.OwnerID, &snapshot.LedgerEpoch, &snapshot.SnapshotVersion,
		&snapshot.ParentVersion, &snapshot.BaseRevision, &snapshot.CompiledByModel, &snapshot.CreatedAt)
	if err != nil {
		return snapshot, err
	}
	rows, err := db.QueryContext(ctx, `SELECT slot_id, key, value_code, scope, aspect, kind, tag, tier,
		state, sensitivity_class, evidence_count, last_reinforced_at, expires_at
		FROM user_snapshot_slots WHERE owner_id=$1 AND ledger_epoch=$2 AND snapshot_version=$3
		ORDER BY slot_id`, owner, epoch, version)
	if err != nil {
		return snapshot, err
	}
	defer rows.Close()
	var slots []contracts.SnapshotSlot
	for rows.Next() {
		var slot contracts.SnapshotSlot
		var expires sql.NullTime
		if err := rows.Scan(&slot.SlotID, &slot.Key, &slot.ValueCode, &slot.Scope, &slot.Aspect,
			&slot.Kind, &slot.Tag, &slot.Tier, &slot.State, &slot.SensitivityClass,
			&slot.EvidenceCount, &slot.LastReinforcedAt, &expires); err != nil {
			return snapshot, err
		}
		if expires.Valid {
			slot.ExpiresAt = &expires.Time
		}
		slots = append(slots, slot)
	}
	if err := rows.Err(); err != nil {
		return snapshot, err
	}
	if err := rows.Close(); err != nil {
		return snapshot, err
	}
	for _, slot := range slots {
		sources, err := db.QueryContext(ctx, `SELECT memory_id, server_revision FROM user_snapshot_slot_sources
			WHERE owner_id=$1 AND ledger_epoch=$2 AND snapshot_version=$3 AND slot_id=$4
			ORDER BY memory_id, server_revision`, owner, epoch, version, slot.SlotID)
		if err != nil {
			return snapshot, err
		}
		for sources.Next() {
			var source contracts.SnapshotSource
			if err := sources.Scan(&source.MemoryID, &source.ServerRevision); err != nil {
				sources.Close()
				return snapshot, err
			}
			slot.Sources = append(slot.Sources, source)
		}
		err = sources.Err()
		sources.Close()
		if err != nil {
			return snapshot, err
		}
		snapshot.Slots = append(snapshot.Slots, slot)
	}
	return snapshot, nil
}

func insertSnapshotSlots(ctx context.Context, tx *sql.Tx, snapshot contracts.UserSnapshot) error {
	for _, slot := range snapshot.Slots {
		_, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_slots(owner_id, ledger_epoch,
			snapshot_version, slot_id, key, value_code, scope, aspect, kind, tag, tier, state,
			sensitivity_class, evidence_count, last_reinforced_at, expires_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
			snapshot.OwnerID, snapshot.LedgerEpoch, snapshot.SnapshotVersion, slot.SlotID, slot.Key,
			slot.ValueCode, slot.Scope, slot.Aspect, slot.Kind, slot.Tag, slot.Tier, slot.State,
			slot.SensitivityClass, slot.EvidenceCount, slot.LastReinforcedAt, slot.ExpiresAt)
		if err != nil {
			return err
		}
		for _, source := range slot.Sources {
			if _, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_slot_sources(owner_id,
				ledger_epoch, snapshot_version, slot_id, memory_id, server_revision)
				VALUES($1,$2,$3,$4,$5,$6)`, snapshot.OwnerID, snapshot.LedgerEpoch,
				snapshot.SnapshotVersion, slot.SlotID, source.MemoryID, source.ServerRevision); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *SQLLedger) Compile(ctx context.Context, request contracts.CompileRequest) (contracts.UserSnapshot, error) {
	if request.OwnerID == "" || request.DeviceID == "" || request.CommandID == "" ||
		request.CompiledByModel == "" || request.ExpectedLedgerEpoch == "" {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	defer tx.Rollback()
	var epoch string
	if err := tx.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta
		WHERE singleton_id=1 FOR UPDATE`).Scan(&epoch); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if epoch != request.ExpectedLedgerEpoch {
		return contracts.UserSnapshot{}, &LedgerEpochMismatchError{Current: epoch}
	}
	hash := commandHash(request)
	var oldHash string
	var oldVersion int64
	err = tx.QueryRowContext(ctx, `SELECT command_sha256, snapshot_version FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2 AND command_id=$3`,
		request.OwnerID, epoch, request.CommandID).Scan(&oldHash, &oldVersion)
	if err == nil {
		if oldHash != hash {
			return contracts.UserSnapshot{}, ErrIdempotencyMismatch
		}
		replayed, err := readSnapshotVersion(ctx, tx, request.OwnerID, epoch, oldVersion)
		if err != nil {
			return contracts.UserSnapshot{}, err
		}
		return redactSnapshotSources(ctx, tx, replayed), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return contracts.UserSnapshot{}, err
	}
	parent, err := latestSnapshot(ctx, tx, request.OwnerID, epoch)
	if errors.Is(err, sql.ErrNoRows) {
		parent = contracts.UserSnapshot{OwnerID: request.OwnerID, LedgerEpoch: epoch, Slots: []contracts.SnapshotSlot{}}
		if err := insertSnapshotVersion(ctx, tx, parent, "seed", "seed", commandHash(request.OwnerID+epoch), time.Now().UTC()); err != nil {
			return contracts.UserSnapshot{}, err
		}
		for _, aspect := range []contracts.AspectID{
			contracts.AspectCore, contracts.AspectWork, contracts.AspectPersonalDev, contracts.AspectDaily,
		} {
			if _, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_aspects(owner_id, ledger_epoch,
				aspect, introduced_version) VALUES($1,$2,$3,0)`, request.OwnerID, epoch, aspect); err != nil {
				return contracts.UserSnapshot{}, err
			}
		}
	} else if err != nil {
		return contracts.UserSnapshot{}, err
	}
	if parent.SnapshotVersion != request.ParentVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	if request.FromRevision != parent.BaseRevision || request.ThroughRevision < request.FromRevision {
		return contracts.UserSnapshot{}, ErrInvalidMutation
	}
	var head int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(server_revision),0)
		FROM memory_revisions WHERE owner_id=$1`, request.OwnerID).Scan(&head); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if request.ThroughRevision > head {
		return contracts.UserSnapshot{}, ErrInvalidMutation
	}
	parent, err = readSnapshotVersion(ctx, tx, request.OwnerID, epoch, parent.SnapshotVersion)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	next := contracts.UserSnapshot{
		OwnerID: request.OwnerID, LedgerEpoch: epoch, SnapshotVersion: parent.SnapshotVersion + 1,
		ParentVersion: parent.SnapshotVersion, BaseRevision: request.ThroughRevision,
		CompiledByModel: request.CompiledByModel, CreatedAt: time.Now().UTC(),
		Slots: append([]contracts.SnapshotSlot{}, parent.Slots...),
	}
	byID := make(map[string]int, len(next.Slots))
	type pendingObservation struct {
		slotID, sessionID string
		source contracts.SnapshotSource
	}
	var observations []pendingObservation
	for i := range next.Slots {
		byID[next.Slots[i].SlotID] = i
	}
	for _, patch := range request.Patches {
		if patch.Op == contracts.OpProposeNewAspect {
			if !validAspect(patch.Aspect) || patch.Aspect == contracts.AspectCore ||
				patch.SlotID == "" || aspectRegistered(ctx, tx, request.OwnerID, epoch, patch.Aspect) {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			raw, _ := json.Marshal(uniqueSources(patch.Sources))
			_, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_aspect_proposals(owner_id,
				ledger_epoch, proposal_id, aspect, sources, status, proposed_version)
				VALUES($1,$2,$3,$4,$5,'pending',$6) ON CONFLICT DO NOTHING`,
				request.OwnerID, epoch, patch.SlotID, patch.Aspect, raw, next.SnapshotVersion)
			if err != nil {
				return contracts.UserSnapshot{}, err
			}
			continue
		}
		if index, exists := byID[patch.SlotID]; exists &&
			(next.Slots[index].Tag == contracts.TagUserStated || next.Slots[index].Kind == contracts.SlotPinnedRules) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if patch.Op == contracts.OpExpire {
			index, exists := byID[patch.SlotID]
			if !exists {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			target := next.Slots[index]
			if target.Tier == contracts.Tier3 || target.Tag == contracts.TagUserStated {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			for _, source := range target.Sources {
				var pinned bool
				err := tx.QueryRowContext(ctx, `SELECT pinned FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`,
					request.OwnerID, source.MemoryID).Scan(&pinned)
				if err == nil && pinned { return contracts.UserSnapshot{}, ErrInvalidMutation }
				if err != nil && !errors.Is(err, sql.ErrNoRows) { return contracts.UserSnapshot{}, err }
			}
			expiredActive := target.Kind == contracts.SlotActiveContext && !isLiveAt(target.ExpiresAt, time.Now().UTC())
			staleSource := len(target.Sources) == 0
			for _, source := range target.Sources {
				var forgotten bool
				var status string
				var revision int64
				err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision
					FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, request.OwnerID, source.MemoryID).
					Scan(&forgotten, &status, &revision)
				if err != nil || forgotten || status == "forgotten" || status == "superseded" || revision > source.ServerRevision {
					if err != nil && !errors.Is(err, sql.ErrNoRows) { return contracts.UserSnapshot{}, err }
					staleSource = true
					break
				}
			}
			if !expiredActive && !staleSource { return contracts.UserSnapshot{}, ErrInvalidMutation }
			next.Slots[index].State = contracts.StateExpired
			continue
		}
		if patch.SlotID == "" || !aspectRegistered(ctx, tx, request.OwnerID, epoch, patch.Aspect) ||
			!validPreference(patch.Key, patch.ValueCode, patch.Tier) ||
			patch.Tag == contracts.TagUserStated || patch.Kind == contracts.SlotPinnedRules {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		sources := uniqueSources(patch.Sources)
		index, exists := byID[patch.SlotID]
		var prior contracts.SnapshotSlot
		if exists {
			prior = next.Slots[index]
		}
		for _, source := range sources {
			alreadyPresent := false
			if exists {
				for _, old := range prior.Sources {
					if old == source { alreadyPresent = true; break }
				}
			}
			if alreadyPresent { continue }
			if source.ServerRevision <= request.FromRevision || source.ServerRevision > request.ThroughRevision {
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			var forgotten bool
			var status string
			err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status FROM memory_claims
				WHERE owner_id=$1 AND memory_id=$2`, request.OwnerID, source.MemoryID).Scan(&forgotten, &status)
			if err != nil || forgotten || status == "forgotten" || status == "superseded" {
				if err != nil { return contracts.UserSnapshot{}, err }
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			var invalidated bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revisions
				WHERE owner_id=$1 AND memory_id=$2 AND server_revision>$3
				AND operation IN ('forget','correct','supersede','conflict_resolve'))`,
				request.OwnerID, source.MemoryID, source.ServerRevision).Scan(&invalidated); err != nil { return contracts.UserSnapshot{}, err }
			if invalidated { return contracts.UserSnapshot{}, ErrInvalidMutation }
		}
		if patch.Op != contracts.OpAddCandidate && patch.Op != contracts.OpReinforce &&
			patch.Op != contracts.OpProposeSupersede {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if exists && (prior.Aspect != patch.Aspect || prior.Key != patch.Key ||
			prior.Scope != patch.Scope || prior.ValueCode != patch.ValueCode) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		contradiction := false
		for _, other := range next.Slots {
			if other.State != contracts.StateActive && other.State != contracts.StateCandidate { continue }
			if other.Aspect == patch.Aspect && other.Key == patch.Key && other.Scope == patch.Scope && other.ValueCode != patch.ValueCode ||
				other.Aspect == contracts.AspectCore && other.Kind == contracts.SlotPinnedRules &&
					other.Key == patch.Key && other.Scope == patch.Scope && other.ValueCode != patch.ValueCode {
				contradiction = true
			}
		}
		slot := contracts.SnapshotSlot{
			SlotID: patch.SlotID, Key: patch.Key, ValueCode: patch.ValueCode, Scope: patch.Scope,
			Aspect: patch.Aspect, Kind: patch.Kind, Tag: patch.Tag, Tier: patch.Tier,
			State: contracts.StateCandidate, Sources: sources,
			LastReinforcedAt: next.CreatedAt, ExpiresAt: patch.ExpiresAt,
		}
		if exists {
			slot = prior
			slot.Sources = uniqueSources(append(slot.Sources, sources...))
			slot.LastReinforcedAt = next.CreatedAt
		} else {
			byID[patch.SlotID] = len(next.Slots)
			next.Slots = append(next.Slots, slot)
			index = len(next.Slots)-1
		}
		evidence := map[string]bool{}
		maxClass := contracts.DataClassPublic
		for _, source := range slot.Sources {
			var session, sourceDevice string
			var class contracts.DataClass
			err := tx.QueryRowContext(ctx, `SELECT r.source_id, r.source_device_id, r.data_class
				FROM memory_revisions r WHERE r.owner_id=$1 AND r.memory_id=$2 AND r.server_revision=$3`,
				request.OwnerID, source.MemoryID, source.ServerRevision).Scan(&session, &sourceDevice, &class)
			if errors.Is(err, sql.ErrNoRows) { return contracts.UserSnapshot{}, ErrInvalidMutation }
			if err != nil { return contracts.UserSnapshot{}, err }
			if classRank(class) > classRank(maxClass) { maxClass = class }
			if session == "" { session = sourceDevice }
			if session == "" { session = request.DeviceID }
			evidence[session] = true
			observations = append(observations, pendingObservation{patch.SlotID, session, source})
		}
		slot.EvidenceCount = len(evidence)
		slot.SensitivityClass = maxClass
		switch {
		case contradiction: slot.State = contracts.StateReview
		case slot.Tier == contracts.Tier3: slot.State = contracts.StateCandidate
		case slot.Tier == contracts.Tier1 && slot.EvidenceCount >= 2,
			slot.Tier == contracts.Tier2 && slot.EvidenceCount >= 3: slot.State = contracts.StateActive
		default: slot.State = contracts.StateCandidate
		}
		next.Slots[index] = slot
	}
	if err := insertSnapshotVersion(ctx, tx, next, request.CompiledByModel, request.CommandID, hash, next.CreatedAt); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := insertSnapshotSlots(ctx, tx, next); err != nil {
		return contracts.UserSnapshot{}, err
	}
	for _, observation := range observations {
		if _, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_observations(owner_id, ledger_epoch,
			snapshot_version, slot_id, session_id, memory_id, server_revision)
			VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, request.OwnerID, epoch,
			next.SnapshotVersion, observation.slotID, observation.sessionID,
			observation.source.MemoryID, observation.source.ServerRevision); err != nil {
			return contracts.UserSnapshot{}, err
		}
	}
	next = redactSnapshotSources(ctx, tx, next)
	if err := tx.Commit(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	return next, nil
}

func latestSnapshot(ctx context.Context, tx *sql.Tx, owner, epoch string) (contracts.UserSnapshot, error) {
	var snapshot contracts.UserSnapshot
	err := tx.QueryRowContext(ctx, `SELECT owner_id, ledger_epoch, snapshot_version, parent_version,
		base_revision, compiled_by_model, created_at FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2 ORDER BY snapshot_version DESC LIMIT 1 FOR UPDATE`,
		owner, epoch).Scan(&snapshot.OwnerID, &snapshot.LedgerEpoch, &snapshot.SnapshotVersion,
		&snapshot.ParentVersion, &snapshot.BaseRevision, &snapshot.CompiledByModel, &snapshot.CreatedAt)
	return snapshot, err
}

func (s *SQLLedger) registeredSnapshotAspects(ctx context.Context, owner, epoch string) (map[contracts.AspectID]bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT aspect FROM user_snapshot_aspects WHERE owner_id=$1 AND ledger_epoch=$2`, owner, epoch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	registered := map[contracts.AspectID]bool{
		contracts.AspectCore:        true,
		contracts.AspectWork:        true,
		contracts.AspectPersonalDev: true,
		contracts.AspectDaily:       true,
	}
	for rows.Next() {
		var aspect contracts.AspectID
		if err := rows.Scan(&aspect); err != nil {
			return nil, err
		}
		registered[aspect] = true
	}
	return registered, rows.Err()
}

func aspectRegistered(ctx context.Context, tx *sql.Tx, owner, epoch string, aspect contracts.AspectID) bool {
	var exists bool
	_ = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM user_snapshot_aspects
		WHERE owner_id=$1 AND ledger_epoch=$2 AND aspect=$3)`, owner, epoch, aspect).Scan(&exists)
	return exists
}

func insertSnapshotVersion(ctx context.Context, tx *sql.Tx, snapshot contracts.UserSnapshot,
	model, commandID, hash string, created time.Time) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO user_snapshots(owner_id, ledger_epoch, snapshot_version,
		parent_version, base_revision, compiled_by_model, created_at, command_id, command_sha256)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, snapshot.OwnerID, snapshot.LedgerEpoch,
		snapshot.SnapshotVersion, snapshot.ParentVersion, snapshot.BaseRevision, model, created, commandID, hash)
	return err
}

func (s *SQLLedger) ListProposals(ctx context.Context, identity contracts.Identity) (contracts.ProposalList, error) {
	if err := snapshotIdentity(identity); err != nil {
		return contracts.ProposalList{}, err
	}
	var epoch string
	if err := s.db.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta
		WHERE singleton_id=1`).Scan(&epoch); err != nil {
		return contracts.ProposalList{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT proposal_id, aspect, sources, status
		FROM user_snapshot_aspect_proposals WHERE owner_id=$1 AND ledger_epoch=$2
		AND status='pending' ORDER BY proposed_version, proposal_id`, identity.OwnerID, epoch)
	if err != nil {
		return contracts.ProposalList{}, err
	}
	defer rows.Close()
	result := contracts.ProposalList{Proposals: []contracts.AspectProposal{}}
	var proposals []contracts.AspectProposal
	for rows.Next() {
		var proposal contracts.AspectProposal
		var raw []byte
		if err := rows.Scan(&proposal.ProposalID, &proposal.Aspect, &raw, &proposal.Status); err != nil {
			return result, err
		}
		if err := json.Unmarshal(raw, &proposal.Sources); err != nil {
			return result, err
		}
		proposals = append(proposals, proposal)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	if err := rows.Close(); err != nil {
		return result, err
	}
	for _, proposal := range proposals {
		valid := len(proposal.Sources) > 0
		for _, source := range proposal.Sources {
			var forgotten bool
			var status string
			var revision int64
			err := s.db.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision
				FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, identity.OwnerID, source.MemoryID).
				Scan(&forgotten, &status, &revision)
			if err != nil || forgotten || status == "forgotten" || status == "superseded" || revision != source.ServerRevision {
				if err != nil && !errors.Is(err, sql.ErrNoRows) { return result, err }
				valid = false
				break
			}
		}
		if !valid { continue }
		result.Proposals = append(result.Proposals, proposal)
	}
	return result, nil
}

func (s *SQLLedger) DecideAspect(ctx context.Context, request contracts.AspectDecision) (contracts.UserSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	defer tx.Rollback()
	if err := validateWrite(request.Write); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if request.ProposalID == "" || (request.Decision != "confirm" && request.Decision != "reject") {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	epoch, err := lockEpoch(ctx, tx, request.Write.ExpectedLedgerEpoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	hash := commandHash(request)
	replay, found, err := snapshotCommandReplay(ctx, tx, request.Write.Identity.OwnerID, epoch, request.Write.CommandID, hash)
	if err != nil || found {
		return replay, err
	}
	parent, err := latestSnapshot(ctx, tx, request.Write.Identity.OwnerID, epoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	if parent.SnapshotVersion != request.Write.ParentVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	var aspect contracts.AspectID
	var rawSources []byte
	err = tx.QueryRowContext(ctx, `SELECT aspect, sources FROM user_snapshot_aspect_proposals
		WHERE owner_id=$1 AND ledger_epoch=$2 AND proposal_id=$3 AND status='pending' FOR UPDATE`,
		request.Write.Identity.OwnerID, epoch, request.ProposalID).Scan(&aspect, &rawSources)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	var sources []contracts.SnapshotSource
	if err := json.Unmarshal(rawSources, &sources); err != nil { return contracts.UserSnapshot{}, err }
	if request.Decision == "confirm" {
		if len(sources) == 0 { return contracts.UserSnapshot{}, ErrSnapshotInvalid }
		for _, source := range sources {
			var forgotten bool
			var status string
			var revision int64
			err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision
				FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, request.Write.Identity.OwnerID, source.MemoryID).
				Scan(&forgotten, &status, &revision)
			if err != nil || forgotten || status == "forgotten" || status == "superseded" || revision != source.ServerRevision {
				if err != nil && !errors.Is(err, sql.ErrNoRows) { return contracts.UserSnapshot{}, err }
				return contracts.UserSnapshot{}, ErrSnapshotInvalid
			}
		}
	}
	status := "rejected"
	if request.Decision == "confirm" {
		status = "confirmed"
	}
	if _, err := tx.ExecContext(ctx, `UPDATE user_snapshot_aspect_proposals SET status=$1
		WHERE owner_id=$2 AND ledger_epoch=$3 AND proposal_id=$4`,
		status, request.Write.Identity.OwnerID, epoch, request.ProposalID); err != nil {
		return contracts.UserSnapshot{}, err
	}
	parent, err = readSnapshotVersion(ctx, tx, request.Write.Identity.OwnerID, epoch, parent.SnapshotVersion)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	parent.SnapshotVersion++
	parent.ParentVersion = parent.SnapshotVersion - 1
	parent.CompiledByModel = "control"
	parent.CreatedAt = time.Now().UTC()
	if err := insertSnapshotVersion(ctx, tx, parent, "control", request.Write.CommandID, hash, parent.CreatedAt); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if request.Decision == "confirm" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_aspects(owner_id, ledger_epoch,
			aspect, introduced_version) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
			request.Write.Identity.OwnerID, epoch, aspect, parent.SnapshotVersion); err != nil {
			return contracts.UserSnapshot{}, err
		}
	}
	if err := insertSnapshotSlots(ctx, tx, parent); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	return parent, nil
}

func (s *SQLLedger) DecideSlot(ctx context.Context, request contracts.SlotDecision) (contracts.UserSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	defer tx.Rollback()
	if err := validateWrite(request.Write); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if request.SlotID == "" || (request.Decision != "adopt" && request.Decision != "reject" && request.Decision != "pin") {
		return contracts.UserSnapshot{}, ErrSnapshotInvalid
	}
	epoch, err := lockEpoch(ctx, tx, request.Write.ExpectedLedgerEpoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	hash := commandHash(request)
	replay, found, err := snapshotCommandReplay(ctx, tx, request.Write.Identity.OwnerID, epoch, request.Write.CommandID, hash)
	if err != nil || found {
		return replay, err
	}
	parent, err := latestSnapshot(ctx, tx, request.Write.Identity.OwnerID, epoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	if parent.SnapshotVersion != request.Write.ParentVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	snapshot, err := readSnapshotVersion(ctx, tx, request.Write.Identity.OwnerID, epoch, parent.SnapshotVersion)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	index := -1
	for i := range snapshot.Slots {
		if snapshot.Slots[i].SlotID == request.SlotID {
			index = i
			break
		}
	}
	if index < 0 {
		return contracts.UserSnapshot{}, ErrSnapshotNotFound
	}
	slot := &snapshot.Slots[index]
	switch request.Decision {
	case "reject":
		slot.State = contracts.StateRejected
	case "adopt":
		if slot.Tier == contracts.Tier3 || (slot.State != contracts.StateCandidate && slot.State != contracts.StateReview) {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		if slot.Tier == contracts.Tier2 && slot.EvidenceCount < 1 {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		slot.State = contracts.StateActive
	case "pin":
		if len(slot.Sources) == 0 {
			return contracts.UserSnapshot{}, ErrInvalidMutation
		}
		var pinnedSource contracts.SnapshotSource
		pinned := false
		for _, source := range slot.Sources {
			var forgotten bool
			var status, verification string
			var currentRevision int64
			err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status,
				verification_state, current_revision FROM memory_claims WHERE owner_id=$1 AND memory_id=$2 FOR UPDATE`,
				request.Write.Identity.OwnerID, source.MemoryID).Scan(&forgotten, &status, &verification, &currentRevision)
			if err != nil || forgotten || status == "forgotten" || status == "superseded" || currentRevision != source.ServerRevision {
				if err != nil { return contracts.UserSnapshot{}, err }
				return contracts.UserSnapshot{}, ErrInvalidMutation
			}
			if verification == string(contracts.VerifyUserVerified) && !pinned {
				pinned = true
				pinnedSource = source
			}
		}
		if !pinned { return contracts.UserSnapshot{}, ErrInvalidMutation }
		var nextRevision int64
		err = tx.QueryRowContext(ctx, `INSERT INTO memory_revisions(memory_id, owner_id, schema_version,
			operation, base_revision, prior_revision, device_id, client_mutation_id, payload_sha256,
			record_type, scope, subject, claim_status, verification_state, data_class, allowed_purposes,
			permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs, actor,
			source_device_id, source_type, source_id, imported, source_timezone, event_at, valid_from,
			valid_to, due_at, completed_at, recorded_at, supersedes_id, correction_reason)
			SELECT memory_id, owner_id, schema_version, 'correct', current_revision, current_revision,
			$3,$4,$5,'preference',scope,subject,claim_status,'user_verified',data_class,allowed_purposes,
			permitted_routes,tags,TRUE,content_type,content_body,content_json,artifact_refs,actor,source_device_id,
			source_type,source_id,imported,source_timezone,event_at,valid_from,valid_to,due_at,completed_at,
			$6,supersedes_id,correction_reason FROM memory_claims
			WHERE owner_id=$1 AND memory_id=$2 RETURNING server_revision`,
			request.Write.Identity.OwnerID, pinnedSource.MemoryID, request.Write.Identity.DeviceID,
			request.Write.CommandID, hash, time.Now().UTC()).Scan(&nextRevision)
		if err != nil {
			return contracts.UserSnapshot{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_claims SET current_revision=$3,
			record_type='preference', verification_state='user_verified', pinned=TRUE
			WHERE owner_id=$1 AND memory_id=$2`, request.Write.Identity.OwnerID, pinnedSource.MemoryID, nextRevision); err != nil {
			return contracts.UserSnapshot{}, err
		}
		updatedSources := make([]contracts.SnapshotSource, 0, len(slot.Sources))
		for _, source := range slot.Sources {
			if source.MemoryID == pinnedSource.MemoryID {
				source.ServerRevision = nextRevision
			}
			updatedSources = append(updatedSources, source)
		}
		slot.Sources = uniqueSources(updatedSources)
		slot.SensitivityClass = contracts.DataClassPublic
		for _, source := range slot.Sources {
			var dataClass contracts.DataClass
			if err := tx.QueryRowContext(ctx, `SELECT data_class FROM memory_revisions
				WHERE owner_id=$1 AND memory_id=$2 AND server_revision=$3`,
				request.Write.Identity.OwnerID, source.MemoryID, source.ServerRevision).Scan(&dataClass); err != nil {
				return contracts.UserSnapshot{}, err
			}
			if classRank(dataClass) > classRank(slot.SensitivityClass) {
				slot.SensitivityClass = dataClass
			}
		}
		slot.Kind = contracts.SlotPinnedRules
		slot.Tag = contracts.TagUserStated
		slot.State = contracts.StateActive
	}
	snapshot.CreatedAt = time.Now().UTC()
	snapshot.SnapshotVersion = parent.SnapshotVersion + 1
	snapshot.ParentVersion = parent.SnapshotVersion
	snapshot.CompiledByModel = "control"
	if err := insertSnapshotVersion(ctx, tx, snapshot, "control", request.Write.CommandID, hash, snapshot.CreatedAt); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := insertSnapshotSlots(ctx, tx, snapshot); err != nil {
		return contracts.UserSnapshot{}, err
	}
	snapshot = redactSnapshotSources(ctx, tx, snapshot)
	if err := tx.Commit(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	return snapshot, nil
}

func (s *SQLLedger) Rollback(ctx context.Context, request contracts.RollbackRequest) (contracts.UserSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	defer tx.Rollback()
	if err := validateWrite(request.Write); err != nil {
		return contracts.UserSnapshot{}, err
	}
	epoch, err := lockEpoch(ctx, tx, request.Write.ExpectedLedgerEpoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	hash := commandHash(request)
	replay, found, err := snapshotCommandReplay(ctx, tx, request.Write.Identity.OwnerID, epoch, request.Write.CommandID, hash)
	if err != nil || found {
		return replay, err
	}
	parent, err := latestSnapshot(ctx, tx, request.Write.Identity.OwnerID, epoch)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	if parent.SnapshotVersion != request.Write.ParentVersion {
		return contracts.UserSnapshot{}, ErrSnapshotVersionMismatch
	}
	if request.TargetVersion < 0 || request.TargetVersion >= parent.SnapshotVersion {
		return contracts.UserSnapshot{}, ErrInvalidMutation
	}
	snapshot, err := readSnapshotVersion(ctx, tx, request.Write.Identity.OwnerID, epoch, request.TargetVersion)
	if err != nil {
		return contracts.UserSnapshot{}, err
	}
	current, err := readSnapshotVersion(ctx, tx, request.Write.Identity.OwnerID, epoch, parent.SnapshotVersion)
	if err != nil { return contracts.UserSnapshot{}, err }
	rejected := make(map[string]bool)
	for _, slot := range current.Slots { if slot.State == contracts.StateRejected { rejected[slot.SlotID] = true } }
	now := time.Now().UTC()
	for i := range snapshot.Slots {
		if !isLiveAt(snapshot.Slots[i].ExpiresAt, now) {
			snapshot.Slots[i].State = contracts.StateExpired
			snapshot.Slots[i].ValueCode = ""
			snapshot.Slots[i].Sources = nil
			continue
		}
		for _, source := range snapshot.Slots[i].Sources {
			var forgotten bool
			var status string
			var currentRevision int64
			err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status,
				current_revision FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`,
				request.Write.Identity.OwnerID, source.MemoryID).Scan(&forgotten, &status, &currentRevision)
			if errors.Is(err, sql.ErrNoRows) || forgotten || status == "forgotten" {
				snapshot.Slots[i].State = contracts.StateExpired
				snapshot.Slots[i].ValueCode = ""
				snapshot.Slots[i].Sources = nil
				break
			}
			if err != nil {
				return contracts.UserSnapshot{}, err
			}
			if status == "superseded" || currentRevision > source.ServerRevision {
				snapshot.Slots[i].State = contracts.StateExpired
				snapshot.Slots[i].ValueCode = ""
				snapshot.Slots[i].Sources = nil
				break
			}
		}
	}
	for i := range snapshot.Slots {
		if rejected[snapshot.Slots[i].SlotID] { snapshot.Slots[i].State = contracts.StateRejected }
	}
	snapshot.BaseRevision = parent.BaseRevision
	snapshot.SnapshotVersion = parent.SnapshotVersion + 1
	snapshot.ParentVersion = parent.SnapshotVersion
	snapshot.CompiledByModel = "rollback"
	snapshot.CreatedAt = now
	if err := insertSnapshotVersion(ctx, tx, snapshot, "rollback", request.Write.CommandID, hash, now); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := insertSnapshotSlots(ctx, tx, snapshot); err != nil {
		return contracts.UserSnapshot{}, err
	}
	snapshot = redactSnapshotSources(ctx, tx, snapshot)
	if err := tx.Commit(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	return snapshot, nil
}

func lockEpoch(ctx context.Context, tx *sql.Tx, expected string) (string, error) {
	var epoch string
	if err := tx.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta
		WHERE singleton_id=1 FOR UPDATE`).Scan(&epoch); err != nil {
		return "", err
	}
	if expected != "" && expected != epoch {
		return "", &LedgerEpochMismatchError{Current: epoch}
	}
	return epoch, nil
}

func snapshotCommandReplay(ctx context.Context, tx *sql.Tx, owner, epoch, commandID, hash string) (contracts.UserSnapshot, bool, error) {
	var previousHash string
	var version int64
	err := tx.QueryRowContext(ctx, `SELECT command_sha256, snapshot_version FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2 AND command_id=$3`, owner, epoch, commandID).Scan(&previousHash, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.UserSnapshot{}, false, nil
	}
	if err != nil {
		return contracts.UserSnapshot{}, false, err
	}
	if previousHash != hash {
		return contracts.UserSnapshot{}, true, ErrIdempotencyMismatch
	}
	snapshot, err := readSnapshotVersion(ctx, tx, owner, epoch, version)
	if err == nil {
		snapshot = redactSnapshotSources(ctx, tx, snapshot)
	}
	return snapshot, true, err
}

func redactSnapshotSources(ctx context.Context, q snapshotQueryer, snapshot contracts.UserSnapshot) contracts.UserSnapshot {
	visible := snapshot.Slots[:0]
	for _, slot := range snapshot.Slots {
		valid := len(slot.Sources) > 0 && memoryScopeAllowed(ctx, slot.Scope)
		for _, source := range slot.Sources {
			var forgotten bool
			var status, scope string
			var revision int64
			err := q.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision, scope
				FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, snapshot.OwnerID, source.MemoryID).Scan(&forgotten, &status, &revision, &scope)
			if err != nil || forgotten || status == "forgotten" || status == "superseded" ||
				revision != source.ServerRevision || !memoryScopeAllowed(ctx, scope) {
				valid = false
				break
			}
		}
		if valid { visible = append(visible, slot) }
	}
	snapshot.Slots = visible
	return snapshot
}

func commitControlSnapshot(ctx context.Context, tx *sql.Tx, parent contracts.UserSnapshot,
	commandID, hash string) (contracts.UserSnapshot, error) {
	parent.SnapshotVersion++
	parent.ParentVersion = parent.SnapshotVersion - 1
	parent.CompiledByModel = "control"
	parent.CreatedAt = time.Now().UTC()
	if err := insertSnapshotVersion(ctx, tx, parent, "control", commandID, hash, parent.CreatedAt); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := insertSnapshotSlots(ctx, tx, parent); err != nil {
		return contracts.UserSnapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return contracts.UserSnapshot{}, err
	}
	return parent, nil
}

func (s *SQLLedger) ListDigests(ctx context.Context, query contracts.DigestQuery) (contracts.DigestList, error) {
	var epoch string
	if err := s.db.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id=1`).Scan(&epoch); err != nil {
		return contracts.DigestList{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT digest_id, ledger_epoch, from_version, to_version, changes
		FROM user_snapshot_digests WHERE owner_id=$1 AND ledger_epoch=$2 AND to_version>$3 ORDER BY to_version`,
		query.Identity.OwnerID, epoch, query.AfterVersion)
	if err != nil {
		return contracts.DigestList{}, err
	}
	defer rows.Close()
	result := contracts.DigestList{Digests: []contracts.SnapshotDigest{}}
	var digests []contracts.SnapshotDigest
	for rows.Next() {
		var digest contracts.SnapshotDigest
		var raw []byte
		if err := rows.Scan(&digest.DigestID, &digest.LedgerEpoch, &digest.FromVersion, &digest.ToVersion, &raw); err != nil {
			return result, err
		}
		if err := json.Unmarshal(raw, &digest.Changes); err != nil {
			return result, err
		}
		digests = append(digests, digest)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	if err := rows.Close(); err != nil {
		return result, err
	}
	for _, digest := range digests {
		filtered := digest.Changes[:0]
		for _, change := range digest.Changes {
			suppressed := false
			for _, memoryID := range change.SourceMemoryIDs {
				var forgotten bool
				var status string
				err := s.db.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status
					FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, query.Identity.OwnerID, memoryID).Scan(&forgotten, &status)
				if errors.Is(err, sql.ErrNoRows) || forgotten || status == "forgotten" || status == "superseded" {
					suppressed = true
					break
				}
				if err != nil {
					return result, err
				}
			}
			if !suppressed {
				filtered = append(filtered, change)
			}
		}
		digest.Changes = filtered
		result.Digests = append(result.Digests, digest)
	}
	return result, nil
}

func (s *SQLLedger) PublishSnapshotDigest(ctx context.Context, owner string) (*contracts.SnapshotDigest, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	epoch, err := lockEpoch(ctx, tx, "")
	if err != nil {
		return nil, err
	}
	var from, to int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(to_version),0) FROM user_snapshot_digests
		WHERE owner_id=$1 AND ledger_epoch=$2`, owner, epoch).Scan(&from); err != nil {
		return nil, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(snapshot_version),0) FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2`, owner, epoch).Scan(&to); err != nil {
		return nil, err
	}
	if to <= from {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	digest := &contracts.SnapshotDigest{
		DigestID: deterministicID("snap", owner, epoch, fmt.Sprint(from), fmt.Sprint(to)),
		LedgerEpoch: epoch, FromVersion: from, ToVersion: to, Changes: []contracts.SnapshotChange{},
	}
	versions := make([]contracts.UserSnapshot, 0, to-from+1)
	for version := from; version <= to; version++ {
		snapshot, err := readSnapshotVersion(ctx, tx, owner, epoch, version)
		if err != nil {
			return nil, err
		}
		versions = append(versions, snapshot)
	}
	previous := map[string]contracts.SnapshotSlot{}
	for _, slot := range versions[0].Slots {
		previous[slot.SlotID] = slot
	}
	for i := 1; i < len(versions); i++ {
		step := make([]contracts.SnapshotChange, 0)
		current := map[string]contracts.SnapshotSlot{}
		for _, slot := range versions[i].Slots {
			current[slot.SlotID] = slot
			old, exists := previous[slot.SlotID]
			change := "promoted"
			switch {
			case exists && old.ValueCode == slot.ValueCode && old.State == slot.State && old.Kind == slot.Kind:
				continue
			case slot.State == contracts.StateRejected:
				change = "rejected"
			case slot.Kind == contracts.SlotPinnedRules:
				change = "pinned"
			case exists:
				change = "modified"
			}
			ids := make([]string, 0, len(slot.Sources))
			for _, source := range slot.Sources {
				ids = append(ids, source.MemoryID)
			}
			sort.Strings(ids)
			changeValue := contracts.SnapshotChange{
				SlotID: slot.SlotID, Change: change, SourceMemoryIDs: uniqueStrings(ids),
			}
			step = append(step, changeValue)
		}
		for slotID := range previous {
			if _, exists := current[slotID]; !exists {
				ids := make([]string, 0, len(previous[slotID].Sources))
				for _, source := range previous[slotID].Sources {
					ids = append(ids, source.MemoryID)
				}
				sort.Strings(ids)
				step = append(step, contracts.SnapshotChange{
					SlotID: slotID, Change: "rolled_back", SourceMemoryIDs: uniqueStrings(ids),
				})
			}
		}
		sort.Slice(step, func(a, b int) bool { return step[a].SlotID < step[b].SlotID })
		for _, change := range step {
			valid := true
			for _, memoryID := range change.SourceMemoryIDs {
				var forgotten bool
				var status string
				err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status FROM memory_claims
					WHERE owner_id=$1 AND memory_id=$2`, owner, memoryID).Scan(&forgotten, &status)
				if err != nil || forgotten || status == "forgotten" || status == "superseded" {
					if err != nil && !errors.Is(err, sql.ErrNoRows) { return nil, err }
					valid = false
					break
				}
			}
			if valid { digest.Changes = append(digest.Changes, change) }
		}
		previous = current
	}
	raw, err := json.Marshal(digest.Changes)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_snapshot_digests(owner_id, ledger_epoch,
		digest_id, from_version, to_version, changes, created_at) VALUES($1,$2,$3,$4,$5,$6,$7)`,
		owner, epoch, digest.DigestID, from, to, raw, now); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO device_outbox_events(event_id, owner_id,
		target_device_id, origin_kind, source_label, related_memory_id, related_revision,
		related_task_id, payload, created_at) VALUES($1,$2,'','snapshot_diff','snapshot','',0,'',$3,$4)`,
		digest.DigestID, owner, mustJSON(digest), now); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return digest, nil
}

func (s *SQLLedger) RecordManifest(ctx context.Context, manifest contracts.TurnContextManifest) (contracts.TurnContextManifest, error) {
	if manifest.OwnerID == "" || manifest.DeviceID == "" || manifest.TurnID == "" ||
		manifest.RequestID == "" || manifest.ModelRoute == "" || manifest.Purpose == "" {
		return manifest, ErrSnapshotInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return manifest, err
	}
	defer tx.Rollback()
	epoch, err := lockEpoch(ctx, tx, manifest.LedgerEpoch)
	if err != nil {
		return manifest, err
	}
	var maxVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(snapshot_version),0) FROM user_snapshots
		WHERE owner_id=$1 AND ledger_epoch=$2`, manifest.OwnerID, epoch).Scan(&maxVersion); err != nil { return manifest, err }
	if manifest.SnapshotVersion < 0 || manifest.SnapshotVersion > maxVersion { return manifest, ErrSnapshotInvalid }
	for i := range manifest.Materials {
		material := &manifest.Materials[i]
		if material.Kind == "slot" {
			var state string
			var expires sql.NullTime
			err := tx.QueryRowContext(ctx, `SELECT state, expires_at FROM user_snapshot_slots
				WHERE owner_id=$1 AND ledger_epoch=$2 AND snapshot_version=$3 AND slot_id=$4`,
				manifest.OwnerID, epoch, manifest.SnapshotVersion, material.RefID).Scan(&state, &expires)
			if err != nil || state != string(contracts.StateActive) ||
				(expires.Valid && !expires.Time.After(time.Now().UTC())) {
				if err != nil && !errors.Is(err, sql.ErrNoRows) { return manifest, err }
				return manifest, ErrSnapshotInvalid
			}
			rows, err := tx.QueryContext(ctx, `SELECT memory_id, server_revision FROM user_snapshot_slot_sources
				WHERE owner_id=$1 AND ledger_epoch=$2 AND snapshot_version=$3 AND slot_id=$4
				ORDER BY memory_id, server_revision`,
				manifest.OwnerID, epoch, manifest.SnapshotVersion, material.RefID)
			if err != nil { return manifest, err }
			material.Sources = nil
			for rows.Next() {
				var source contracts.SnapshotSource
				if err := rows.Scan(&source.MemoryID, &source.ServerRevision); err != nil { rows.Close(); return manifest, err }
				material.Sources = append(material.Sources, source)
			}
			err = rows.Err()
			rows.Close()
			if err != nil { return manifest, err }
			material.Sources = uniqueSources(material.Sources)
			if len(material.Sources) == 0 { return manifest, ErrSnapshotInvalid }
		}
		for _, source := range material.Sources {
			var forgotten bool
			var status, dataClass string
			var purposes, routes []byte
			err := tx.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, data_class,
				allowed_purposes, permitted_routes FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`,
				manifest.OwnerID, source.MemoryID).Scan(&forgotten, &status, &dataClass, &purposes, &routes)
		if err != nil || forgotten || status == "forgotten" || status == "superseded" {
			if err != nil && !errors.Is(err, sql.ErrNoRows) { return manifest, err }
				return manifest, ErrSnapshotInvalid
			}
			var allowed, permitted []string
			if json.Unmarshal(purposes, &allowed) != nil || json.Unmarshal(routes, &permitted) != nil ||
				!contracts.PurposePermitted(manifest.Purpose, allowed) ||
				!contracts.RoutePermitsClaim(manifest.ModelRoute, permitted, contracts.DataClass(dataClass)) {
				return manifest, ErrSnapshotInvalid
			}
			var revExists bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revisions
				WHERE owner_id=$1 AND memory_id=$2 AND server_revision=$3)`,
				manifest.OwnerID, source.MemoryID, source.ServerRevision).Scan(&revExists); err != nil {
				return contracts.TurnContextManifest{}, err
			}
			if !revExists {
				return manifest, ErrSnapshotInvalid
			}
			var invalidated bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revisions WHERE owner_id=$1
				AND memory_id=$2 AND server_revision>$3 AND operation IN ('forget','correct','supersede','conflict_resolve'))`,
				manifest.OwnerID, source.MemoryID, source.ServerRevision).Scan(&invalidated); err != nil { return manifest, err }
			if invalidated { return manifest, ErrSnapshotInvalid }
		}
	}
	manifest.LedgerEpoch = epoch
	for _, lookup := range []struct{ column, value string }{
		{"turn_id", manifest.TurnID}, {"request_id", manifest.RequestID},
	} {
		var existing contracts.TurnContextManifest
		var raw []byte
		err := tx.QueryRowContext(ctx, `SELECT owner_id, ledger_epoch, turn_id, request_id, device_id,
			model_route, purpose, snapshot_version, loaded_aspects, recorded_at FROM turn_context_manifests
			WHERE owner_id=$1 AND ledger_epoch=$2 AND `+lookup.column+`=$3`,
			manifest.OwnerID, epoch, lookup.value).Scan(&existing.OwnerID, &existing.LedgerEpoch,
			&existing.TurnID, &existing.RequestID, &existing.DeviceID, &existing.ModelRoute,
			&existing.Purpose, &existing.SnapshotVersion, &raw, &existing.RecordedAt)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return manifest, err
		}
		if err := json.Unmarshal(raw, &existing.LoadedAspects); err != nil {
			return manifest, err
		}
		materialRows, err := tx.QueryContext(ctx, `SELECT material_id, kind, ref_id, sha256, scope, aspect, sources
			FROM turn_manifest_materials WHERE owner_id=$1 AND ledger_epoch=$2 AND turn_id=$3 ORDER BY ordinal`,
			existing.OwnerID, epoch, existing.TurnID)
		if err != nil { return manifest, err }
		existing.Materials = []contracts.TurnMaterial{}
		for materialRows.Next() {
			var material contracts.TurnMaterial
			var rawSources []byte
			if err := materialRows.Scan(&material.MaterialID, &material.Kind, &material.RefID,
				&material.SHA256, &material.Scope, &material.Aspect, &rawSources); err != nil {
				materialRows.Close()
				return manifest, err
			}
			if err := json.Unmarshal(rawSources, &material.Sources); err != nil {
				materialRows.Close()
				return manifest, err
			}
			existing.Materials = append(existing.Materials, material)
		}
		if err := materialRows.Err(); err != nil { materialRows.Close(); return manifest, err }
		materialRows.Close()
		if existing.TurnID != manifest.TurnID || existing.RequestID != manifest.RequestID {
			return manifest, ErrManifestConflict
		}
		if canonicalManifestHash(manifest, epoch) != canonicalManifestHash(existing, epoch) {
			return manifest, ErrManifestConflict
		}
		return existing, nil
	}
	rawAspects, err := json.Marshal(manifest.LoadedAspects)
	if err != nil {
		return manifest, err
	}
	now := time.Now().UTC()
	manifest.LedgerEpoch = epoch
	manifest.RecordedAt = now
	if _, err := tx.ExecContext(ctx, `INSERT INTO turn_context_manifests(owner_id, ledger_epoch,
		turn_id, request_id, device_id, model_route, purpose, snapshot_version, loaded_aspects, recorded_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, manifest.OwnerID, epoch, manifest.TurnID,
		manifest.RequestID, manifest.DeviceID, manifest.ModelRoute, manifest.Purpose,
		manifest.SnapshotVersion, rawAspects, now); err != nil {
		return manifest, err
	}
	for ordinal, material := range manifest.Materials {
		rawSources, err := json.Marshal(material.Sources)
		if err != nil {
			return manifest, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO turn_manifest_materials(owner_id, ledger_epoch,
			turn_id, ordinal, material_id, kind, ref_id, sha256, scope, aspect, sources)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, manifest.OwnerID, epoch, manifest.TurnID,
			ordinal, material.MaterialID, material.Kind, material.RefID, material.SHA256,
			material.Scope, material.Aspect, rawSources); err != nil {
			return manifest, err
		}
	}
	if err := tx.Commit(); err != nil {
		return manifest, err
	}
	return manifest, nil
}

func (s *SQLLedger) Trace(ctx context.Context, query contracts.TurnTraceQuery) (contracts.TurnContextTraceResponse, error) {
	if err := snapshotIdentity(query.Identity); err != nil {
		return contracts.TurnContextTraceResponse{}, err
	}
	epoch := query.LedgerEpoch
	if epoch == "" {
		if err := s.db.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta
			WHERE singleton_id=1`).Scan(&epoch); err != nil {
			return contracts.TurnContextTraceResponse{}, err
		}
	}
	var response contracts.TurnContextTraceResponse
	var rawAspects []byte
	err := s.db.QueryRowContext(ctx, `SELECT turn_id, request_id, ledger_epoch, model_route, purpose,
		snapshot_version, loaded_aspects FROM turn_context_manifests
		WHERE owner_id=$1 AND ledger_epoch=$2 AND turn_id=$3`,
		query.Identity.OwnerID, epoch, query.TurnID).Scan(&response.TurnID, &response.RequestID,
		&response.LedgerEpoch, &response.ModelRoute, &response.Purpose, &response.SnapshotVersion, &rawAspects)
	if errors.Is(err, sql.ErrNoRows) {
		return response, ErrSnapshotNotFound
	}
	if err != nil {
		return response, err
	}
	if err := json.Unmarshal(rawAspects, &response.LoadedAspects); err != nil {
		return response, err
	}
	response.SuppliedContext = []contracts.TraceMaterial{}
	response.BestEffortAttribution = []contracts.TurnAttribution{}
	rows, err := s.db.QueryContext(ctx, `SELECT material_id, kind, ref_id, sha256, scope, aspect, sources
		FROM turn_manifest_materials WHERE owner_id=$1 AND ledger_epoch=$2 AND turn_id=$3 ORDER BY ordinal`,
		query.Identity.OwnerID, epoch, query.TurnID)
	if err != nil {
		return response, err
	}
	defer rows.Close()
	var materials []contracts.TurnMaterial
	for rows.Next() {
		var material contracts.TurnMaterial
		var rawSources []byte
		if err := rows.Scan(&material.MaterialID, &material.Kind, &material.RefID,
			&material.SHA256, &material.Scope, &material.Aspect, &rawSources); err != nil {
			return response, err
		}
		if err := json.Unmarshal(rawSources, &material.Sources); err != nil {
			return response, err
		}
		materials = append(materials, material)
	}
	if err := rows.Err(); err != nil {
		return response, err
	}
	if err := rows.Close(); err != nil {
		return response, err
	}
	visible := make([]string, 0)
	for _, material := range materials {
		display := "supplied"
		for _, source := range material.Sources {
			var forgotten bool
			var status string
			var currentRevision int64
			err := s.db.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision
				FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`,
				query.Identity.OwnerID, source.MemoryID).Scan(&forgotten, &status, &currentRevision)
			if errors.Is(err, sql.ErrNoRows) || forgotten || status == "forgotten" {
				display = "[forgotten]"
				break
			}
			if err != nil {
				return response, err
			}
			if status == "superseded" || currentRevision > source.ServerRevision {
				display = "[superseded]"
				break
			}
		}
		var materialPointer *contracts.TurnMaterial
		if display == "supplied" {
			copy := material
			materialPointer = &copy
			visible = append(visible, material.MaterialID)
		}
		response.SuppliedContext = append(response.SuppliedContext, contracts.TraceMaterial{
			MaterialID: material.MaterialID, Kind: material.Kind, Display: display, Material: materialPointer,
		})
	}
	if query.Passage != "" && len(visible) > 0 {
		response.BestEffortAttribution = append(response.BestEffortAttribution, contracts.TurnAttribution{
			Passage: query.Passage, MaterialIDs: visible,
		})
	}
	return response, nil
}

var _ SnapshotStore = (*SQLLedger)(nil)
