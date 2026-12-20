package assistant

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func (s *SQLLedger) Submit(ctx context.Context, identity DeviceIdentity, offer contracts.HandoffOffer, now time.Time) (contracts.Handoff, bool, error) {
	if identity.OwnerID == "" || identity.DeviceID == "" || (identity.Role != "" && identity.Role != "user") {
		return contracts.Handoff{}, false, ErrForbidden
	}
	hash, err := CanonicalOfferHash(offer)
	if err != nil {
		return contracts.Handoff{}, false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil { return contracts.Handoff{}, false, err }
	defer tx.Rollback()
	var id, priorHash, rawOffer, state string
	err = tx.QueryRowContext(ctx, `SELECT handoff_id,request_hash,offer::text,state FROM handoffs
		WHERE owner_id=$1 AND device_id=$2 AND client_request_id=$3 FOR UPDATE`,
		identity.OwnerID, identity.DeviceID, offer.ClientRequestID).Scan(&id, &priorHash, &rawOffer, &state)
	if err == nil {
		if priorHash != hash { return contracts.Handoff{}, false, ErrIdempotencyMismatch }
		var previous contracts.HandoffOffer
		if err := json.Unmarshal([]byte(rawOffer), &previous); err != nil { return contracts.Handoff{}, false, err }
		result := contracts.Handoff{HandoffOffer: previous, HandoffID: id, OwnerID: identity.OwnerID,
			DeviceID: identity.DeviceID, DaguRunID: id, State: state}
		if err := tx.Commit(); err != nil { return contracts.Handoff{}, false, err }
		return result, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) { return contracts.Handoff{}, false, err }
	if !now.Before(offer.Deadline) { return contracts.Handoff{}, false, ErrDeadlineExpired }
	envelope, err := s.routeResolver.Resolve(offer.DaguDAG, "")
	if err != nil || !subset(offer.AllowedTools, envelope.AllowedTools) ||
		!subset(offer.AllowedDestinations, envelope.AllowedDestinations) { return contracts.Handoff{}, false, ErrForbidden }
	if err := validateSQLMemorySources(ctx, tx, identity.OwnerID, offer, envelope.WorkerRoute, now); err != nil {
		return contracts.Handoff{}, false, err
	}
	id, err = newResourceID("h_")
	if err != nil { return contracts.Handoff{}, false, err }
	offerJSON, err := json.Marshal(offer)
	if err != nil { return contracts.Handoff{}, false, err }
	err = tx.QueryRowContext(ctx, `INSERT INTO handoffs
		(handoff_id,owner_id,device_id,client_request_id,request_hash,offer,deadline,dagu_dag,dagu_run_id,worker_route,selected_worker_id,state,generation)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$1,$9,$10,'accepted',0)
		ON CONFLICT (owner_id,device_id,client_request_id) DO NOTHING RETURNING handoff_id`,
		id, identity.OwnerID, identity.DeviceID, offer.ClientRequestID, hash, string(offerJSON), offer.Deadline, offer.DaguDAG, envelope.WorkerRoute, envelope.WorkerID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `SELECT handoff_id,request_hash,offer::text,state FROM handoffs
			WHERE owner_id=$1 AND device_id=$2 AND client_request_id=$3 FOR UPDATE`,
			identity.OwnerID, identity.DeviceID, offer.ClientRequestID).Scan(&id, &priorHash, &rawOffer, &state)
		if err != nil { return contracts.Handoff{}, false, err }
		if priorHash != hash { return contracts.Handoff{}, false, ErrIdempotencyMismatch }
		var previous contracts.HandoffOffer
		if err := json.Unmarshal([]byte(rawOffer), &previous); err != nil { return contracts.Handoff{}, false, err }
		result := contracts.Handoff{HandoffOffer: previous, HandoffID: id, OwnerID: identity.OwnerID, DeviceID: identity.DeviceID, DaguRunID: id, State: state}
		if err := tx.Commit(); err != nil { return contracts.Handoff{}, false, err }
		return result, false, nil
	}
	if err != nil { return contracts.Handoff{}, false, err }
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, false, err }
	return contracts.Handoff{HandoffOffer: offer, HandoffID: id, OwnerID: identity.OwnerID, DeviceID: identity.DeviceID, DaguRunID: id, State: "accepted"}, true, nil
}

func validateSQLMemorySources(ctx context.Context, tx *sql.Tx, owner string, offer contracts.HandoffOffer, route string, now time.Time) error {
	for _, source := range offer.SuppliedMemoryRevisions {
		var claim contracts.SharedMemoryClaim
		var validFrom, validTo, forgotten sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT memory_id,owner_id,current_revision,claim_status,data_class,allowed_purposes,permitted_routes,valid_from,valid_to,forgotten_at
			FROM memory_claims WHERE owner_id=$1 AND memory_id=$2 FOR UPDATE`, owner, source.MemoryID).
			Scan(&claim.MemoryID, &claim.OwnerID, &claim.CurrentRevision, &claim.ClaimStatus, &claim.DataClass,
				newJSONTextScanner(&claim.AllowedPurposes), newJSONTextScanner(&claim.PermittedRoutes), &validFrom, &validTo, &forgotten)
		if errors.Is(err, sql.ErrNoRows) { return ErrMemoryRevisionStale }
		if err != nil { return err }
		claim.ValidFrom, claim.ValidTo, claim.ForgottenAt = nullTimePtr(validFrom), nullTimePtr(validTo), nullTimePtr(forgotten)
		if claim.CurrentRevision != source.ServerRevision || claim.ForgottenAt != nil ||
			claim.ClaimStatus == contracts.ClaimForgotten || claim.ClaimStatus == contracts.ClaimSuperseded { return ErrMemoryRevisionStale }
		var revisionOwner string
		var revision int64
		if err := tx.QueryRowContext(ctx, `SELECT owner_id,server_revision FROM memory_revisions WHERE owner_id=$1 AND memory_id=$2 AND server_revision=$3 FOR UPDATE`,
			owner, source.MemoryID, source.ServerRevision).Scan(&revisionOwner, &revision); err != nil || revisionOwner != owner || revision != source.ServerRevision {
			if err != nil && !errors.Is(err, sql.ErrNoRows) { return err }
			return ErrMemoryRevisionStale
		}
		if (claim.ValidFrom != nil && now.Before(*claim.ValidFrom)) || (claim.ValidTo != nil && !now.Before(*claim.ValidTo)) ||
			!contracts.PurposePermitted("handoff", claim.AllowedPurposes) ||
			!contracts.RoutePermitsClaim(route, claim.PermittedRoutes, claim.DataClass) { return ErrMemoryNotPermitted }
		var conflicts int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM memory_conflicts WHERE owner_id=$1 AND memory_id=$2 AND status='open'`, owner, source.MemoryID).Scan(&conflicts); err != nil { return err }
		if conflicts > 0 { return ErrMemoryRevisionStale }
	}
	return nil
}

type jsonTextScanner struct{ target any }
func newJSONTextScanner(target any) *jsonTextScanner { return &jsonTextScanner{target: target} }
func (s *jsonTextScanner) Scan(src any) error {
	switch value := src.(type) {
	case string: return json.Unmarshal([]byte(value), s.target)
	case []byte: return json.Unmarshal(value, s.target)
	case nil: return json.Unmarshal([]byte("[]"), s.target)
	default: return fmt.Errorf("unexpected JSON SQL value %T", src)
	}
}

func (s *SQLLedger) GetHandoff(ctx context.Context, identity DeviceIdentity, id string) (contracts.Handoff, error) {
	return s.getHandoff(ctx, nil, identity, id)
}

func (s *SQLLedger) HandoffRoute(ctx context.Context, identity DeviceIdentity, id string) (string, error) {
	var route string
	err := s.db.QueryRowContext(ctx, `SELECT worker_route FROM handoffs WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id).Scan(&route)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return route, err
}

func (s *SQLLedger) getHandoff(ctx context.Context, tx *sql.Tx, identity DeviceIdentity, id string) (contracts.Handoff, error) {
	query := `SELECT offer::text,owner_id,device_id,handoff_id,dagu_dag,dagu_run_id,worker_route,state,generation,claim,verification,verifier_device_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2`
	var row rowScanner
	if tx != nil { row = tx.QueryRowContext(ctx, query+" FOR UPDATE", identity.OwnerID, id) } else { row = s.db.QueryRowContext(ctx, query, identity.OwnerID, id) }
	var raw, owner, device, hid, dag, runID, route, state string
	var generation int64
	var claimRaw, verificationRaw, verifier sql.NullString
	if err := row.Scan(&raw, &owner, &device, &hid, &dag, &runID, &route, &state, &generation, &claimRaw, &verificationRaw, &verifier); err != nil {
		if errors.Is(err, sql.ErrNoRows) { return contracts.Handoff{}, ErrNotFound }; return contracts.Handoff{}, err
	}
	var offer contracts.HandoffOffer
	if err := json.Unmarshal([]byte(raw), &offer); err != nil { return contracts.Handoff{}, err }
	result := contracts.Handoff{HandoffOffer: offer, OwnerID: owner, DeviceID: device, HandoffID: hid, DaguRunID: runID, State: state}
	if claimRaw.Valid { var c contracts.WorkerClaim; if err := json.Unmarshal([]byte(claimRaw.String), &c); err != nil { return result, err }; result.Claim = &c }
	if verificationRaw.Valid { var v contracts.Verification; if err := json.Unmarshal([]byte(verificationRaw.String), &v); err != nil { return result, err }; result.Verification = &v }
	if verifier.Valid { result.VerifierDeviceID = &verifier.String }
	return result, nil
}

func (s *SQLLedger) ListHandoffs(ctx context.Context, identity DeviceIdentity) ([]contracts.Handoff, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT handoff_id FROM handoffs WHERE owner_id=$1 ORDER BY handoff_id`, identity.OwnerID)
	if err != nil { return nil, err }
	ids := []string{}
	for rows.Next() { var id string; if err := rows.Scan(&id); err != nil { rows.Close(); return nil, err }; ids = append(ids, id) }
	if err := rows.Err(); err != nil { rows.Close(); return nil, err }
	if err := rows.Close(); err != nil { return nil, err }
	out := make([]contracts.Handoff, 0, len(ids))
	for _, id := range ids { h, err := s.GetHandoff(ctx, identity, id); if err != nil { return nil, err }; out = append(out, h) }
	return out, nil
}

func (s *SQLLedger) BeginDispatch(ctx context.Context, identity DeviceIdentity, id string, now time.Time, detached func(string) bool) (DispatchTicket, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return DispatchTicket{}, err }; defer tx.Rollback()
	h, err := s.getHandoff(ctx, tx, identity, id); if err != nil { return DispatchTicket{}, err }
	var route string; var generation int64
	if err := tx.QueryRowContext(ctx, `SELECT worker_route,generation FROM handoffs WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&route, &generation); err != nil { return DispatchTicket{}, err }
	ticket := DispatchTicket{Handoff: h, Route: route, Generation: generation}
	if (h.State == "accepted" || h.State == "uncertain" || h.State == "dispatched") && !now.Before(h.Deadline) {
		_, err := s.expireHandoffTx(ctx, tx, h, now)
		return DispatchTicket{}, err
	}
	if h.State == "accepted" {
		// Check before consuming the one-time enqueue ticket. Later retries only look up the run.
		if detached != nil && detached(route) {
			return DispatchTicket{}, ErrWorkerUnavailable
		}
		if err := validateSQLMemorySources(ctx, tx, identity.OwnerID, h.HandoffOffer, route, now); err != nil { return DispatchTicket{}, err }
		generation++
		if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='uncertain',generation=$3 WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id, generation); err != nil { return DispatchTicket{}, err }
		if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state='uncertain' WHERE owner_id=$1 AND handoff_id=$2 AND state IN ('scheduled','deferred')`, identity.OwnerID, id); err != nil { return DispatchTicket{}, err }
		ticket.Handoff.State, ticket.Generation, ticket.MayPost = "uncertain", generation, true
	}
	if err := tx.Commit(); err != nil { return DispatchTicket{}, err }
	return ticket, nil
}

func (s *SQLLedger) SetDaguReconciler(reconciler DaguReconciler) { s.daguReconciler = reconciler }

func (s *SQLLedger) SetRouteResolver(r RouteEnvelopeResolver) { s.routeResolver = r }

func (s *SQLLedger) ResolveRoute(dag, worker string) (contracts.HandoffEnvelope, error) {
	return s.routeResolver.Resolve(dag, worker)
}

func (s *SQLLedger) reconcilerLookup(ctx context.Context, key RunKey) (RunObservation, error) {
	if s.daguReconciler == nil { return RunObservation{}, ErrInvalidTransition }
	return s.daguReconciler.Lookup(ctx, key)
}

func (s *SQLLedger) validateRoutineRoute(definition contracts.RoutineDefinition) error {
	envelope, err := s.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, "")
	if err != nil || !subset(definition.HandoffTemplate.AllowedTools, envelope.AllowedTools) ||
		!subset(definition.HandoffTemplate.AllowedDestinations, envelope.AllowedDestinations) { return ErrForbidden }
	if definition.WorkerUnavailablePolicy == "fallback" {
		fallback, err := s.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, *definition.PermittedFallback)
		if err != nil || fallback.DaguDAG != envelope.DaguDAG { return ErrForbidden }
	}
	return nil
}

func (s *SQLLedger) Observe(ctx context.Context, identity DeviceIdentity, ticket DispatchTicket, observation RunObservation, now time.Time) (contracts.Handoff, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Handoff{}, err }; defer tx.Rollback()
	h, err := s.getHandoff(ctx, tx, identity, ticket.Handoff.HandoffID); if err != nil { return contracts.Handoff{}, err }
	var generation int64; var dag, runID string
	if err := tx.QueryRowContext(ctx, `SELECT generation,dagu_dag,dagu_run_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, identity.OwnerID, h.HandoffID).Scan(&generation, &dag, &runID); err != nil { return contracts.Handoff{}, err }
	if generation != ticket.Generation || (ticket.Handoff.DaguDAG != "" && dag != ticket.Handoff.DaguDAG) || runID != ticket.Handoff.DaguRunID { return contracts.Handoff{}, ErrRunMismatch }
	if observation.Found && observation.Status == "" { return contracts.Handoff{}, ErrRunMismatch }
	if observation.Found && h.State == "uncertain" {
		h.State = "dispatched"
		if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='dispatched' WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, h.HandoffID); err != nil { return contracts.Handoff{}, err }
		if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state='dispatched' WHERE owner_id=$1 AND handoff_id=$2 AND state='uncertain'`, identity.OwnerID, h.HandoffID); err != nil { return contracts.Handoff{}, err }
	}
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil
}

func (s *SQLLedger) Claim(ctx context.Context, identity DeviceIdentity, id string, claim contracts.WorkerClaim, observation RunObservation, now time.Time) (contracts.Handoff, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Handoff{}, err }; defer tx.Rollback()
	h, err := s.getHandoff(ctx, tx, identity, id); if err != nil { return contracts.Handoff{}, err }
	var claimDevice sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT claim_device_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&claimDevice)
	if err != nil { return contracts.Handoff{}, err }
	if h.Claim != nil {
		if equalJSON(*h.Claim, claim) && claimDevice.Valid && claimDevice.String == identity.DeviceID && identity.Role == "worker" { if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil }
		if equalJSON(*h.Claim, claim) { return contracts.Handoff{}, ErrIdempotencyMismatch }
		return contracts.Handoff{}, ErrInvalidTransition
	}
	if h.State != "dispatched" && h.State != "uncertain" { return contracts.Handoff{}, ErrInvalidTransition }
	var selectedWorker string
	if err := tx.QueryRowContext(ctx, `SELECT selected_worker_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id).Scan(&selectedWorker); err != nil { return contracts.Handoff{}, err }
	if !observation.Found || !isDaguTerminal(observation.Status) || observation.WorkerID == "" ||
		observation.WorkerID != claim.WorkerID || observation.WorkerID != selectedWorker ||
		claim.DaguDAG != h.DaguDAG || claim.DaguRunID != h.DaguRunID ||
		(identity.Role != "worker" && identity.Role != "dispatcher") { return contracts.Handoff{}, ErrRunMismatch }
	if err := validateArtifactRefs(claim.OutputRefs); err != nil { return contracts.Handoff{}, err }
	if !now.Before(h.Deadline) { return s.expireHandoffTx(ctx, tx, h, now) }
	raw, err := json.Marshal(claim); if err != nil { return contracts.Handoff{}, err }
	if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='worker_claimed',claim=$3,claim_device_id=$4 WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id, string(raw), identity.DeviceID); err != nil { return contracts.Handoff{}, err }
	h.State, h.Claim = "worker_claimed", &claim
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil
}

func (s *SQLLedger) Verify(ctx context.Context, identity DeviceIdentity, id string, verification contracts.Verification, now time.Time) (contracts.Handoff, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Handoff{}, err }; defer tx.Rollback()
	h, err := s.getHandoff(ctx, tx, identity, id); if err != nil { return contracts.Handoff{}, err }
	if h.Verification != nil {
		if equalJSON(*h.Verification, verification) && h.VerifierDeviceID != nil && *h.VerifierDeviceID == identity.DeviceID {
			if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil
		}
		if equalJSON(*h.Verification, verification) { return contracts.Handoff{}, ErrIdempotencyMismatch }
		return contracts.Handoff{}, ErrInvalidTransition
	}
	var claimDevice sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT claim_device_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&claimDevice); err != nil { return contracts.Handoff{}, err }
	if identity.Role != "verifier" { return contracts.Handoff{}, ErrForbidden }
	if h.State != "worker_claimed" || claimDevice.Valid && claimDevice.String == identity.DeviceID || h.Claim == nil || h.Claim.WorkerID == identity.DeviceID { return contracts.Handoff{}, ErrInvalidTransition }
	if !now.Before(h.Deadline) { return s.expireHandoffTx(ctx, tx, h, now) }
	if err := validateVerification(h.AcceptanceChecks, verification); err != nil { return contracts.Handoff{}, err }
	raw, err := json.Marshal(verification); if err != nil { return contracts.Handoff{}, err }
	if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state=$3,verification=$4,verifier_device_id=$5 WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id, verification.Verdict, string(raw), identity.DeviceID); err != nil { return contracts.Handoff{}, err }
	h.State, h.Verification, h.VerifierDeviceID = verification.Verdict, &verification, &identity.DeviceID
	if err := appendSQLResult(ctx, tx, h.OwnerID, "handoff_result:"+id, contracts.OutboxOriginHandoffResult, "handoff", mustJSON(map[string]string{"handoff_id": id, "state": h.State}), now); err != nil { return contracts.Handoff{}, err }
	if err := updateOccurrenceResultTx(ctx, tx, h, now); err != nil { return contracts.Handoff{}, err }
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil
}

func (s *SQLLedger) expireHandoffTx(ctx context.Context, tx *sql.Tx, h contracts.Handoff, now time.Time) (contracts.Handoff, error) {
	result, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='expired' WHERE owner_id=$1 AND handoff_id=$2 AND state NOT IN ('verified','verification_failed','cancelled','expired')`, h.OwnerID, h.HandoffID)
	if err != nil { return contracts.Handoff{}, err }
	count, err := result.RowsAffected(); if err != nil { return contracts.Handoff{}, err }
	if count == 0 { return contracts.Handoff{}, ErrInvalidTransition }
	h.State = "expired"
	if err := appendSQLResult(ctx, tx, h.OwnerID, "handoff_result:"+h.HandoffID, contracts.OutboxOriginHandoffResult, "handoff", mustJSON(map[string]string{"handoff_id": h.HandoffID, "state": "expired"}), now); err != nil { return contracts.Handoff{}, err }
	if err := updateOccurrenceResultTx(ctx, tx, h, now); err != nil { return contracts.Handoff{}, err }
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }
	return h, ErrDeadlineExpired
}

func (s *SQLLedger) Cancel(ctx context.Context, identity DeviceIdentity, id string, now time.Time) (contracts.Handoff, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Handoff{}, err }; defer tx.Rollback()
	h, err := s.getHandoff(ctx, tx, identity, id); if err != nil { return contracts.Handoff{}, err }
	if h.State != "accepted" { return contracts.Handoff{}, ErrInvalidTransition }
	if !now.Before(h.Deadline) { return s.expireHandoffTx(ctx, tx, h, now) }
	if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='cancelled' WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id); err != nil { return contracts.Handoff{}, err }
	h.State = "cancelled"
	if err := updateOccurrenceResultTx(ctx, tx, h, now); err != nil { return contracts.Handoff{}, err }
	if err := tx.Commit(); err != nil { return contracts.Handoff{}, err }; return h, nil
}

func updateOccurrenceResultTx(ctx context.Context, tx *sql.Tx, h contracts.Handoff, now time.Time) error {
	var routineID string; var scheduled time.Time
	err := tx.QueryRowContext(ctx, `SELECT routine_id,scheduled_for FROM routine_occurrences WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, h.OwnerID, h.HandoffID).Scan(&routineID, &scheduled)
	if errors.Is(err, sql.ErrNoRows) {
		if h.DeviceID != "@routine" || h.PromiseID == "" { return nil }
		routineID = h.PromiseID
		err = tx.QueryRowContext(ctx, `SELECT scheduled_for FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND handoff_id=$3 FOR UPDATE`, h.OwnerID, routineID, h.HandoffID).Scan(&scheduled)
	}
	if errors.Is(err, sql.ErrNoRows) { return nil }; if err != nil { return err }
	state := map[string]string{"verified":"succeeded","verification_failed":"failed","expired":"expired","cancelled":"skipped"}[h.State]
	if state == "" { return nil }
	reason := ""
	if state == "skipped" { reason = "cancelled" }; if state == "expired" { reason = "deadline" }
		result, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state=$4,reason=$5 WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3 AND state NOT IN ('succeeded','failed','expired','skipped')`, h.OwnerID, routineID, scheduled, state, reason)
		if err != nil { return err }
		changed, err := result.RowsAffected()
		if err != nil { return err }
		if changed == 0 { return nil }
	occ, err := scanOccurrence(tx.QueryRowContext(ctx, `SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3`, h.OwnerID, routineID, scheduled))
	if err != nil { return err }
	return appendSQLResult(ctx, tx, h.OwnerID, routineEventID(routineID, scheduled), contracts.OutboxOriginRoutineResult, "routine", mustJSON(occ), now)
}

func appendSQLResult(ctx context.Context, tx *sql.Tx, owner, eventID string, origin contracts.DeviceOutboxOrigin, label string, payload []byte, now time.Time) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO device_outbox_events(event_id,owner_id,target_device_id,origin_kind,source_label,payload,created_at)
		VALUES($1,$2,'',$3,$4,$5,$6) ON CONFLICT(event_id) DO NOTHING`, eventID, owner, string(origin), label, string(payload), now.UTC())
	return err
}

func routineEventID(id string, scheduled time.Time) string { return "routine_result:" + id + ":" + scheduled.UTC().Format(time.RFC3339) }

func (s *SQLLedger) CreateRoutine(ctx context.Context, identity DeviceIdentity, definition contracts.RoutineDefinition, now time.Time) (contracts.Routine, error) {
	if err := ValidateRoutineDefinition(definition); err != nil { return contracts.Routine{}, err }
	if err := s.validateRoutineRoute(definition); err != nil { return contracts.Routine{}, err }
	id, err := newResourceID("r_"); if err != nil { return contracts.Routine{}, err }
	effective := nextUTCMidnightSecond(now)
	raw, err := json.Marshal(definition); if err != nil { return contracts.Routine{}, err }
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Routine{}, err }; defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO routine_heads(routine_id,owner_id,active_version,cursor_at) VALUES($1,$2,1,$3)`, id, identity.OwnerID, effective.Add(-time.Second)); err != nil { return contracts.Routine{}, err }
	if _, err := tx.ExecContext(ctx, `INSERT INTO routine_versions(owner_id,routine_id,version,effective_at,definition) VALUES($1,$2,$3,$4,$5)`, identity.OwnerID, id, 1, effective, string(raw)); err != nil { return contracts.Routine{}, err }
	if err := tx.Commit(); err != nil { return contracts.Routine{}, err }
	return contracts.Routine{RoutineDefinition: definition, OwnerID: identity.OwnerID, RoutineID: id, Version: 1, EffectiveAt: effective}, nil
}

func (s *SQLLedger) UpdateRoutine(ctx context.Context, identity DeviceIdentity, id string, expected int64, definition contracts.RoutineDefinition, now time.Time) (contracts.Routine, error) {
	if err := ValidateRoutineDefinition(definition); err != nil { return contracts.Routine{}, err }
	if err := s.validateRoutineRoute(definition); err != nil { return contracts.Routine{}, err }
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Routine{}, err }; defer tx.Rollback()
	var active int64
	if err := tx.QueryRowContext(ctx, `SELECT active_version FROM routine_heads WHERE owner_id=$1 AND routine_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&active); err != nil {
		if errors.Is(err, sql.ErrNoRows) { return contracts.Routine{}, ErrNotFound }; return contracts.Routine{}, err
	}
	if active != expected { return contracts.Routine{}, ErrVersionConflict }
	effective := nextUTCMidnightSecond(now)
	var same int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM routine_versions WHERE owner_id=$1 AND routine_id=$2 AND effective_at=$3`, identity.OwnerID, id, effective).Scan(&same); err != nil { return contracts.Routine{}, err }
	if same > 0 { return contracts.Routine{}, ErrVersionConflict }
	raw, err := json.Marshal(definition); if err != nil { return contracts.Routine{}, err }
	if _, err := tx.ExecContext(ctx, `INSERT INTO routine_versions(owner_id,routine_id,version,effective_at,definition) VALUES($1,$2,$3,$4,$5)`, identity.OwnerID, id, active+1, effective, string(raw)); err != nil { return contracts.Routine{}, err }
	if _, err := tx.ExecContext(ctx, `UPDATE routine_heads SET active_version=$3 WHERE owner_id=$1 AND routine_id=$2`, identity.OwnerID, id, active+1); err != nil { return contracts.Routine{}, err }
	if err := tx.Commit(); err != nil { return contracts.Routine{}, err }
	return contracts.Routine{RoutineDefinition: definition, OwnerID: identity.OwnerID, RoutineID: id, Version: active+1, EffectiveAt: effective}, nil
}

func (s *SQLLedger) GetRoutine(ctx context.Context, identity DeviceIdentity, id string) (contracts.Routine, error) {
	var out contracts.Routine; var raw string
	err := s.db.QueryRowContext(ctx, `SELECT v.definition::text,v.version,v.effective_at FROM routine_heads h JOIN routine_versions v
		ON v.owner_id=h.owner_id AND v.routine_id=h.routine_id AND v.version=h.active_version WHERE h.owner_id=$1 AND h.routine_id=$2`, identity.OwnerID, id).Scan(&raw, &out.Version, &out.EffectiveAt)
	if errors.Is(err, sql.ErrNoRows) { return contracts.Routine{}, ErrNotFound }; if err != nil { return out, err }
	if err := json.Unmarshal([]byte(raw), &out.RoutineDefinition); err != nil { return out, err }
	out.OwnerID, out.RoutineID = identity.OwnerID, id; return out, nil
}

func (s *SQLLedger) GetRoutineVersion(ctx context.Context, identity DeviceIdentity, id string, version int64) (contracts.Routine, error) {
	var out contracts.Routine
	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT definition::text,effective_at FROM routine_versions WHERE owner_id=$1 AND routine_id=$2 AND version=$3`, identity.OwnerID, id, version).Scan(&raw, &out.EffectiveAt)
	if errors.Is(err, sql.ErrNoRows) { return contracts.Routine{}, ErrNotFound }
	if err != nil { return out, err }
	if err := json.Unmarshal([]byte(raw), &out.RoutineDefinition); err != nil { return out, err }
	out.OwnerID, out.RoutineID, out.Version = identity.OwnerID, id, version
	return out, nil
}

func (s *SQLLedger) ListPendingOccurrences(ctx context.Context, identity DeviceIdentity, routineID string) ([]contracts.Occurrence, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id
		FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2
		AND (state IN ('scheduled','deferred','uncertain') OR (state='dispatched' AND reason='')) ORDER BY scheduled_for ASC`, identity.OwnerID, routineID)
	if err != nil { return nil, err }
	defer rows.Close()
	out := []contracts.Occurrence{}
	for rows.Next() {
		occurrence, err := scanOccurrence(rows)
		if err != nil { return nil, err }
		out = append(out, occurrence)
	}
	return out, rows.Err()
}

func (s *SQLLedger) recordRoutineOutcome(ctx context.Context, _ PrivilegeStore, h contracts.Handoff, outcome CapabilityOutcome) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil { return ErrPrivilegeStore }
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET reason=$3 WHERE owner_id=$1 AND handoff_id=$2
		AND state IN ('uncertain','dispatched') AND reason=''`, h.OwnerID, h.HandoffID, "dagu_"+string(outcome))
	if err != nil { return ErrPrivilegeStore }
	changed, err := result.RowsAffected()
	if err != nil { return ErrPrivilegeStore }
	if changed == 0 { return nil }
	if _, err := changeCapabilityTx(ctx, tx, "dagu", "routine:"+h.DaguDAG, recordOutcome(outcome)); err != nil { return err }
	if tx.Commit() != nil { return ErrPrivilegeStore }
	return nil
}

func (s *SQLLedger) ListRoutines(ctx context.Context, identity DeviceIdentity) ([]contracts.Routine, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT routine_id FROM routine_heads WHERE owner_id=$1 ORDER BY routine_id`, identity.OwnerID)
	if err != nil { return nil, err }
	ids := []string{}
	for rows.Next() { var id string; if err := rows.Scan(&id); err != nil { rows.Close(); return nil, err }; ids = append(ids, id) }
	if err := rows.Err(); err != nil { rows.Close(); return nil, err }
	if err := rows.Close(); err != nil { return nil, err }
	out := make([]contracts.Routine, 0, len(ids))
	for _, id := range ids { routine, err := s.GetRoutine(ctx, identity, id); if err != nil { return nil, err }; out = append(out, routine) }
	return out, nil
}

func (s *SQLLedger) Materialize(ctx context.Context, identity DeviceIdentity, id string, now time.Time) ([]contracts.Occurrence, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return nil, err }; defer tx.Rollback()
	var cursor time.Time
	if err := tx.QueryRowContext(ctx, `SELECT cursor_at FROM routine_heads WHERE owner_id=$1 AND routine_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&cursor); err != nil {
		if errors.Is(err, sql.ErrNoRows) { return nil, ErrNotFound }; return nil, err
	}
	now = now.UTC()
	start := cursor.UTC()
	if !start.Before(now) {
		return []contracts.Occurrence{}, nil
	}
	windowEnd := start.Add(31 * 24 * time.Hour)
	if windowEnd.After(now) {
		windowEnd = now
	}
	rows, err := tx.QueryContext(ctx, `SELECT version,effective_at,definition FROM routine_versions WHERE owner_id=$1 AND routine_id=$2 ORDER BY effective_at`, identity.OwnerID, id)
	if err != nil { return nil, err }
	type versionRow struct { version int64; effective time.Time; definition contracts.RoutineDefinition }
	versions := []versionRow{}
	for rows.Next() {
		var v versionRow; var raw string
		if err := rows.Scan(&v.version, &v.effective, &raw); err != nil { rows.Close(); return nil, err }
		if err := json.Unmarshal([]byte(raw), &v.definition); err != nil { rows.Close(); return nil, err }
		versions = append(versions, v)
	}
	if err := rows.Err(); err != nil { rows.Close(); return nil, err }; if err := rows.Close(); err != nil { return nil, err }
	type candidate struct { occurrence contracts.Occurrence; policy string }
	candidates := []candidate{}
	for i, v := range versions {
		windowStart := start; if v.effective.After(windowStart) { windowStart = v.effective.Add(-time.Second) }
		versionEnd := windowEnd; if i+1 < len(versions) && versions[i+1].effective.Before(versionEnd) { versionEnd = versions[i+1].effective }
		if !windowStart.Before(versionEnd) { continue }
		slots, err := DueSlots(v.definition, windowStart, versionEnd); if err != nil { return nil, err }
		for _, slot := range slots {
			if i+1 < len(versions) && !slot.Before(versions[i+1].effective) { continue }
			if !slot.After(cursor) { continue }
			occ := contracts.Occurrence{OwnerID: identity.OwnerID, RoutineID: id, Version: v.version, ScheduledFor: slot.UTC(),
				Deadline: slot.Add(time.Duration(v.definition.DeadlineSeconds)*time.Second).UTC(), State: "scheduled"}
			candidates = append(candidates, candidate{occ, v.definition.MissedRunPolicy})
		}
	}
	sort.Slice(candidates, func(i,j int) bool { return candidates[i].occurrence.ScheduledFor.Before(candidates[j].occurrence.ScheduledFor) })
	newestDueByVersion := map[int64]int{}
	for i := range candidates {
		slot := candidates[i].occurrence.ScheduledFor
		if !now.Before(slot.Add(time.Minute)) {
			newestDueByVersion[candidates[i].occurrence.Version] = i
		}
	}
	created := []contracts.Occurrence{}
	for i, c := range candidates {
		occ := c.occurrence
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3)`, identity.OwnerID, id, occ.ScheduledFor).Scan(&exists); err != nil { return nil, err }
		if exists { continue }
		if !now.Before(occ.ScheduledFor.Add(60*time.Second)) {
			switch c.policy { case "skip": occ.State, occ.Reason = "skipped", "missed"; case "run_once": if i != newestDueByVersion[occ.Version] { occ.State, occ.Reason = "skipped", "superseded_by_newest_due_slot" } }
		}
		if occ.State == "scheduled" && !now.Before(occ.Deadline) { occ.State, occ.Reason = "expired", "deadline" }
		var openOlder int
		if occ.State == "scheduled" {
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for<$3 AND state IN ('scheduled','deferred','uncertain','dispatched')`, identity.OwnerID, id, occ.ScheduledFor).Scan(&openOlder); err != nil { return nil, err }
				if openOlder > 0 {
				var overlap string
				for _, v := range versions { if v.version == occ.Version { overlap = v.definition.OverlapPolicy; break } }
					if overlap == "skip" { occ.State, occ.Reason = "skipped", "overlap" }
					if overlap == "cancel_previous" { occ.State, occ.Reason = "deferred", "overlap" }
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO routine_occurrences(owner_id,routine_id,scheduled_for,version,deadline,state,reason) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(owner_id,routine_id,scheduled_for) DO NOTHING`,
			occ.OwnerID, occ.RoutineID, occ.ScheduledFor, occ.Version, occ.Deadline, occ.State, occ.Reason); err != nil { return nil, err }
		if occ.State == "skipped" || occ.State == "expired" {
			if err := appendSQLResult(ctx, tx, occ.OwnerID, routineEventID(id, occ.ScheduledFor), contracts.OutboxOriginRoutineResult, "routine", mustJSON(occ), now); err != nil { return nil, err }
		}
		created = append(created, occ)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE routine_heads SET cursor_at=$3 WHERE owner_id=$1 AND routine_id=$2`, identity.OwnerID, id, windowEnd); err != nil { return nil, err }
	if err := tx.Commit(); err != nil { return nil, err }; return created, nil
}

func (s *SQLLedger) PrepareOccurrence(ctx context.Context, identity DeviceIdentity, id string, scheduled time.Time, primaryAvailable, fallbackAvailable bool, now time.Time) (contracts.Occurrence, error) {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return contracts.Occurrence{}, err }; defer tx.Rollback()
	var active int64
	if err := tx.QueryRowContext(ctx, `SELECT active_version FROM routine_heads WHERE owner_id=$1 AND routine_id=$2 FOR UPDATE`, identity.OwnerID, id).Scan(&active); err != nil {
		if errors.Is(err, sql.ErrNoRows) { return contracts.Occurrence{}, ErrNotFound }; return contracts.Occurrence{}, err
	}
	occ, err := scanOccurrence(tx.QueryRowContext(ctx, `SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3 FOR UPDATE`, identity.OwnerID, id, scheduled.UTC()))
	if err != nil { return occ, err }
	if occ.HandoffID != nil {
		if err := tx.Commit(); err != nil { return occ, err }
		return occ, nil
	}
	if occ.State != "scheduled" && occ.State != "deferred" {
		if err := tx.Commit(); err != nil { return occ, err }
		return occ, nil
	}
	var raw string
	if err := tx.QueryRowContext(ctx, `SELECT definition::text FROM routine_versions WHERE owner_id=$1 AND routine_id=$2 AND version=$3`, identity.OwnerID, id, occ.Version).Scan(&raw); err != nil { return occ, err }
	var definition contracts.RoutineDefinition
	if err := json.Unmarshal([]byte(raw), &definition); err != nil { return occ, err }
	nextState, nextReason := "scheduled", ""
	var openOlder int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for<$3 AND state IN ('scheduled','deferred','uncertain','dispatched','worker_claimed')`, identity.OwnerID, id, occ.ScheduledFor).Scan(&openOlder); err != nil {
		return occ, err
	}
	if openOlder > 0 {
		switch definition.OverlapPolicy {
		case "skip":
			nextState, nextReason = "skipped", "overlap"
		case "queue":
			nextState, nextReason = "deferred", "overlap"
		case "cancel_previous":
			rows, err := tx.QueryContext(ctx, `SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for<$3 AND state IN ('scheduled','deferred','uncertain','dispatched','worker_claimed') ORDER BY scheduled_for FOR UPDATE`, identity.OwnerID, id, occ.ScheduledFor)
			if err != nil { return occ, err }
			previous := []contracts.Occurrence{}
			for rows.Next() {
				prior, scanErr := scanOccurrence(rows)
				if scanErr != nil { rows.Close(); return occ, scanErr }
				previous = append(previous, prior)
			}
			if err := rows.Err(); err != nil { rows.Close(); return occ, err }
			if err := rows.Close(); err != nil { return occ, err }
			for _, prior := range previous {
				if prior.HandoffID != nil {
					var state, dag, runID string
					err := tx.QueryRowContext(ctx, `SELECT state,dagu_dag,dagu_run_id FROM handoffs WHERE owner_id=$1 AND handoff_id=$2 FOR UPDATE`, identity.OwnerID, *prior.HandoffID).Scan(&state, &dag, &runID)
					if err != nil && !errors.Is(err, sql.ErrNoRows) { return occ, err }
					if state == "uncertain" || state == "dispatched" || state == "worker_claimed" {
						observation, lookupErr := s.reconcilerLookup(ctx, RunKey{DAG: dag, RunID: runID})
						if lookupErr != nil || !observation.Found || !isDaguTerminal(observation.Status) {
							nextState, nextReason = "deferred", "external_run_pending"
							break
						}
					}
					if state == "accepted" {
						if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='cancelled' WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, *prior.HandoffID); err != nil { return occ, err }
					}
				}
				prior.State, prior.Reason = "skipped", "cancelled_previous"
				if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state='skipped',reason='cancelled_previous' WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3`, identity.OwnerID, id, prior.ScheduledFor); err != nil { return occ, err }
				if err := appendSQLResult(ctx, tx, prior.OwnerID, routineEventID(id, prior.ScheduledFor), contracts.OutboxOriginRoutineResult, "routine", mustJSON(prior), now); err != nil { return occ, err }
			}
		}
	}
	if nextState == "scheduled" && !now.Before(occ.Deadline) {
		nextState, nextReason = "expired", "deadline"
	} else if nextState == "scheduled" && !primaryAvailable {
		switch definition.WorkerUnavailablePolicy {
		case "fail": nextState, nextReason = "failed", "worker_unavailable"
		case "fallback": if !fallbackAvailable { nextState, nextReason = "deferred", "worker_unavailable" }
		default: nextState, nextReason = "deferred", "worker_unavailable"
		}
	}
	if nextState != "scheduled" {
		occ.State, occ.Reason = nextState, nextReason
		if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state=$4,reason=$5 WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3`, identity.OwnerID, id, scheduled.UTC(), nextState, nextReason); err != nil { return occ, err }
		if nextState == "skipped" || nextState == "failed" || nextState == "expired" {
			if err := appendSQLResult(ctx, tx, occ.OwnerID, routineEventID(id, occ.ScheduledFor), contracts.OutboxOriginRoutineResult, "routine", mustJSON(occ), now); err != nil { return occ, err }
		}
		if err := tx.Commit(); err != nil { return occ, err }; return occ, nil
	}
	policy, err := s.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, "")
	if err != nil { return occ, err }
	selectedRoute := policy.WorkerRoute
	if !primaryAvailable && definition.WorkerUnavailablePolicy == "fallback" {
		policy, err = s.routeResolver.Resolve(definition.HandoffTemplate.DaguDAG, *definition.PermittedFallback)
		if err != nil { return occ, err }; selectedRoute = policy.WorkerRoute
	}
	if !subset(definition.HandoffTemplate.AllowedTools, policy.AllowedTools) || !subset(definition.HandoffTemplate.AllowedDestinations, policy.AllowedDestinations) { return occ, ErrForbidden }
	slotKey := id + "\n" + occ.ScheduledFor.UTC().Format(time.RFC3339)
	sum := sha256.Sum256([]byte(slotKey)); digest := hex.EncodeToString(sum[:])
	offer := contracts.HandoffOffer{HandoffTemplate: definition.HandoffTemplate, ClientRequestID: digest, TaskID: digest, PromiseID: id, Deadline: occ.Deadline}
	hash, err := CanonicalOfferHash(offer); if err != nil { return occ, err }
	var handoffID string
	err = tx.QueryRowContext(ctx, `SELECT handoff_id FROM handoffs WHERE owner_id=$1 AND device_id='@routine' AND client_request_id=$2`, identity.OwnerID, digest).Scan(&handoffID)
	if errors.Is(err, sql.ErrNoRows) {
		handoffID, err = newResourceID("h_"); if err != nil { return occ, err }
		rawOffer, err := json.Marshal(offer); if err != nil { return occ, err }
		if _, err := tx.ExecContext(ctx, `INSERT INTO handoffs(handoff_id,owner_id,device_id,client_request_id,request_hash,offer,deadline,dagu_dag,dagu_run_id,worker_route,selected_worker_id,state,generation)
			VALUES($1,$2,'@routine',$3,$4,$5,$6,$7,$1,$8,$9,'accepted',0)`, handoffID, identity.OwnerID, digest, hash, string(rawOffer), occ.Deadline, offer.DaguDAG, selectedRoute, policy.WorkerID); err != nil { return occ, err }
	} else if err != nil { return occ, err }
	if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state='scheduled',reason='',handoff_id=$4 WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3`, identity.OwnerID, id, scheduled.UTC(), handoffID); err != nil { return occ, err }
	occ.HandoffID = &handoffID; occ.State = "scheduled"; occ.Reason = ""
	if err := tx.Commit(); err != nil { return occ, err }; return occ, nil
}

func scanOccurrence(row rowScanner) (contracts.Occurrence, error) {
	var occ contracts.Occurrence; var handoff sql.NullString
	err := row.Scan(&occ.OwnerID, &occ.RoutineID, &occ.Version, &occ.ScheduledFor, &occ.Deadline, &occ.State, &occ.Reason, &handoff)
	if errors.Is(err, sql.ErrNoRows) { return occ, ErrNotFound }; if err != nil { return occ, err }; if handoff.Valid { occ.HandoffID = &handoff.String }; return occ, nil
}

func (s *SQLLedger) Sweep(ctx context.Context, identity DeviceIdentity, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil); if err != nil { return err }; defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT handoff_id FROM handoffs WHERE owner_id=$1 AND deadline<=$2 AND state IN ('accepted','dispatched','uncertain','worker_claimed') ORDER BY handoff_id FOR UPDATE`, identity.OwnerID, now)
	if err != nil { return err }
	ids := []string{}
	for rows.Next() { var id string; if err := rows.Scan(&id); err != nil { rows.Close(); return err }; ids = append(ids, id) }
	if err := rows.Err(); err != nil { rows.Close(); return err }; if err := rows.Close(); err != nil { return err }
	for _, id := range ids {
		h, err := s.getHandoff(ctx, tx, identity, id); if err != nil { return err }
		h.State = "expired"
		if _, err := tx.ExecContext(ctx, `UPDATE handoffs SET state='expired' WHERE owner_id=$1 AND handoff_id=$2`, identity.OwnerID, id); err != nil { return err }
		if err := appendSQLResult(ctx, tx, h.OwnerID, "handoff_result:"+id, contracts.OutboxOriginHandoffResult, "handoff", mustJSON(map[string]string{"handoff_id": id, "state": "expired"}), now); err != nil { return err }
		if err := updateOccurrenceResultTx(ctx, tx, h, now); err != nil { return err }
	}
	rows, err = tx.QueryContext(ctx, `SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences
		WHERE owner_id=$1 AND handoff_id IS NULL AND state IN ('scheduled','deferred') AND deadline<=$2 ORDER BY scheduled_for FOR UPDATE`, identity.OwnerID, now)
	if err != nil { return err }
	occurrences := []contracts.Occurrence{}
	for rows.Next() { o, err := scanOccurrence(rows); if err != nil { rows.Close(); return err }; occurrences = append(occurrences, o) }
	if err := rows.Err(); err != nil { rows.Close(); return err }; if err := rows.Close(); err != nil { return err }
	for _, o := range occurrences {
		o.State, o.Reason = "expired", "deadline"
		if _, err := tx.ExecContext(ctx, `UPDATE routine_occurrences SET state='expired',reason='deadline' WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3`, o.OwnerID, o.RoutineID, o.ScheduledFor); err != nil { return err }
		if err := appendSQLResult(ctx, tx, o.OwnerID, routineEventID(o.RoutineID, o.ScheduledFor), contracts.OutboxOriginRoutineResult, "routine", mustJSON(o), now); err != nil { return err }
	}
	return tx.Commit()
}

var _ HandoffRoutineStore = (*SQLLedger)(nil)
