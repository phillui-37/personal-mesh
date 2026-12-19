package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// SQLLedger implements SharedMemoryStore against PostgreSQL using standard database/sql
// and the schema defined in migrations/002_shared_memory_ledger.sql.
type SQLLedger struct {
	db              *sql.DB
	candidates      *MemoryCandidateStore
	routeResolver   RouteEnvelopeResolver
	daguReconciler  DaguReconciler
	maxActiveTagsFn func() int
	mu              sync.RWMutex
}

func (s *SQLLedger) ExportLedger(ctx context.Context, ownerID string) (contracts.LedgerBundle, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return contracts.LedgerBundle{}, ErrForbidden
	}
	if ownerID == "" {
		return contracts.LedgerBundle{}, fmt.Errorf("%w: owner_id is required", ErrInvalidMutation)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return contracts.LedgerBundle{}, fmt.Errorf("begin export snapshot: %w", err)
	}
	defer tx.Rollback()
	var epoch string
	if err := tx.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id = 1`).Scan(&epoch); err != nil {
		return contracts.LedgerBundle{}, fmt.Errorf("read ledger epoch: %w", err)
	}
	bundle := contracts.LedgerBundle{FormatVersion: 1, OwnerID: ownerID, LedgerEpoch: epoch,
		Claims: []contracts.SharedMemoryClaim{}, Revisions: []contracts.SharedMemoryRevision{},
		Tombstones: []contracts.MemoryTombstone{}, Receipts: []contracts.MemoryMutationReceipt{},
		Conflicts: []contracts.MemoryConflict{}, Artifacts: []contracts.ArtifactHashRef{}}
	rows, err := tx.QueryContext(ctx, `SELECT memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
		claim_status, verification_state, data_class, allowed_purposes, permitted_routes, tags, pinned, content_type, content_body,
		content_json, artifact_refs, actor, source_device_id, source_type, source_id, imported, source_sent_at, source_timezone,
		event_at, valid_from, valid_to, due_at, completed_at, recorded_at, supersedes_id, correction_reason, forgotten_at, search_tokens
		FROM memory_claims WHERE owner_id=$1 ORDER BY memory_id`, ownerID)
	if err != nil {
		return bundle, err
	}
	for rows.Next() {
		claim, scanErr := scanSharedClaimRow(rows)
		if scanErr != nil {
			rows.Close()
			return bundle, scanErr
		}
		bundle.Claims = append(bundle.Claims, claim)
		bundle.HeadRevision = max(bundle.HeadRevision, claim.CurrentRevision)
		bundle.Artifacts = append(bundle.Artifacts, claim.ArtifactRefs...)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return bundle, err
	}
	rows.Close()
	revisionRows, err := tx.QueryContext(ctx, `SELECT server_revision, memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
		device_id, client_mutation_id, payload_sha256, record_type, scope, subject, claim_status, verification_state, data_class,
		allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs, actor, source_device_id,
		source_type, source_id, imported, source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
		recorded_at, supersedes_id, correction_reason FROM memory_revisions WHERE owner_id=$1 ORDER BY server_revision,memory_id`, ownerID)
	if err != nil {
		return bundle, err
	}
	for revisionRows.Next() {
		revision, scanErr := scanSharedRevisionRow(revisionRows)
		if scanErr != nil {
			revisionRows.Close()
			return bundle, scanErr
		}
		bundle.Revisions = append(bundle.Revisions, revision)
		bundle.HeadRevision = max(bundle.HeadRevision, revision.ServerRevision)
		bundle.Artifacts = append(bundle.Artifacts, revision.ArtifactRefs...)
	}
	if err := revisionRows.Err(); err != nil {
		revisionRows.Close()
		return bundle, err
	}
	revisionRows.Close()
	tombRows, err := tx.QueryContext(ctx, `SELECT memory_id, owner_id, forget_revision, device_id, client_mutation_id, deleted_at FROM memory_tombstones WHERE owner_id=$1 ORDER BY memory_id`, ownerID)
	if err != nil {
		return bundle, err
	}
	for tombRows.Next() {
		var tomb contracts.MemoryTombstone
		if err := tombRows.Scan(&tomb.MemoryID, &tomb.OwnerID, &tomb.ForgetRevision, &tomb.DeviceID, &tomb.ClientMutationID, &tomb.DeletedAt); err != nil {
			tombRows.Close()
			return bundle, err
		}
		bundle.Tombstones = append(bundle.Tombstones, tomb)
		bundle.HeadRevision = max(bundle.HeadRevision, tomb.ForgetRevision)
	}
	if err := tombRows.Err(); err != nil {
		tombRows.Close()
		return bundle, err
	}
	tombRows.Close()
	conflictRows, err := tx.QueryContext(ctx, `SELECT conflict_id, memory_id, owner_id, base_revision, current_revision, device_id,
		client_mutation_id, payload_sha256, proposed_payload, status, resolved_revision, resolution_note, created_at, resolved_at
		FROM memory_conflicts WHERE owner_id=$1 ORDER BY conflict_id`, ownerID)
	if err != nil {
		return bundle, err
	}
	bundle.Conflicts = []contracts.MemoryConflict{}
	for conflictRows.Next() {
		var conflict contracts.MemoryConflict
		var proposed string
		var resolvedRevision sql.NullInt64
		var resolvedAt sql.NullTime
		if err := conflictRows.Scan(&conflict.ConflictID, &conflict.MemoryID, &conflict.OwnerID,
			&conflict.BaseRevision, &conflict.CurrentRevision, &conflict.DeviceID,
			&conflict.ClientMutationID, &conflict.PayloadSHA256, &proposed, &conflict.Status,
			&resolvedRevision, &conflict.ResolutionNote, &conflict.CreatedAt, &resolvedAt); err != nil {
			conflictRows.Close()
			return bundle, err
		}
		conflict.ProposedPayload = json.RawMessage(proposed)
		if resolvedRevision.Valid {
			value := resolvedRevision.Int64
			conflict.ResolvedRevision = &value
		}
		if resolvedAt.Valid {
			value := resolvedAt.Time
			conflict.ResolvedAt = &value
		}
		bundle.Conflicts = append(bundle.Conflicts, conflict)
	}
	if err := conflictRows.Err(); err != nil {
		conflictRows.Close()
		return bundle, err
	}
	if err := conflictRows.Close(); err != nil {
		return bundle, err
	}
	for _, revision := range bundle.Revisions {
		var receipt contracts.MemoryMutationReceipt
		err := tx.QueryRowContext(ctx, `SELECT device_id, client_mutation_id, outcome, memory_id, server_revision, conflict_id, payload_sha256, recorded_at
			FROM memory_mutation_receipts WHERE device_id=$1 AND client_mutation_id=$2 AND memory_id=$3`,
			revision.DeviceID, revision.ClientMutationID, revision.MemoryID).Scan(&receipt.DeviceID, &receipt.ClientMutationID, &receipt.Status, &receipt.MemoryID, &receipt.ServerRevision, &receipt.ConflictID, &receipt.PayloadSHA256, &receipt.RecordedAt)
		if err != nil {
			return bundle, fmt.Errorf("read mutation receipt: %w", err)
		}
		bundle.Receipts = append(bundle.Receipts, receipt)
	}
	for _, conflict := range bundle.Conflicts {
		found := false
		for _, receipt := range bundle.Receipts {
			if receipt.DeviceID == conflict.DeviceID && receipt.ClientMutationID == conflict.ClientMutationID {
				found = true
				break
			}
		}
		if found {
			continue
		}
		var receipt contracts.MemoryMutationReceipt
		err := tx.QueryRowContext(ctx, `SELECT device_id, client_mutation_id, outcome, memory_id, server_revision, conflict_id, payload_sha256, recorded_at
			FROM memory_mutation_receipts WHERE device_id=$1 AND client_mutation_id=$2 AND memory_id=$3`,
			conflict.DeviceID, conflict.ClientMutationID, conflict.MemoryID).Scan(&receipt.DeviceID, &receipt.ClientMutationID, &receipt.Status, &receipt.MemoryID, &receipt.ServerRevision, &receipt.ConflictID, &receipt.PayloadSHA256, &receipt.RecordedAt)
		if err != nil {
			return bundle, fmt.Errorf("read conflict receipt: %w", err)
		}
		bundle.Receipts = append(bundle.Receipts, receipt)
	}
	sort.Slice(bundle.Receipts, func(i, j int) bool {
		if bundle.Receipts[i].DeviceID == bundle.Receipts[j].DeviceID {
			return bundle.Receipts[i].ClientMutationID < bundle.Receipts[j].ClientMutationID
		}
		return bundle.Receipts[i].DeviceID < bundle.Receipts[j].DeviceID
	})
	sort.Slice(bundle.Artifacts, func(i, j int) bool {
		if bundle.Artifacts[i].URI == bundle.Artifacts[j].URI {
			return bundle.Artifacts[i].SHA256 < bundle.Artifacts[j].SHA256
		}
		return bundle.Artifacts[i].URI < bundle.Artifacts[j].URI
	})
	if err := tx.Commit(); err != nil {
		return contracts.LedgerBundle{}, fmt.Errorf("commit export snapshot: %w", err)
	}
	return bundle, nil
}

func (s *SQLLedger) VerifyRestore(ctx context.Context, bundle contracts.LedgerBundle, openArtifact ArtifactOpener) error {
	target, err := s.ExportLedger(ctx, bundle.OwnerID)
	if err != nil {
		return err
	}
	if err := verifyLedgerBundle(ctx, bundle, target, openArtifact); err != nil {
		return err
	}
	var lastValue int64
	var isCalled bool
	if err := s.db.QueryRowContext(ctx, `SELECT last_value, is_called FROM memory_revisions_server_revision_seq`).Scan(&lastValue, &isCalled); err != nil {
		return fmt.Errorf("read revision allocator: %w", err)
	}
	nextAlloc := lastValue
	if isCalled {
		nextAlloc++
	}
	if nextAlloc <= bundle.HeadRevision {
		return fmt.Errorf("revision allocator next value %d is not ahead of restored head %d", nextAlloc, bundle.HeadRevision)
	}
	return nil
}

func (s *SQLLedger) RotateLedgerEpoch(ctx context.Context, epoch string) error {
	if strings.TrimSpace(epoch) == "" {
		return fmt.Errorf("%w: epoch is required", ErrInvalidMutation)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE memory_ledger_meta SET ledger_epoch=$1 WHERE singleton_id=1`, epoch); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM device_sync_cursors`); err != nil {
		return err
	}
	return tx.Commit()
}

// NewSQLLedger wraps an initialized PostgreSQL *sql.DB connection pool.
func NewSQLLedger(db *sql.DB) (*SQLLedger, error) {
	if db == nil {
		return nil, errors.New("sql db is required")
	}
	return &SQLLedger{db: db, candidates: NewMemoryCandidateStore(db)}, nil
}

// SetMaxActiveTagsFn configures the live owner active-tag cap used by mutations and tag ops.
func (s *SQLLedger) SetMaxActiveTagsFn(fn func() int) {
	s.mu.Lock()
	s.maxActiveTagsFn = fn
	s.mu.Unlock()
}

func (s *SQLLedger) effectiveMaxActiveTags() int {
	s.mu.RLock()
	fn := s.maxActiveTagsFn
	s.mu.RUnlock()
	if fn != nil {
		if v := fn(); v > 0 {
			return v
		}
	}
	return DefaultMaxActiveMemoryTags
}

func (s *SQLLedger) MemoryCandidateStore() *MemoryCandidateStore { return s.candidates }

func (s *SQLLedger) ApplyMutation(ctx context.Context, rawReq contracts.MemoryMutationRequest) (contracts.MemoryMutationReceipt, error) {
	req, err := validateMutationRequest(rawReq)
	if err != nil {
		return contracts.MemoryMutationReceipt{}, err
	}
	payloadHash, err := hashMutationRequest(req)
	if err != nil {
		return contracts.MemoryMutationReceipt{}, err
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return contracts.MemoryMutationReceipt{}, fmt.Errorf("begin ledger tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Serialize revision allocation through commit so sync cursors cannot skip a late commit.
	var current string
	err = tx.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id = 1 FOR UPDATE`).Scan(&current)
	if err != nil {
		return contracts.MemoryMutationReceipt{}, fmt.Errorf("read ledger epoch: %w", err)
	}
	if req.ExpectedLedgerEpoch != "" && current != req.ExpectedLedgerEpoch {
		return contracts.MemoryMutationReceipt{}, &LedgerEpochMismatchError{Current: current}
	}
	// Check idempotency receipt after epoch fencing.
	var (
		prevHash       string
		prevOutcome    string
		prevMemoryID   string
		prevRev        int64
		prevConflictID string
		prevRecordedAt time.Time
	)
	err = tx.QueryRowContext(
		ctx,
		`SELECT payload_sha256, outcome, memory_id, server_revision, conflict_id, recorded_at
		 FROM memory_mutation_receipts
		 WHERE device_id = $1 AND client_mutation_id = $2
		 FOR UPDATE`,
		req.DeviceID, req.ClientMutationID,
	).Scan(&prevHash, &prevOutcome, &prevMemoryID, &prevRev, &prevConflictID, &prevRecordedAt)
	if err == nil {
		if prevHash != payloadHash {
			return contracts.MemoryMutationReceipt{}, ErrIdempotencyMismatch
		}
		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           prevOutcome,
			MemoryID:         prevMemoryID,
			ServerRevision:   prevRev,
			ConflictID:       prevConflictID,
			PayloadSHA256:    prevHash,
			Replayed:         true,
			RecordedAt:       prevRecordedAt,
		}
		if prevOutcome == "conflict" {
			return receipt, ErrEditConflict
		}
		return receipt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return contracts.MemoryMutationReceipt{}, fmt.Errorf("lookup mutation receipt: %w", err)
	}

	// 2. Reject mutations targeting explicitly forgotten/tombstoned memories.
	var tombID string
	err = tx.QueryRowContext(
		ctx,
		`SELECT memory_id FROM memory_tombstones WHERE memory_id = $1`,
		req.MemoryID,
	).Scan(&tombID)
	if err == nil {
		return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return contracts.MemoryMutationReceipt{}, fmt.Errorf("lookup tombstone: %w", err)
	}

	now := time.Now().UTC()

	switch req.Operation {
	case contracts.MutationCreate:
		var existingOwner string
		err = tx.QueryRowContext(
			ctx,
			`SELECT owner_id FROM memory_claims WHERE memory_id = $1 FOR UPDATE`,
			req.MemoryID,
		).Scan(&existingOwner)
		if err == nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: claim %q already exists", ErrInvalidMutation, req.MemoryID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("check existing claim: %w", err)
		}

		// Insert claim first (FK target for revisions), allocating server_revision via sequence-backed revision insert or temp 0 update.
		var revNum int64
		if err := s.insertClaimAndRevisionTx(ctx, tx, req, nil, payloadHash, now, &revNum); err != nil {
			return contracts.MemoryMutationReceipt{}, err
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
		if err := insertReceiptTx(ctx, tx, receipt); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "server_revision": revNum}),
			CreatedAt:       now,
		}); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := tx.Commit(); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("commit create tx: %w", err)
		}
		return receipt, nil

	case contracts.MutationSupersede, contracts.MutationCorrect:
		var (
			ownerID     string
			curRev      int64
			forgottenAt sql.NullTime
		)
		err = tx.QueryRowContext(
			ctx,
			`SELECT owner_id, current_revision, forgotten_at FROM memory_claims WHERE memory_id = $1 FOR UPDATE`,
			req.MemoryID,
		).Scan(&ownerID, &curRev, &forgottenAt)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && ownerID != req.OwnerID) {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("lock claim: %w", err)
		}
		if forgottenAt.Valid {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}

		if req.BaseRevision != curRev {
			conflictID := deterministicID("conf", req.DeviceID, req.ClientMutationID, req.MemoryID)
			proposedRaw, _ := json.Marshal(req)
			_, err := tx.ExecContext(
				ctx,
				`INSERT INTO memory_conflicts (
					conflict_id, memory_id, owner_id, base_revision, current_revision,
					device_id, client_mutation_id, payload_sha256, proposed_payload, status, created_at
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'open',$10)`,
				conflictID, req.MemoryID, req.OwnerID, req.BaseRevision, curRev,
				req.DeviceID, req.ClientMutationID, payloadHash, string(proposedRaw), now,
			)
			if err != nil {
				return contracts.MemoryMutationReceipt{}, fmt.Errorf("insert memory conflict: %w", err)
			}
			receipt := contracts.MemoryMutationReceipt{
				DeviceID:         req.DeviceID,
				ClientMutationID: req.ClientMutationID,
				Status:           "conflict",
				MemoryID:         req.MemoryID,
				ServerRevision:   curRev,
				ConflictID:       conflictID,
				PayloadSHA256:    payloadHash,
				Replayed:         false,
				RecordedAt:       now,
			}
			if err := insertReceiptTx(ctx, tx, receipt); err != nil {
				return contracts.MemoryMutationReceipt{}, err
			}
			if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
				EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "conflict"),
				OwnerID:         req.OwnerID,
				OriginKind:      contracts.OutboxOriginConflictAlert,
				SourceLabel:     "conflict_alert",
				RelatedMemoryID: req.MemoryID,
				RelatedRevision: curRev,
				Payload:         mustJSON(map[string]any{"conflict_id": conflictID, "base_revision": req.BaseRevision, "current_revision": curRev}),
				CreatedAt:       now,
			}); err != nil {
				return contracts.MemoryMutationReceipt{}, err
			}
			if err := tx.Commit(); err != nil {
				return contracts.MemoryMutationReceipt{}, fmt.Errorf("commit conflict tx: %w", err)
			}
			return receipt, ErrEditConflict
		}

		var revNum int64
		if err := s.updateClaimAndInsertRevisionTx(ctx, tx, req, curRev, payloadHash, now, &revNum); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE user_snapshot_slots SET state='expired'
			WHERE owner_id=$1 AND snapshot_version IN (SELECT snapshot_version FROM user_snapshots WHERE owner_id=$1)
			AND slot_id IN (SELECT slot_id FROM user_snapshot_slot_sources WHERE owner_id=$1 AND memory_id=$2 AND server_revision<=$3)`,
			req.OwnerID, req.MemoryID, curRev); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("invalidate snapshot sources: %w", err)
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
		if err := insertReceiptTx(ctx, tx, receipt); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "server_revision": revNum}),
			CreatedAt:       now,
		}); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := tx.Commit(); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("commit update tx: %w", err)
		}
		return receipt, nil

	case contracts.MutationConflictResolve:
		var (
			ownerID     string
			curRev      int64
			forgottenAt sql.NullTime
		)
		err = tx.QueryRowContext(
			ctx,
			`SELECT owner_id, current_revision, forgotten_at FROM memory_claims WHERE memory_id = $1 FOR UPDATE`,
			req.MemoryID,
		).Scan(&ownerID, &curRev, &forgottenAt)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && ownerID != req.OwnerID) {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("lock claim for resolve: %w", err)
		}
		if forgottenAt.Valid {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}

		var confStatus string
		err = tx.QueryRowContext(
			ctx,
			`SELECT status FROM memory_conflicts WHERE conflict_id = $1 AND memory_id = $2 AND owner_id = $3 FOR UPDATE`,
			req.TargetConflictID, req.MemoryID, req.OwnerID,
		).Scan(&confStatus)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && confStatus != "open") {
			return contracts.MemoryMutationReceipt{}, ErrConflictNotFound
		}
		if err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("lock conflict: %w", err)
		}
		if req.BaseRevision != curRev {
			return contracts.MemoryMutationReceipt{}, ErrEditConflict
		}

		var revNum int64
		if err := s.updateClaimAndInsertRevisionTx(ctx, tx, req, curRev, payloadHash, now, &revNum); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE user_snapshot_slots SET state='expired'
			WHERE owner_id=$1 AND slot_id IN (SELECT slot_id FROM user_snapshot_slot_sources WHERE owner_id=$1 AND memory_id=$2)`,
			req.OwnerID, req.MemoryID); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("invalidate snapshot sources: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE memory_conflicts SET status = 'resolved', resolved_revision = $1, resolution_note = $2, resolved_at = $3 WHERE conflict_id = $4`,
			revNum, req.ResolutionNote, now, req.TargetConflictID,
		); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("mark conflict resolved: %w", err)
		}
		receipt := contracts.MemoryMutationReceipt{
			DeviceID:         req.DeviceID,
			ClientMutationID: req.ClientMutationID,
			Status:           "committed",
			MemoryID:         req.MemoryID,
			ServerRevision:   revNum,
			ConflictID:       req.TargetConflictID,
			PayloadSHA256:    payloadHash,
			Replayed:         false,
			RecordedAt:       now,
		}
		if err := insertReceiptTx(ctx, tx, receipt); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "sync"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": req.Operation, "resolved_conflict_id": req.TargetConflictID, "server_revision": revNum}),
			CreatedAt:       now,
		}); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := tx.Commit(); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("commit conflict resolve tx: %w", err)
		}
		return receipt, nil

	case contracts.MutationForget:
		var (
			ownerID     string
			curRev      int64
			recordType  string
			scope       string
			verifyState string
			dataClass   string
			forgottenAt sql.NullTime
		)
		err = tx.QueryRowContext(
			ctx,
			`SELECT owner_id, current_revision, record_type, scope, verification_state, data_class, forgotten_at
			 FROM memory_claims WHERE memory_id = $1 FOR UPDATE`,
			req.MemoryID,
		).Scan(&ownerID, &curRev, &recordType, &scope, &verifyState, &dataClass, &forgottenAt)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && ownerID != req.OwnerID) {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("%w: memory %q", ErrNotFound, req.MemoryID)
		}
		if err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("lock claim for forget: %w", err)
		}
		if forgottenAt.Valid {
			return contracts.MemoryMutationReceipt{}, ErrMemoryForgotten
		}

		// Scrub historical revisions and open conflicts of protected content.
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE memory_revisions
			 SET subject = '', content_body = NULL, content_json = NULL, artifact_refs = '[]'::jsonb, tags = '[]'::jsonb, correction_reason = ''
			 WHERE memory_id = $1`,
			req.MemoryID,
		); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("scrub revisions: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE memory_conflicts
			 SET proposed_payload = '{}'::jsonb,
			     status = CASE WHEN status = 'open' THEN 'dismissed' ELSE status END,
			     resolution_note = CASE WHEN status = 'open' THEN 'forgotten' ELSE resolution_note END,
			     resolved_at = CASE WHEN status = 'open' THEN $1 ELSE resolved_at END
			 WHERE memory_id = $2`,
			now, req.MemoryID,
		); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("scrub conflicts: %w", err)
		}

		var revNum int64
		err = tx.QueryRowContext(
			ctx,
			`INSERT INTO memory_revisions (
				memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
				device_id, client_mutation_id, payload_sha256, record_type, scope, subject,
				claim_status, verification_state, data_class, content_type, actor, source_device_id, source_type, recorded_at
			) VALUES ($1,$2,$3,'forget',$4,$5,$6,$7,$8,$9,$10,'','forgotten',$11,$12,'application/x-tombstone',$13,$14,'forget_request',$15)
			RETURNING server_revision`,
			req.MemoryID, req.OwnerID, req.SchemaVersion, curRev, curRev,
			req.DeviceID, req.ClientMutationID, payloadHash, recordType, scope,
			verifyState, dataClass, req.Actor, req.DeviceID, now,
		).Scan(&revNum)
		if err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("insert forget revision: %w", err)
		}

		if _, err := tx.ExecContext(
			ctx,
			`UPDATE memory_claims
			 SET current_revision = $1, claim_status = 'forgotten', subject = '', content_body = NULL,
			     content_json = NULL, artifact_refs = '[]'::jsonb, tags = '[]'::jsonb, search_tokens = '',
			     correction_reason = '', pinned = FALSE, forgotten_at = $2
			 WHERE memory_id = $3`,
			revNum, now, req.MemoryID,
		); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("scrub claim: %w", err)
		}
		if err := clearClaimTagsTx(ctx, tx, req.MemoryID); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}

		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO memory_tombstones (memory_id, owner_id, forget_revision, device_id, client_mutation_id, deleted_at)
			 VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (memory_id) DO NOTHING`,
			req.MemoryID, req.OwnerID, revNum, req.DeviceID, req.ClientMutationID, now,
		); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("insert tombstone: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE user_snapshot_slots SET state='expired'
			WHERE owner_id=$1 AND slot_id IN (SELECT slot_id FROM user_snapshot_slot_sources WHERE owner_id=$1 AND memory_id=$2)`,
			req.OwnerID, req.MemoryID); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("invalidate forgotten snapshot sources: %w", err)
		}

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
		if err := insertReceiptTx(ctx, tx, receipt); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", req.DeviceID, req.ClientMutationID, "forget"),
			OwnerID:         req.OwnerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_sync",
			RelatedMemoryID: req.MemoryID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": "forget", "forget_revision": revNum}),
			CreatedAt:       now,
		}); err != nil {
			return contracts.MemoryMutationReceipt{}, err
		}
		if err := tx.Commit(); err != nil {
			return contracts.MemoryMutationReceipt{}, fmt.Errorf("commit forget tx: %w", err)
		}
		return receipt, nil
	}

	return contracts.MemoryMutationReceipt{}, ErrInvalidMutation
}

func (s *SQLLedger) insertClaimAndRevisionTx(
	ctx context.Context,
	tx *sql.Tx,
	req contracts.MemoryMutationRequest,
	prior *int64,
	payloadHash string,
	now time.Time,
	revOut *int64,
) error {
	purposesJSON := mustJSONOrEmptyArray(req.AllowedPurposes)
	routesJSON := mustJSONOrEmptyArray(req.PermittedRoutes)
	tagsJSON := mustJSONOrEmptyArray(req.Tags)
	artifactsJSON := mustJSONOrEmptyArray(req.ArtifactRefs)
	contentJSON := nullableJSONString(req.ContentJSON)
	contentBody := nullableString(req.ContentBody)
	searchTokens := FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, req.Tags)

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO memory_claims (
			memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
			claim_status, verification_state, data_class, allowed_purposes, permitted_routes, tags, pinned,
			content_type, content_body, content_json, artifact_refs,
			actor, source_device_id, source_type, source_id, imported,
			source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
			recorded_at, supersedes_id, correction_reason, search_tokens
		) VALUES ($1,$2,$3,$4,$5,$6,0,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33)`,
		req.MemoryID, req.OwnerID, req.SchemaVersion, string(req.RecordType), req.Scope, req.Subject,
		string(req.ClaimStatus), string(req.VerificationState), string(req.DataClass),
		purposesJSON, routesJSON, tagsJSON, req.Pinned,
		req.ContentType, contentBody, contentJSON, artifactsJSON,
		req.Actor, req.DeviceID, req.SourceType, req.SourceID, req.Imported,
		req.SourceSentAt, req.SourceTimezone, req.EventAt, req.ValidFrom, req.ValidTo, req.DueAt, req.CompletedAt,
		now, req.SupersedesID, req.CorrectionReason, searchTokens,
	); err != nil {
		return fmt.Errorf("insert memory_claim: %w", err)
	}

	if req.ClaimStatus == contracts.ClaimForgotten || req.ClaimStatus == contracts.ClaimSuperseded {
		if err := clearClaimTagsTx(ctx, tx, req.MemoryID); err != nil {
			return err
		}
		tagsJSON = "[]"
		searchTokens = FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, nil)
	} else {
		assignedBy := MemoryTagSourceOwner
		if isAutomatedInferenceSource(req.SourceType) || strings.HasPrefix(strings.ToLower(strings.TrimSpace(req.SourceType)), "self_evolve") {
			assignedBy = MemoryTagSourceDreaming
		}
		activeSlugs, sharedSlugs, serr := syncClaimTagsTx(ctx, tx, req.OwnerID, req.MemoryID, req.Tags, req.DataClass, req.PermittedRoutes, assignedBy, false, s.effectiveMaxActiveTags(), now)
		if serr != nil {
			return serr
		}
		tagsJSON = mustJSONOrEmptyArray(activeSlugs)
		searchTokens = FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, sharedSlugs)
	}

	var revNum int64
	if err := tx.QueryRowContext(
		ctx,
		`INSERT INTO memory_revisions (
			memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
			device_id, client_mutation_id, payload_sha256,
			record_type, scope, subject, claim_status, verification_state, data_class,
			allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs,
			actor, source_device_id, source_type, source_id, imported,
			source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
			recorded_at, supersedes_id, correction_reason
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38)
		RETURNING server_revision`,
		req.MemoryID, req.OwnerID, req.SchemaVersion, string(req.Operation), req.BaseRevision, prior,
		req.DeviceID, req.ClientMutationID, payloadHash,
		string(req.RecordType), req.Scope, req.Subject, string(req.ClaimStatus), string(req.VerificationState), string(req.DataClass),
		purposesJSON, routesJSON, tagsJSON, req.Pinned, req.ContentType, contentBody, contentJSON, artifactsJSON,
		req.Actor, req.DeviceID, req.SourceType, req.SourceID, req.Imported,
		req.SourceSentAt, req.SourceTimezone, req.EventAt, req.ValidFrom, req.ValidTo, req.DueAt, req.CompletedAt,
		now, req.SupersedesID, req.CorrectionReason,
	).Scan(&revNum); err != nil {
		return fmt.Errorf("insert memory_revision: %w", err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE memory_claims SET current_revision = $1, tags = $2, search_tokens = $3 WHERE memory_id = $4`,
		revNum, tagsJSON, searchTokens, req.MemoryID,
	); err != nil {
		return fmt.Errorf("update claim current_revision: %w", err)
	}
	*revOut = revNum
	return nil
}

func (s *SQLLedger) updateClaimAndInsertRevisionTx(
	ctx context.Context,
	tx *sql.Tx,
	req contracts.MemoryMutationRequest,
	prior int64,
	payloadHash string,
	now time.Time,
	revOut *int64,
) error {
	purposesJSON := mustJSONOrEmptyArray(req.AllowedPurposes)
	routesJSON := mustJSONOrEmptyArray(req.PermittedRoutes)
	artifactsJSON := mustJSONOrEmptyArray(req.ArtifactRefs)
	contentJSON := nullableJSONString(req.ContentJSON)
	contentBody := nullableString(req.ContentBody)

	var tagsJSON, searchTokens string
	if req.ClaimStatus == contracts.ClaimForgotten || req.ClaimStatus == contracts.ClaimSuperseded {
		if err := clearClaimTagsTx(ctx, tx, req.MemoryID); err != nil {
			return err
		}
		tagsJSON = "[]"
		searchTokens = FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, nil)
	} else {
		assignedBy := MemoryTagSourceOwner
		if isAutomatedInferenceSource(req.SourceType) || strings.HasPrefix(strings.ToLower(strings.TrimSpace(req.SourceType)), "self_evolve") {
			assignedBy = MemoryTagSourceDreaming
		}
		activeSlugs, sharedSlugs, serr := syncClaimTagsTx(ctx, tx, req.OwnerID, req.MemoryID, req.Tags, req.DataClass, req.PermittedRoutes, assignedBy, false, s.effectiveMaxActiveTags(), now)
		if serr != nil {
			return serr
		}
		tagsJSON = mustJSONOrEmptyArray(activeSlugs)
		searchTokens = FormatSearchTokens(req.Scope, req.Subject, req.ContentBody, sharedSlugs)
	}
	if req.Operation == contracts.MutationSupersede && strings.TrimSpace(req.SupersedesID) != "" && req.SupersedesID != req.MemoryID {
		var priorStatus string
		if qerr := tx.QueryRowContext(ctx, `SELECT claim_status FROM memory_claims WHERE memory_id = $1 AND owner_id = $2`, req.SupersedesID, req.OwnerID).Scan(&priorStatus); qerr == nil && contracts.ClaimStatus(priorStatus) == contracts.ClaimSuperseded {
			if err := clearClaimTagsTx(ctx, tx, req.SupersedesID); err != nil {
				return err
			}
			_, _ = tx.ExecContext(ctx, `UPDATE memory_claims SET tags = '[]' WHERE memory_id = $1 AND owner_id = $2`, req.SupersedesID, req.OwnerID)
		}
	}
	var revNum int64
	if err := tx.QueryRowContext(
		ctx,
		`INSERT INTO memory_revisions (
			memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
			device_id, client_mutation_id, payload_sha256,
			record_type, scope, subject, claim_status, verification_state, data_class,
			allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs,
			actor, source_device_id, source_type, source_id, imported,
			source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
			recorded_at, supersedes_id, correction_reason
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38)
		RETURNING server_revision`,
		req.MemoryID, req.OwnerID, req.SchemaVersion, string(req.Operation), req.BaseRevision, prior,
		req.DeviceID, req.ClientMutationID, payloadHash,
		string(req.RecordType), req.Scope, req.Subject, string(req.ClaimStatus), string(req.VerificationState), string(req.DataClass),
		purposesJSON, routesJSON, tagsJSON, req.Pinned, req.ContentType, contentBody, contentJSON, artifactsJSON,
		req.Actor, req.DeviceID, req.SourceType, req.SourceID, req.Imported,
		req.SourceSentAt, req.SourceTimezone, req.EventAt, req.ValidFrom, req.ValidTo, req.DueAt, req.CompletedAt,
		now, req.SupersedesID, req.CorrectionReason,
	).Scan(&revNum); err != nil {
		return fmt.Errorf("insert memory_revision: %w", err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE memory_claims SET
			schema_version = $1, record_type = $2, scope = $3, subject = $4, current_revision = $5,
			claim_status = $6, verification_state = $7, data_class = $8,
			allowed_purposes = $9, permitted_routes = $10, tags = $11, pinned = $12,
			content_type = $13, content_body = $14, content_json = $15, artifact_refs = $16,
			actor = $17, source_device_id = $18, source_type = $19, source_id = $20, imported = $21,
			source_sent_at = $22, source_timezone = $23, event_at = $24, valid_from = $25, valid_to = $26,
			due_at = $27, completed_at = $28, recorded_at = $29, supersedes_id = $30, correction_reason = $31,
			search_tokens = $32
		 WHERE memory_id = $33`,
		req.SchemaVersion, string(req.RecordType), req.Scope, req.Subject, revNum,
		string(req.ClaimStatus), string(req.VerificationState), string(req.DataClass),
		purposesJSON, routesJSON, tagsJSON, req.Pinned,
		req.ContentType, contentBody, contentJSON, artifactsJSON,
		req.Actor, req.DeviceID, req.SourceType, req.SourceID, req.Imported,
		req.SourceSentAt, req.SourceTimezone, req.EventAt, req.ValidFrom, req.ValidTo,
		req.DueAt, req.CompletedAt, now, req.SupersedesID, req.CorrectionReason, searchTokens, req.MemoryID,
	); err != nil {
		return fmt.Errorf("update memory_claim: %w", err)
	}
	*revOut = revNum
	return nil
}

func insertReceiptTx(ctx context.Context, tx *sql.Tx, receipt contracts.MemoryMutationReceipt) error {
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO memory_mutation_receipts (
			device_id, client_mutation_id, payload_sha256, outcome, memory_id, server_revision, conflict_id, recorded_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		receipt.DeviceID, receipt.ClientMutationID, receipt.PayloadSHA256, receipt.Status,
		receipt.MemoryID, receipt.ServerRevision, receipt.ConflictID, receipt.RecordedAt,
	)
	if err != nil {
		return fmt.Errorf("insert mutation receipt: %w", err)
	}
	return nil
}

func insertOutboxTx(ctx context.Context, tx *sql.Tx, ev contracts.DeviceOutboxEvent) error {
	payload := ev.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO device_outbox_events (
			event_id, owner_id, target_device_id, origin_kind, source_label,
			related_memory_id, related_revision, related_task_id, payload, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (event_id) DO NOTHING`,
		ev.EventID, ev.OwnerID, ev.TargetDeviceID, string(ev.OriginKind), ev.SourceLabel,
		ev.RelatedMemoryID, ev.RelatedRevision, ev.RelatedTaskID, string(payload), ev.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert device_outbox_event: %w", err)
	}
	return nil
}

func (s *SQLLedger) GetClaim(ctx context.Context, ownerID, memoryID string) (*contracts.SharedMemoryClaim, error) {
	const q = `
SELECT memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
       claim_status, verification_state, data_class, allowed_purposes, permitted_routes, tags, pinned,
       content_type, content_body, content_json, artifact_refs,
       actor, source_device_id, source_type, source_id, imported,
       source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
       recorded_at, supersedes_id, correction_reason, forgotten_at, search_tokens
FROM memory_claims
WHERE memory_id = $1 AND owner_id = $2`

	row := s.db.QueryRowContext(ctx, q, memoryID, ownerID)
	claim, err := scanSharedClaimRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get claim %q: %w", memoryID, err)
	}
	if !memoryScopeAllowed(ctx, claim.Scope) {
		return nil, ErrNotFound
	}
	return &claim, nil
}

func (s *SQLLedger) ListRevisions(ctx context.Context, ownerID, memoryID string) ([]contracts.SharedMemoryRevision, error) {
	const q = `
SELECT server_revision, memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
       device_id, client_mutation_id, payload_sha256,
       record_type, scope, subject, claim_status, verification_state, data_class,
       allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs,
       actor, source_device_id, source_type, source_id, imported,
       source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
       recorded_at, supersedes_id, correction_reason
FROM memory_revisions
WHERE owner_id = $1 AND memory_id = $2
ORDER BY server_revision ASC`

	rows, err := s.db.QueryContext(ctx, q, ownerID, memoryID)
	if err != nil {
		return nil, fmt.Errorf("list revisions: %w", err)
	}
	defer rows.Close()
	out := make([]contracts.SharedMemoryRevision, 0)
	for rows.Next() {
		rev, err := scanSharedRevisionRow(rows)
		if err != nil {
			return nil, err
		}
		if !memoryScopeAllowed(ctx, rev.Scope) {
			continue
		}
		out = append(out, rev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

const maxLedgerLimit = 1000

func (s *SQLLedger) SyncSince(ctx context.Context, ownerID, deviceID string, sinceRevision int64, limit int, advanceCursor bool) (contracts.MemorySyncResponse, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return contracts.MemorySyncResponse{}, ErrForbidden
	}
	if strings.TrimSpace(ownerID) == "" || strings.TrimSpace(deviceID) == "" {
		return contracts.MemorySyncResponse{}, fmt.Errorf("%w: owner_id and device_id are required", ErrInvalidMutation)
	}
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, maxLedgerLimit)
	var ledgerEpoch string
	err := s.db.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id = 1`).Scan(&ledgerEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		ledgerEpoch = ""
	} else if err != nil {
		return contracts.MemorySyncResponse{}, fmt.Errorf("read memory ledger epoch: %w", err)
	}
	var latestRev int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(server_revision), 0) FROM memory_revisions WHERE owner_id = $1`, ownerID).Scan(&latestRev); err != nil {
		return contracts.MemorySyncResponse{}, fmt.Errorf("read latest memory revision: %w", err)
	}

	const revQ = `
SELECT server_revision, memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
       device_id, client_mutation_id, payload_sha256,
       record_type, scope, subject, claim_status, verification_state, data_class,
       allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs,
       actor, source_device_id, source_type, source_id, imported,
       source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
       recorded_at, supersedes_id, correction_reason
FROM memory_revisions
WHERE owner_id = $1 AND server_revision > $2
ORDER BY server_revision ASC
LIMIT $3`

	rows, err := s.db.QueryContext(ctx, revQ, ownerID, sinceRevision, limit+1)
	if err != nil {
		return contracts.MemorySyncResponse{}, fmt.Errorf("sync revisions: %w", err)
	}
	defer rows.Close()

	revs := make([]contracts.SharedMemoryRevision, 0, min(limit, 128))
	hasMore := false
	cursor := sinceRevision
	for rows.Next() {
		if len(revs) >= limit {
			hasMore = true
			break
		}
		rev, err := scanSharedRevisionRow(rows)
		if err != nil {
			return contracts.MemorySyncResponse{}, err
		}
		revs = append(revs, rev)
		if rev.ServerRevision > cursor {
			cursor = rev.ServerRevision
		}
	}
	if err := rows.Err(); err != nil {
		return contracts.MemorySyncResponse{}, err
	}
	if err := rows.Close(); err != nil {
		return contracts.MemorySyncResponse{}, err
	}
	if sinceRevision > latestRev {
		cursor = latestRev
		revs = revs[:0]
		hasMore = false
	}

	tombRows, err := s.db.QueryContext(
		ctx,
		`SELECT memory_id, owner_id, forget_revision, device_id, client_mutation_id, deleted_at
		 FROM memory_tombstones
		 WHERE owner_id = $1 AND forget_revision > $2 AND forget_revision <= $3
		 ORDER BY forget_revision ASC`,
		ownerID, sinceRevision, cursor,
	)
	if err != nil {
		return contracts.MemorySyncResponse{}, fmt.Errorf("sync tombstones: %w", err)
	}
	defer tombRows.Close()

	tombstones := make([]contracts.MemoryTombstone, 0)
	for tombRows.Next() {
		var tb contracts.MemoryTombstone
		if err := tombRows.Scan(&tb.MemoryID, &tb.OwnerID, &tb.ForgetRevision, &tb.DeviceID, &tb.ClientMutationID, &tb.DeletedAt); err != nil {
			return contracts.MemorySyncResponse{}, fmt.Errorf("scan tombstone: %w", err)
		}
		tombstones = append(tombstones, tb)
	}
	if err := tombRows.Err(); err != nil {
		return contracts.MemorySyncResponse{}, err
	}
	if err := tombRows.Close(); err != nil {
		return contracts.MemorySyncResponse{}, err
	}

	if advanceCursor && cursor > sinceRevision && sinceRevision <= latestRev {
		if _, err := s.db.ExecContext(
			ctx,
			`INSERT INTO device_sync_cursors (device_id, owner_id, last_revision, updated_at)
			 VALUES ($1,$2,$3,NOW())
			 ON CONFLICT (device_id, owner_id) DO UPDATE
			 SET last_revision = GREATEST(device_sync_cursors.last_revision, EXCLUDED.last_revision), updated_at = NOW()`,
			deviceID, ownerID, cursor,
		); err != nil {
			return contracts.MemorySyncResponse{}, fmt.Errorf("advance sync cursor: %w", err)
		}
	}

	return contracts.MemorySyncResponse{
		OwnerID:        ownerID,
		DeviceID:       deviceID,
		SinceRevision:  sinceRevision,
		CursorRevision: cursor,
		LedgerEpoch:    ledgerEpoch,
		LatestRevision: latestRev,
		HasMore:        hasMore,
		Revisions:      revs,
		Tombstones:     tombstones,
	}, nil
}

func (s *SQLLedger) GetDeviceCursor(ctx context.Context, ownerID, deviceID string) (int64, error) {
	var rev int64
	err := s.db.QueryRowContext(
		ctx,
		`SELECT last_revision FROM device_sync_cursors WHERE device_id = $1 AND owner_id = $2`,
		deviceID, ownerID,
	).Scan(&rev)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get device cursor: %w", err)
	}
	return rev, nil
}

func (s *SQLLedger) ListConflicts(ctx context.Context, ownerID, status string) ([]contracts.MemoryConflict, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return nil, ErrForbidden
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" {
		rows, err = s.db.QueryContext(
			ctx,
			`SELECT conflict_id, memory_id, owner_id, base_revision, current_revision, device_id, client_mutation_id,
			        payload_sha256, proposed_payload, status, resolved_revision, resolution_note, created_at, resolved_at
			 FROM memory_conflicts WHERE owner_id = $1 AND status = $2 ORDER BY created_at ASC`,
			ownerID, status,
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			`SELECT conflict_id, memory_id, owner_id, base_revision, current_revision, device_id, client_mutation_id,
			        payload_sha256, proposed_payload, status, resolved_revision, resolution_note, created_at, resolved_at
			 FROM memory_conflicts WHERE owner_id = $1 ORDER BY created_at ASC`,
			ownerID,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list conflicts: %w", err)
	}
	defer rows.Close()
	out := make([]contracts.MemoryConflict, 0)
	for rows.Next() {
		var (
			c           contracts.MemoryConflict
			proposedRaw string
			resRev      sql.NullInt64
			resAt       sql.NullTime
		)
		if err := rows.Scan(
			&c.ConflictID, &c.MemoryID, &c.OwnerID, &c.BaseRevision, &c.CurrentRevision,
			&c.DeviceID, &c.ClientMutationID, &c.PayloadSHA256, &proposedRaw,
			&c.Status, &resRev, &c.ResolutionNote, &c.CreatedAt, &resAt,
		); err != nil {
			return nil, fmt.Errorf("scan conflict: %w", err)
		}
		c.ProposedPayload = json.RawMessage(proposedRaw)
		if resRev.Valid {
			v := resRev.Int64
			c.ResolvedRevision = &v
		}
		if resAt.Valid {
			ts := resAt.Time
			c.ResolvedAt = &ts
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *SQLLedger) Retrieve(ctx context.Context, req contracts.MemoryRetrieveRequest) (contracts.MemoryRetrieveResponse, error) {
	if strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.OwnerID) == "" ||
		strings.TrimSpace(req.Purpose) == "" || strings.TrimSpace(req.ModelRoute) == "" {
		return contracts.MemoryRetrieveResponse{}, fmt.Errorf("%w: request_id, owner_id, purpose, and model_route are required", ErrInvalidMutation)
	}
	maxItems := min(req.MaxItems, maxLedgerLimit)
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
	atTime := time.Now().UTC()
	if req.AtTime != nil {
		atTime = req.AtTime.UTC()
	}

	queryTokens := TokenizeBilingual(req.Keyword)
	reqTags := contracts.NormalizeMemoryTags(req.Tags)
	isLocalRoute := IsLocalModelRoute(req.ModelRoute)
	const maxEligibleCandidates = 500
	keywordLike := "%" + strings.TrimSpace(req.Keyword) + "%"

	// Execute tag authorization and claim retrieval inside a single read snapshot so concurrent
	// tag visibility or archive mutations cannot desynchronize the external-route tag projection.
	readTx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return contracts.MemoryRetrieveResponse{}, fmt.Errorf("begin retrieval snapshot: %w", err)
	}
	defer func() { _ = readTx.Rollback() }()

	var allowedSharedSlugs map[string]bool
	hasTagRegistryTable := false
	if !isLocalRoute {
		lrows, lerr := readTx.QueryContext(ctx, `SELECT slug FROM memory_tags WHERE owner_id = $1 AND archived_at IS NULL AND visibility = 'shared'`, req.OwnerID)
		if lerr != nil {
			if !isMissingTableErr(lerr) {
				return contracts.MemoryRetrieveResponse{}, fmt.Errorf("load authorized shared tags: %w", lerr)
			}
		} else {
			hasTagRegistryTable = true
			allowedSharedSlugs = map[string]bool{}
			for lrows.Next() {
				var sl string
				if serr := lrows.Scan(&sl); serr != nil {
					_ = lrows.Close()
					return contracts.MemoryRetrieveResponse{}, fmt.Errorf("scan authorized shared tag: %w", serr)
				}
				if sl = strings.ToLower(strings.TrimSpace(sl)); sl != "" {
					allowedSharedSlugs[sl] = true
				}
			}
			lrowsErr := lrows.Err()
			_ = lrows.Close()
			if lrowsErr != nil {
				return contracts.MemoryRetrieveResponse{}, fmt.Errorf("iterate authorized shared tags: %w", lrowsErr)
			}
		}
	}

	var query strings.Builder
	query.WriteString(`SELECT memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
		        claim_status, verification_state, data_class, allowed_purposes, permitted_routes, tags, pinned,
		        content_type, content_body, content_json, artifact_refs,
		        actor, source_device_id, source_type, source_id, imported,
		        source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
		        recorded_at, supersedes_id, correction_reason, forgotten_at, search_tokens
		 FROM memory_claims
		 WHERE owner_id = $1 AND forgotten_at IS NULL AND claim_status NOT IN ('forgotten', 'superseded')
		   AND ($2 = '' OR scope = $2)
		   AND ($3 = FALSE OR pinned = TRUE)
		   AND (valid_from IS NULL OR valid_from <= $4)
		   AND (valid_to IS NULL OR valid_to > $4)
		   AND ($5 = TRUE OR verification_state NOT IN ('unverified', 'inferred'))`)
	args := []any{req.OwnerID, req.Scope, req.PinnedOnly, atTime, includeUnverified}
	pushedTagSQL := false
	if len(reqTags) > 0 {
		// Verify memory_tags table exists before pushing relational M-M tag subquery.
		var probe int
		if perr := readTx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_tags WHERE owner_id = $1`, req.OwnerID).Scan(&probe); perr == nil {
			pushedTagSQL = true
			query.WriteString(` AND memory_id IN (SELECT mct.memory_id FROM memory_claim_tags mct JOIN memory_tags mt ON mt.tag_id = mct.tag_id WHERE mt.owner_id = $1 AND mt.archived_at IS NULL`)
			if !isLocalRoute {
				query.WriteString(` AND mt.visibility = 'shared'`)
			}
			query.WriteString(` AND mt.slug IN (`)
			for i, sl := range reqTags {
				if i > 0 {
					query.WriteString(`,`)
				}
				args = append(args, sl)
				query.WriteString(`$` + strconv.Itoa(len(args)))
			}
			args = append(args, len(reqTags))
			query.WriteString(`) GROUP BY mct.memory_id HAVING COUNT(DISTINCT mt.tag_id) = $` + strconv.Itoa(len(args)) + `)`)
		} else if !isMissingTableErr(perr) {
			return contracts.MemoryRetrieveResponse{}, fmt.Errorf("probe memory_tags: %w", perr)
		}
	}
	if strings.TrimSpace(req.Keyword) != "" {
		kwArg := len(args) + 1
		args = append(args, keywordLike)
		if isLocalRoute {
			query.WriteString(" AND (lower(scope || ' ' || coalesce(subject,'') || ' ' || coalesce(content_body,'') || ' ' || tags::text) LIKE lower($" + strconv.Itoa(kwArg) + ")")
		} else {
			// On external routes, never match raw tags JSON (may contain local_only slugs); match scope/subject/body and search_tokens (shared tags only).
			query.WriteString(" AND (lower(scope || ' ' || coalesce(subject,'') || ' ' || coalesce(content_body,'')) LIKE lower($" + strconv.Itoa(kwArg) + ")")
		}
		for _, token := range queryTokens {
			query.WriteString(" OR lower(' ' || coalesce(search_tokens,'') || ' ') LIKE lower($" + strconv.Itoa(len(args)+1) + ")")
			args = append(args, "% "+token+" %")
			fallbackArg := len(args) + 1
			if isLocalRoute {
				query.WriteString(" OR (coalesce(search_tokens,'') = '' AND lower(scope || ' ' || coalesce(subject,'') || ' ' || coalesce(content_body,'') || ' ' || tags::text) LIKE lower($" + strconv.Itoa(fallbackArg) + "))")
			} else {
				query.WriteString(" OR (coalesce(search_tokens,'') = '' AND lower(scope || ' ' || coalesce(subject,'') || ' ' || coalesce(content_body,'')) LIKE lower($" + strconv.Itoa(fallbackArg) + "))")
			}
			args = append(args, "%"+strings.ToLower(token)+"%")
		}
		query.WriteString(")")
	}
	if strings.TrimSpace(req.Keyword) != "" {
		query.WriteString(` ORDER BY pinned DESC, recorded_at DESC, current_revision DESC, memory_id ASC`)
	} else {
		query.WriteString(` ORDER BY pinned DESC,
		 CASE verification_state WHEN 'user_verified' THEN 3 WHEN 'observed' THEN 2 WHEN 'imported' THEN 2 WHEN 'inferred' THEN 1 ELSE 0 END DESC,
		 recorded_at DESC, current_revision DESC, memory_id ASC`)
	}
	rows, err := readTx.QueryContext(
		ctx,
		query.String(), args...,
	)
	if err != nil {
		return contracts.MemoryRetrieveResponse{}, fmt.Errorf("query claims for retrieval: %w", err)
	}

	typeFilter := make(map[contracts.ClaimRecordType]struct{}, len(req.RecordTypes))
	for _, rt := range req.RecordTypes {
		typeFilter[rt] = struct{}{}
	}

	candidates := make([]rankedMemoryClaim, 0, min(maxItems*12, maxEligibleCandidates))
	excluded := 0
	// Suppress policy exclusions on tag-filtered queries and external keyword probes to prevent
	// private-tag / restricted-claim existence oracles while keeping unfiltered stats intact.
	suppressPolicyExcluded := len(reqTags) > 0 || (strings.TrimSpace(req.Keyword) != "" && !isLocalRoute)

	for rows.Next() {
		if len(candidates) >= maxEligibleCandidates {
			break
		}
		c, err := scanSharedClaimRow(rows)
		if err != nil {
			_ = rows.Close()
			return contracts.MemoryRetrieveResponse{}, err
		}
		if !memoryScopeAllowed(ctx, c.Scope) {
			continue
		}
		if !isLocalRoute && hasTagRegistryTable {
			c.Tags = filterTagsAllowlist(c.Tags, allowedSharedSlugs)
		}
		if c.SearchTokens == "" {
			c.SearchTokens = FormatSearchTokens(c.Scope, c.Subject, c.ContentBody, c.Tags)
		}
		match := 0
		if len(queryTokens) > 0 {
			haystack := strings.ToLower(c.Scope + " " + c.Subject + " " + c.ContentBody + " " + strings.Join(c.Tags, " "))
			if strings.Contains(haystack, strings.ToLower(strings.TrimSpace(req.Keyword))) {
				match = 2
			} else {
				doc := make(map[string]struct{})
				for _, token := range strings.Fields(c.SearchTokens) {
					doc[token] = struct{}{}
				}
				for _, token := range queryTokens {
					if _, ok := doc[token]; ok {
						match = 1
						break
					}
				}
			}
			if match == 0 {
				continue
			}
		}
		if len(typeFilter) > 0 {
			if _, ok := typeFilter[c.RecordType]; !ok {
				continue
			}
		}
		if !pushedTagSQL && len(reqTags) > 0 && !contracts.ClaimHasAllTags(c.Tags, reqTags) {
			continue
		}
		if !contracts.PurposePermitted(req.Purpose, c.AllowedPurposes) ||
			!contracts.RoutePermitsClaim(req.ModelRoute, c.PermittedRoutes, c.DataClass) {
			if !suppressPolicyExcluded {
				excluded++
			}
			continue
		}
		candidates = append(candidates, rankedMemoryClaim{claim: c, match: match})
	}
	rowsErr := rows.Err()
	_ = rows.Close()
	_ = readTx.Rollback()
	if rowsErr != nil {
		return contracts.MemoryRetrieveResponse{}, rowsErr
	}
	rankEligibleMemoryClaims(candidates, queryTokens, req.SortMode, atTime, req.DecayHalfLifeDays, req.DecayFloor)
	items := make([]contracts.MemoryRetrieveItem, 0, maxItems)
	supplied := make([]contracts.SuppliedRevisionRef, 0, maxItems)
	usedChars := 0
	for _, candidate := range candidates {
		c := candidate.claim
		if len(items) >= maxItems {
			excluded++
			continue
		}
		itemLen := utf8.RuneCountInString(c.Subject) + utf8.RuneCountInString(c.ContentBody) +
			utf8.RuneCountInString(string(c.ContentJSON)) + 32
		if usedChars+itemLen > maxChars {
			excluded++
			continue
		}
		usedChars += itemLen
		items = append(items, retrieveItemFromClaim(c))
		supplied = append(supplied, contracts.SuppliedRevisionRef{
			MemoryID:       c.MemoryID,
			ServerRevision: c.CurrentRevision,
			DataClass:      c.DataClass,
		})
	}

	now := time.Now().UTC()
	auditID := deterministicID("aud", req.OwnerID, req.RequestID, now.Format(time.RFC3339Nano))
	qp := mustJSON(map[string]any{
		"scope":              req.Scope,
		"keyword":            req.Keyword,
		"pinned_only":        req.PinnedOnly,
		"include_unverified": includeUnverified,
		"max_items":          maxItems,
		"max_chars":          maxChars,
	})
	suppliedJSON := mustJSONOrEmptyArray(supplied)

	if _, err := s.db.ExecContext(
		ctx,
		`INSERT INTO memory_retrieval_audit (
			audit_id, request_id, owner_id, actor, device_id, purpose, model_route,
			query_params, supplied_revisions, excluded_count, recorded_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		auditID, req.RequestID, req.OwnerID, req.Actor, req.DeviceID, req.Purpose, req.ModelRoute,
		string(qp), suppliedJSON, excluded, now,
	); err != nil {
		return contracts.MemoryRetrieveResponse{}, fmt.Errorf("record retrieval audit: %w", err)
	}

	return contracts.MemoryRetrieveResponse{
		AuditID:           auditID,
		RequestID:         req.RequestID,
		ModelRoute:        req.ModelRoute,
		Items:             items,
		SuppliedRevisions: supplied,
		ExcludedCount:     excluded,
	}, nil
}

func (s *SQLLedger) ListRetrievalAudits(ctx context.Context, ownerID string, limit int) ([]contracts.MemoryRetrievalAudit, error) {
	if DomainFromContext(ctx) == contracts.DomainOps {
		return nil, ErrForbidden
	}
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, maxLedgerLimit)
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT audit_id, request_id, owner_id, actor, device_id, purpose, model_route,
		        query_params, supplied_revisions, excluded_count, recorded_at
		 FROM memory_retrieval_audit
		 WHERE ($1 = '' OR owner_id = $1)
		 ORDER BY recorded_at DESC
		 LIMIT $2`,
		ownerID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list retrieval audits: %w", err)
	}
	defer rows.Close()
	out := make([]contracts.MemoryRetrievalAudit, 0)
	for rows.Next() {
		var (
			a           contracts.MemoryRetrievalAudit
			qpRaw       string
			suppliedRaw string
		)
		if err := rows.Scan(
			&a.AuditID, &a.RequestID, &a.OwnerID, &a.Actor, &a.DeviceID, &a.Purpose, &a.ModelRoute,
			&qpRaw, &suppliedRaw, &a.ExcludedCount, &a.RecordedAt,
		); err != nil {
			return nil, fmt.Errorf("scan retrieval audit: %w", err)
		}
		a.QueryParams = json.RawMessage(qpRaw)
		if suppliedRaw != "" {
			_ = json.Unmarshal([]byte(suppliedRaw), &a.SuppliedRevisions)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *SQLLedger) EmitDeviceOutbox(ctx context.Context, ev contracts.DeviceOutboxEvent) (contracts.DeviceOutboxEvent, error) {
	if strings.TrimSpace(ev.EventID) == "" || strings.TrimSpace(ev.OwnerID) == "" || strings.TrimSpace(ev.SourceLabel) == "" {
		return contracts.DeviceOutboxEvent{}, fmt.Errorf("%w: event_id, owner_id, and source_label are required", ErrInvalidMutation)
	}
	payload := ev.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	var seq int64
	err := s.db.QueryRowContext(
		ctx,
		`INSERT INTO device_outbox_events (
			event_id, owner_id, target_device_id, origin_kind, source_label,
			related_memory_id, related_revision, related_task_id, payload, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (event_id) DO UPDATE SET event_id = EXCLUDED.event_id
		RETURNING event_seq`,
		ev.EventID, ev.OwnerID, ev.TargetDeviceID, string(ev.OriginKind), ev.SourceLabel,
		ev.RelatedMemoryID, ev.RelatedRevision, ev.RelatedTaskID, string(payload), ev.CreatedAt,
	).Scan(&seq)
	if err != nil {
		return contracts.DeviceOutboxEvent{}, fmt.Errorf("emit device outbox: %w", err)
	}
	ev.EventSeq = seq
	ev.Payload = payload
	return ev, nil
}

func (s *SQLLedger) PullDeviceOutbox(ctx context.Context, ownerID, deviceID string, sinceSeq int64, limit int, includeAcked bool) ([]contracts.DeviceOutboxEvent, error) {
	if strings.TrimSpace(ownerID) == "" || strings.TrimSpace(deviceID) == "" {
		return nil, fmt.Errorf("%w: owner_id and device_id are required", ErrInvalidMutation)
	}
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, maxLedgerLimit)
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT e.event_seq, e.event_id, e.owner_id, e.target_device_id, e.origin_kind, e.source_label,
		        e.related_memory_id, e.related_revision, e.related_task_id, e.payload, e.created_at,
		        (a.event_seq IS NOT NULL) AS acked
		 FROM device_outbox_events e
		 LEFT JOIN device_outbox_acks a ON a.event_seq = e.event_seq AND a.device_id = $2
		 WHERE e.owner_id = $1
		   AND e.event_seq > $3
		   AND (e.target_device_id = '' OR e.target_device_id = $2)
		   AND ($4 = TRUE OR a.event_seq IS NULL)
		 ORDER BY e.event_seq ASC
		 LIMIT $5`,
		ownerID, deviceID, sinceSeq, includeAcked, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("pull device outbox: %w", err)
	}
	defer rows.Close()
	out := make([]contracts.DeviceOutboxEvent, 0)
	for rows.Next() {
		var (
			ev         contracts.DeviceOutboxEvent
			originKind string
			payloadRaw string
		)
		if err := rows.Scan(
			&ev.EventSeq, &ev.EventID, &ev.OwnerID, &ev.TargetDeviceID, &originKind, &ev.SourceLabel,
			&ev.RelatedMemoryID, &ev.RelatedRevision, &ev.RelatedTaskID, &payloadRaw, &ev.CreatedAt, &ev.Acked,
		); err != nil {
			return nil, fmt.Errorf("scan device outbox: %w", err)
		}
		ev.OriginKind = contracts.DeviceOutboxOrigin(originKind)
		ev.Payload = json.RawMessage(payloadRaw)
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for i := range out {
		ev := &out[i]
		if ev.OriginKind == contracts.OutboxOriginSnapshotDiff {
			var digest contracts.SnapshotDigest
			if err := json.Unmarshal(ev.Payload, &digest); err != nil {
				return nil, err
			}
			changes := digest.Changes[:0]
			for _, change := range digest.Changes {
				visible := true
				for _, memoryID := range change.SourceMemoryIDs {
					var forgotten bool
					var status string
					var current int64
					err := s.db.QueryRowContext(ctx, `SELECT forgotten_at IS NOT NULL, claim_status, current_revision
						FROM memory_claims WHERE owner_id=$1 AND memory_id=$2`, ownerID, memoryID).
						Scan(&forgotten, &status, &current)
					if err != nil || forgotten || status == "forgotten" || status == "superseded" {
						if err != nil && !errors.Is(err, sql.ErrNoRows) {
							return nil, err
						}
						visible = false
						break
					}
				}
				if visible {
					changes = append(changes, change)
				}
			}
			digest.Changes = changes
			ev.Payload, err = json.Marshal(digest)
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func (s *SQLLedger) AckDeviceOutbox(ctx context.Context, ownerID, deviceID string, eventSeq int64) error {
	var foundOwner, targetDevice string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT owner_id, target_device_id FROM device_outbox_events WHERE event_seq = $1`,
		eventSeq,
	).Scan(&foundOwner, &targetDevice)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (foundOwner != ownerID || (targetDevice != "" && targetDevice != deviceID))) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lookup outbox event: %w", err)
	}
	if _, err := s.db.ExecContext(
		ctx,
		`INSERT INTO device_outbox_acks (device_id, event_seq, acked_at)
		 VALUES ($1,$2,NOW()) ON CONFLICT (device_id, event_seq) DO NOTHING`,
		deviceID, eventSeq,
	); err != nil {
		return fmt.Errorf("ack device outbox: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanSharedClaimRow(r rowScanner) (contracts.SharedMemoryClaim, error) {
	var (
		c            contracts.SharedMemoryClaim
		recType      string
		claimStatus  string
		verifyState  string
		dataClass    string
		purposesRaw  string
		routesRaw    string
		tagsRaw      string
		contentBody  sql.NullString
		contentJSON  sql.NullString
		artifactsRaw string
		sourceSent   sql.NullTime
		eventAt      sql.NullTime
		validFrom    sql.NullTime
		validTo      sql.NullTime
		dueAt        sql.NullTime
		completedAt  sql.NullTime
		forgottenAt  sql.NullTime
	)
	if err := r.Scan(
		&c.MemoryID, &c.OwnerID, &c.SchemaVersion, &recType, &c.Scope, &c.Subject, &c.CurrentRevision,
		&claimStatus, &verifyState, &dataClass, &purposesRaw, &routesRaw, &tagsRaw, &c.Pinned,
		&c.ContentType, &contentBody, &contentJSON, &artifactsRaw,
		&c.Actor, &c.SourceDeviceID, &c.SourceType, &c.SourceID, &c.Imported,
		&sourceSent, &c.SourceTimezone, &eventAt, &validFrom, &validTo, &dueAt, &completedAt,
		&c.RecordedAt, &c.SupersedesID, &c.CorrectionReason, &forgottenAt, &c.SearchTokens,
	); err != nil {
		return contracts.SharedMemoryClaim{}, err
	}
	c.RecordType = contracts.ClaimRecordType(recType)
	c.ClaimStatus = contracts.ClaimStatus(claimStatus)
	c.VerificationState = contracts.VerificationState(verifyState)
	c.DataClass = contracts.DataClass(dataClass)
	if purposesRaw != "" {
		_ = json.Unmarshal([]byte(purposesRaw), &c.AllowedPurposes)
	}
	if routesRaw != "" {
		_ = json.Unmarshal([]byte(routesRaw), &c.PermittedRoutes)
	}
	if tagsRaw != "" {
		_ = json.Unmarshal([]byte(tagsRaw), &c.Tags)
	}
	if contentBody.Valid {
		c.ContentBody = contentBody.String
	}
	if contentJSON.Valid && contentJSON.String != "" {
		c.ContentJSON = json.RawMessage(contentJSON.String)
	}
	if artifactsRaw != "" {
		_ = json.Unmarshal([]byte(artifactsRaw), &c.ArtifactRefs)
	}
	c.SourceSentAt = nullTimePtr(sourceSent)
	c.EventAt = nullTimePtr(eventAt)
	c.ValidFrom = nullTimePtr(validFrom)
	c.ValidTo = nullTimePtr(validTo)
	c.DueAt = nullTimePtr(dueAt)
	c.CompletedAt = nullTimePtr(completedAt)
	c.ForgottenAt = nullTimePtr(forgottenAt)
	return c, nil
}

func scanSharedRevisionRow(r rowScanner) (contracts.SharedMemoryRevision, error) {
	var (
		rev          contracts.SharedMemoryRevision
		op           string
		priorRev     sql.NullInt64
		recType      string
		claimStatus  string
		verifyState  string
		dataClass    string
		purposesRaw  string
		routesRaw    string
		tagsRaw      string
		contentBody  sql.NullString
		contentJSON  sql.NullString
		artifactsRaw string
		sourceSent   sql.NullTime
		eventAt      sql.NullTime
		validFrom    sql.NullTime
		validTo      sql.NullTime
		dueAt        sql.NullTime
		completedAt  sql.NullTime
	)
	if err := r.Scan(
		&rev.ServerRevision, &rev.MemoryID, &rev.OwnerID, &rev.SchemaVersion, &op, &rev.BaseRevision, &priorRev,
		&rev.DeviceID, &rev.ClientMutationID, &rev.PayloadSHA256,
		&recType, &rev.Scope, &rev.Subject, &claimStatus, &verifyState, &dataClass,
		&purposesRaw, &routesRaw, &tagsRaw, &rev.Pinned, &rev.ContentType, &contentBody, &contentJSON, &artifactsRaw,
		&rev.Actor, &rev.SourceDeviceID, &rev.SourceType, &rev.SourceID, &rev.Imported,
		&sourceSent, &rev.SourceTimezone, &eventAt, &validFrom, &validTo, &dueAt, &completedAt,
		&rev.RecordedAt, &rev.SupersedesID, &rev.CorrectionReason,
	); err != nil {
		return contracts.SharedMemoryRevision{}, err
	}
	rev.Operation = contracts.MutationOperation(op)
	if priorRev.Valid {
		v := priorRev.Int64
		rev.PriorRevision = &v
	}
	rev.RecordType = contracts.ClaimRecordType(recType)
	rev.ClaimStatus = contracts.ClaimStatus(claimStatus)
	rev.VerificationState = contracts.VerificationState(verifyState)
	rev.DataClass = contracts.DataClass(dataClass)
	if purposesRaw != "" {
		_ = json.Unmarshal([]byte(purposesRaw), &rev.AllowedPurposes)
	}
	if routesRaw != "" {
		_ = json.Unmarshal([]byte(routesRaw), &rev.PermittedRoutes)
	}
	if tagsRaw != "" {
		_ = json.Unmarshal([]byte(tagsRaw), &rev.Tags)
	}
	if contentBody.Valid {
		rev.ContentBody = contentBody.String
	}
	if contentJSON.Valid && contentJSON.String != "" {
		rev.ContentJSON = json.RawMessage(contentJSON.String)
	}
	if artifactsRaw != "" {
		_ = json.Unmarshal([]byte(artifactsRaw), &rev.ArtifactRefs)
	}
	rev.SourceSentAt = nullTimePtr(sourceSent)
	rev.EventAt = nullTimePtr(eventAt)
	rev.ValidFrom = nullTimePtr(validFrom)
	rev.ValidTo = nullTimePtr(validTo)
	rev.DueAt = nullTimePtr(dueAt)
	rev.CompletedAt = nullTimePtr(completedAt)
	return rev, nil
}

func nullTimePtr(nt sql.NullTime) *time.Time {
	if !nt.Valid {
		return nil
	}
	ts := nt.Time
	return &ts
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableJSONString(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

func mustJSONOrEmptyArray(v any) string {
	b, err := json.Marshal(v)
	if err != nil || string(b) == "null" {
		return "[]"
	}
	return string(b)
}
