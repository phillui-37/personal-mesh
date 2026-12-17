package assistant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type MemoryCandidate struct {
	ID               string     `json:"id"`
	OwnerID          string     `json:"owner_id"`
	Scope            string     `json:"scope"`
	RecordType       string     `json:"record_type"`
	Subject          string     `json:"subject"`
	Statement        string     `json:"statement"`
	Rationale        string     `json:"rationale"`
	Durability       string     `json:"durability"`
	ValidTo          *time.Time `json:"valid_to,omitempty"`
	Tags             []string   `json:"tags,omitempty"`
	Status           string     `json:"status"`
	EvidenceCount    int        `json:"evidence_count"`
	NormalizedKey    string     `json:"normalized_key"`
	SourceSignalID   string     `json:"source_signal_id"`
	ApprovedMemoryID string     `json:"approved_memory_id"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	DecidedAt        *time.Time `json:"decided_at,omitempty"`
}

type MemoryCandidateStore struct {
	db         *sql.DB
	instanceID string
	mu         sync.Mutex
	rows       map[string]MemoryCandidate
}

func NewMemoryCandidateStore(db *sql.DB) *MemoryCandidateStore {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &MemoryCandidateStore{
		db:         db,
		instanceID: "mcinst-" + hex.EncodeToString(b[:]),
		rows:       make(map[string]MemoryCandidate),
	}
}

func memoryCandidateStoreFor(ledger SharedMemoryStore) *MemoryCandidateStore {
	if provider, ok := ledger.(interface{ MemoryCandidateStore() *MemoryCandidateStore }); ok {
		return provider.MemoryCandidateStore()
	}
	if provider, ok := ledger.(interface{ memoryCandidateStore() *MemoryCandidateStore }); ok {
		return provider.memoryCandidateStore()
	}
	return NewMemoryCandidateStore(nil)
}

func (s *MemoryCandidateStore) Stage(ctx context.Context, candidate MemoryCandidate) (bool, error) {
	if candidate.ID == "" || candidate.OwnerID == "" || candidate.NormalizedKey == "" {
		return false, errors.New("candidate id, owner, and normalized key are required")
	}
	now := time.Now().UTC()
	candidate.Status = "pending"
	candidate.EvidenceCount = 1
	candidate.CreatedAt, candidate.UpdatedAt = now, now
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return s.stageMemory(candidate), nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id, normalized_key, subject, statement, evidence_count FROM memory_candidates WHERE owner_id=$1 AND status='pending'`, candidate.OwnerID)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		var id, key, subject, statement string
		var evidence int
		if err := rows.Scan(&id, &key, &subject, &statement, &evidence); err != nil {
			rows.Close()
			return false, err
		}
		if key == candidate.NormalizedKey || tokenJaccard(candidateTokens(subject+" "+statement), candidateTokens(candidate.Subject+" "+candidate.Statement)) >= .80 {
			rows.Close()
			if _, err := tx.ExecContext(ctx, `UPDATE memory_candidates SET evidence_count=evidence_count+1, rationale=$1, updated_at=$2 WHERE id=$3 AND owner_id=$4 AND status='pending'`, candidate.Rationale, now, id, candidate.OwnerID); err != nil {
				return false, err
			}
			return false, tx.Commit()
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, err
	}
	rows.Close()
	tagsJSON := mustJSONOrEmptyArray(contracts.NormalizeMemoryTags(candidate.Tags))
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_candidates (id,owner_id,scope,record_type,subject,statement,rationale,durability,valid_to,status,evidence_count,normalized_key,source_signal_id,created_at,updated_at,tags) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'pending',1,$10,$11,$12,$12,$13)`,
		candidate.ID, candidate.OwnerID, candidate.Scope, candidate.RecordType, candidate.Subject, candidate.Statement, candidate.Rationale, candidate.Durability, candidate.ValidTo, candidate.NormalizedKey, candidate.SourceSignalID, now, tagsJSON)
	if err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *MemoryCandidateStore) stageMemory(candidate MemoryCandidate) bool {
	for id, existing := range s.rows {
		if existing.OwnerID == candidate.OwnerID && existing.Status == "pending" &&
			(existing.NormalizedKey == candidate.NormalizedKey || tokenJaccard(candidateTokens(existing.Subject+" "+existing.Statement), candidateTokens(candidate.Subject+" "+candidate.Statement)) >= .80) {
			existing.EvidenceCount++
			existing.Rationale = candidate.Rationale
			existing.UpdatedAt = candidate.UpdatedAt
			s.rows[id] = existing
			return false
		}
	}
	s.rows[candidate.ID] = candidate
	return true
}

func (s *MemoryCandidateStore) ListPending(ctx context.Context, ownerID string) ([]MemoryCandidate, error) {
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		out := []MemoryCandidate{}
		for _, row := range s.rows {
			if row.OwnerID == ownerID && row.Status == "pending" {
				out = append(out, row)
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
		return out, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,owner_id,scope,record_type,subject,statement,rationale,durability,valid_to,status,evidence_count,normalized_key,source_signal_id,approved_memory_id,created_at,updated_at,decided_at,tags FROM memory_candidates WHERE owner_id=$1 AND status='pending' ORDER BY updated_at DESC`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []MemoryCandidate{}
	for rows.Next() {
		c, err := scanMemoryCandidate(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// RecoverInterruptedCandidates reconciles any 'approving' candidate rows left behind by a crashed
// process instance against memory_mutation_receipts (resetting ONLY on sql.ErrNoRows) using
// compare-and-swap on the observed claim_instance_id. Must be called only at single-instance startup.
func (s *MemoryCandidateStore) RecoverInterruptedCandidates(ctx context.Context) (int, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT id, owner_id, claim_instance_id FROM memory_candidates WHERE status = 'approving' AND claim_instance_id <> $1`, s.instanceID)
	if err != nil {
		if isMissingTableErr(err) {
			return 0, nil
		}
		return 0, err
	}
	type staleRow struct{ id, owner, claimInstance string }
	var stale []staleRow
	for rows.Next() {
		var r staleRow
		if err := rows.Scan(&r.id, &r.owner, &r.claimInstance); err != nil {
			rows.Close()
			return 0, err
		}
		stale = append(stale, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	now := time.Now().UTC()
	recovered := 0
	for _, r := range stale {
		var exists int
		qerr := s.db.QueryRowContext(ctx,
			`SELECT 1 FROM memory_mutation_receipts WHERE device_id = 'assistant-core' AND client_mutation_id = $1 LIMIT 1`,
			"candidate-approve-"+r.id,
		).Scan(&exists)
		var res sql.Result
		switch {
		case qerr == nil:
			memID := deterministicID("memory", "candidate", r.id)
			res, err = s.db.ExecContext(ctx, `UPDATE memory_candidates SET status='approved', approved_memory_id=$1, decided_at=COALESCE(decided_at,$2), updated_at=$2, claim_instance_id='' WHERE id=$3 AND status='approving' AND claim_instance_id=$4`, memID, now, r.id, r.claimInstance)
		case errors.Is(qerr, sql.ErrNoRows):
			res, err = s.db.ExecContext(ctx, `UPDATE memory_candidates SET status='pending', updated_at=$1, claim_instance_id='' WHERE id=$2 AND status='approving' AND claim_instance_id=$3`, now, r.id, r.claimInstance)
		default:
			return recovered, fmt.Errorf("check candidate receipt for %s: %w", r.id, qerr)
		}
		if err != nil {
			return recovered, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			recovered++
		}
	}
	return recovered, nil
}

func (s *MemoryCandidateStore) Approve(ctx context.Context, ownerID, candidateID string, ledger SharedMemoryStore) (MemoryCandidate, error) {
	if s.db == nil {
		return s.approveMemory(ctx, ownerID, candidateID, ledger)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ledger == nil {
		return MemoryCandidate{}, errors.New("memory ledger is unavailable")
	}
	// Atomically claim 'pending' -> 'approving' before mutating the shared ledger.
	claimRes, err := s.db.ExecContext(ctx, `UPDATE memory_candidates SET status='approving', claim_instance_id=$1, updated_at=$2 WHERE id=$3 AND owner_id=$4 AND status='pending'`, s.instanceID, time.Now().UTC(), candidateID, ownerID)
	if err != nil {
		return MemoryCandidate{}, err
	}
	if n, _ := claimRes.RowsAffected(); n != 1 {
		return MemoryCandidate{}, errors.New("candidate is no longer pending")
	}
	cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelCleanup()

	c, err := scanMemoryCandidate(s.db.QueryRowContext(ctx, `SELECT id,owner_id,scope,record_type,subject,statement,rationale,durability,valid_to,status,evidence_count,normalized_key,source_signal_id,approved_memory_id,created_at,updated_at,decided_at,tags FROM memory_candidates WHERE id=$1 AND owner_id=$2`, candidateID, ownerID))
	if err != nil {
		_, _ = s.db.ExecContext(cleanupCtx, `UPDATE memory_candidates SET status='pending', claim_instance_id='' WHERE id=$1 AND owner_id=$2 AND status='approving' AND claim_instance_id=$3`, candidateID, ownerID, s.instanceID)
		return MemoryCandidate{}, err
	}
	memoryID := deterministicID("memory", "candidate", c.ID)
	clientMutID := "candidate-approve-" + c.ID
	// Preserve legacy ClientMutationID ("candidate-approve-" + c.ID) for pre-upgrade idempotency.
	_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           ownerID,
		DeviceID:          "assistant-core",
		ClientMutationID:  clientMutID,
		Actor:             "owner:cockpit",
		Operation:         contracts.MutationCreate,
		MemoryID:          memoryID,
		RecordType:        contracts.ClaimRecordType(c.RecordType),
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Scope:             c.Scope,
		Subject:           c.Subject,
		Tags:              contracts.NormalizeMemoryTags(c.Tags),
		ContentBody:       c.Statement,
		SourceType:        "lane1_candidate_approved",
		SourceID:          c.SourceSignalID,
		ValidTo:           c.ValidTo,
	})
	if err != nil {
		// Reconcile against committed mutation receipt using detached cleanup context so an
		// ambiguous commit / cancelled request context never reverts an already-committed approval.
		var exists int
		rerr := s.db.QueryRowContext(cleanupCtx,
			`SELECT 1 FROM memory_mutation_receipts WHERE device_id = 'assistant-core' AND client_mutation_id = $1 LIMIT 1`,
			clientMutID,
		).Scan(&exists)
		if rerr == nil {
			now := time.Now().UTC()
			if _, ferr := s.db.ExecContext(cleanupCtx, `UPDATE memory_candidates SET status='approved',approved_memory_id=$1,decided_at=$2,updated_at=$2,claim_instance_id='' WHERE id=$3 AND owner_id=$4 AND status='approving' AND claim_instance_id=$5`, memoryID, now, c.ID, ownerID, s.instanceID); ferr == nil {
				c.Status = "approved"
				c.ApprovedMemoryID = memoryID
				c.DecidedAt = &now
				c.UpdatedAt = now
				return c, nil
			}
		} else if errors.Is(rerr, sql.ErrNoRows) {
			_, _ = s.db.ExecContext(cleanupCtx, `UPDATE memory_candidates SET status='pending', claim_instance_id='' WHERE id=$1 AND owner_id=$2 AND status='approving' AND claim_instance_id=$3`, c.ID, ownerID, s.instanceID)
		}
		return MemoryCandidate{}, err
	}
	now := time.Now().UTC()
	res, err := s.db.ExecContext(cleanupCtx, `UPDATE memory_candidates SET status='approved',approved_memory_id=$1,decided_at=$2,updated_at=$2,claim_instance_id='' WHERE id=$3 AND owner_id=$4 AND status='approving' AND claim_instance_id=$5`, memoryID, now, c.ID, ownerID, s.instanceID)
	if err != nil {
		return MemoryCandidate{}, err
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return MemoryCandidate{}, errors.New("candidate approval claim lost")
	}
	c.Status = "approved"
	c.ApprovedMemoryID = memoryID
	c.DecidedAt = &now
	c.UpdatedAt = now
	return c, nil
}

func (s *MemoryCandidateStore) approveMemory(ctx context.Context, ownerID, candidateID string, ledger SharedMemoryStore) (MemoryCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.rows[candidateID]
	if !ok || c.OwnerID != ownerID || c.Status != "pending" {
		return MemoryCandidate{}, errors.New("candidate is no longer pending")
	}
	if ledger == nil {
		return MemoryCandidate{}, errors.New("memory ledger is unavailable")
	}
	memoryID := deterministicID("memory", "candidate", c.ID)
	_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{OwnerID: ownerID, DeviceID: "assistant-core", ClientMutationID: "candidate-approve-" + c.ID, Actor: "owner:cockpit", Operation: contracts.MutationCreate, MemoryID: memoryID, RecordType: contracts.ClaimRecordType(c.RecordType), ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal, Scope: c.Scope, Subject: c.Subject, Tags: contracts.NormalizeMemoryTags(c.Tags), ContentBody: c.Statement, SourceType: "lane1_candidate_approved", SourceID: c.SourceSignalID, ValidTo: c.ValidTo})
	if err != nil {
		return MemoryCandidate{}, err
	}
	now := time.Now().UTC()
	c.Status = "approved"
	c.ApprovedMemoryID = memoryID
	c.DecidedAt = &now
	c.UpdatedAt = now
	s.rows[c.ID] = c
	return c, nil
}

func (s *MemoryCandidateStore) Dismiss(ctx context.Context, ownerID, candidateID string) (MemoryCandidate, error) {
	now := time.Now().UTC()
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		c, ok := s.rows[candidateID]
		if !ok || c.OwnerID != ownerID || c.Status != "pending" {
			return MemoryCandidate{}, errors.New("candidate is no longer pending")
		}
		c.Status = "dismissed"
		c.DecidedAt = &now
		c.UpdatedAt = now
		s.rows[c.ID] = c
		return c, nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE memory_candidates SET status='dismissed',decided_at=$1,updated_at=$1 WHERE id=$2 AND owner_id=$3 AND status='pending'`, now, candidateID, ownerID)
	if err != nil {
		return MemoryCandidate{}, err
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return MemoryCandidate{}, sql.ErrNoRows
	}
	return MemoryCandidate{ID: candidateID, OwnerID: ownerID, Status: "dismissed", DecidedAt: &now, UpdatedAt: now}, nil
}

func (s *MemoryCandidateStore) ExpirePendingCandidates(ctx context.Context, ownerID string, now time.Time) error {
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for id, candidate := range s.rows {
			if candidate.OwnerID == ownerID && candidate.Status == "pending" && candidate.ValidTo != nil && candidate.ValidTo.Before(now) {
				candidate.Status = "dismissed"
				candidate.DecidedAt = &now
				candidate.UpdatedAt = now
				s.rows[id] = candidate
			}
		}
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE memory_candidates SET status='dismissed',decided_at=$1,updated_at=$1 WHERE owner_id=$2 AND status='pending' AND valid_to < $1`,
		now, ownerID,
	)
	return err
}

type candidateRowScanner interface{ Scan(...any) error }

func scanMemoryCandidate(row candidateRowScanner) (MemoryCandidate, error) {
	var c MemoryCandidate
	var validTo, decided sql.NullTime
	var rawTags string
	err := row.Scan(&c.ID, &c.OwnerID, &c.Scope, &c.RecordType, &c.Subject, &c.Statement, &c.Rationale, &c.Durability, &validTo, &c.Status, &c.EvidenceCount, &c.NormalizedKey, &c.SourceSignalID, &c.ApprovedMemoryID, &c.CreatedAt, &c.UpdatedAt, &decided, &rawTags)
	if validTo.Valid {
		c.ValidTo = &validTo.Time
	}
	if decided.Valid {
		c.DecidedAt = &decided.Time
	}
	if strings.TrimSpace(rawTags) != "" {
		_ = json.Unmarshal([]byte(rawTags), &c.Tags)
	}
	return c, err
}
