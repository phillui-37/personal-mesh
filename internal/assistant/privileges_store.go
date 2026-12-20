package assistant

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type capabilityKey struct {
	account, action string
}

func (s *MemoryStore) GetPrivilege(ctx context.Context, account, action string) (CapabilityPrivilege, error) {
	if !validCapabilityKey(account, action) {
		return CapabilityPrivilege{}, ErrInvalidPrivilege
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return CapabilityPrivilege{}, err
	}
	if status, ok := s.capabilities[capabilityKey{account, action}]; ok {
		return status.CapabilityPrivilege, nil
	}
	return disabledPrivilege(account, action), nil
}

func (s *MemoryStore) ListCapabilities(ctx context.Context) ([]CapabilityStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	statuses := make([]CapabilityStatus, 0, len(s.capabilities))
	for _, status := range s.capabilities {
		statuses = append(statuses, status)
	}
	sort.Slice(statuses, func(i, j int) bool {
		if statuses[i].Account == statuses[j].Account {
			return statuses[i].Action < statuses[j].Action
		}
		return statuses[i].Account < statuses[j].Account
	})
	return statuses, nil
}

func (s *MemoryStore) changeCapability(ctx context.Context, account, action string, change capabilityMutation) (CapabilityPrivilege, error) {
	if !validCapabilityKey(account, action) {
		return CapabilityPrivilege{}, ErrInvalidPrivilege
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return CapabilityPrivilege{}, err
	}
	key := capabilityKey{account, action}
	status, found := s.capabilities[key]
	now := time.Now().UTC()
	if !found {
		status.CapabilityPrivilege = disabledPrivilege(account, action)
		status.UpdatedAt = now
	}
	if err := change(&status, now); err != nil {
		return CapabilityPrivilege{}, err
	}
	s.capabilities[key] = status
	return status.CapabilityPrivilege, nil
}

func (s *MemoryStore) SetPrivilege(ctx context.Context, account, action string, domain contracts.Domain, level contracts.PrivilegeLevel, actor string) (CapabilityPrivilege, error) {
	return s.changeCapability(ctx, account, action, setPrivilege(domain, level, actor))
}

func (s *MemoryStore) RecordPoll(ctx context.Context, account, action string) error {
	_, err := s.changeCapability(ctx, account, action, recordPoll)
	return err
}

func (s *MemoryStore) RecordOwnerAction(ctx context.Context, account, action string) error {
	_, err := s.changeCapability(ctx, account, action, recordOwnerAction)
	return err
}

func (s *MemoryStore) RecordApprovalDecision(ctx context.Context, account, action string, approved bool) error {
	_, err := s.changeCapability(ctx, account, action, recordApprovalDecision(approved))
	return err
}

func (s *MemoryStore) RecordOutcome(ctx context.Context, account, action string, outcome CapabilityOutcome) error {
	_, err := s.changeCapability(ctx, account, action, recordOutcome(outcome))
	return err
}

func (s *MemoryStore) EvaluateHygieneRecommendations(ctx context.Context, now time.Time) ([]HygieneRecommendation, error) {
	return hygieneRecommendations(ctx, s, now)
}

const privilegeColumns = `p.account, p.action, p.domain, p.level, p.policy_revision,
	p.breaker_tripped, p.consecutive_failures, p.last_error, p.updated_at, p.updated_by`

func (p *CapabilityPrivilege) scanFields() []any {
	return []any{&p.Account, &p.Action, &p.Domain, &p.Level, &p.PolicyRevision,
		&p.BreakerTripped, &p.ConsecutiveFailures, &p.LastError, &p.UpdatedAt, &p.UpdatedBy}
}

func (t *CapabilityTelemetry) scanFields(updatedAt *sql.NullTime) []any {
	return []any{&t.PollCount, &t.OwnerActions, &t.Approvals, &t.Rejections, &t.Failures, &t.UnknownOutcomes, updatedAt}
}

func (s *SQLStore) GetPrivilege(ctx context.Context, account, action string) (CapabilityPrivilege, error) {
	if !validCapabilityKey(account, action) {
		return CapabilityPrivilege{}, ErrInvalidPrivilege
	}
	var p CapabilityPrivilege
	err := s.db.QueryRowContext(ctx, `SELECT `+privilegeColumns+` FROM capability_privileges p
		WHERE p.account=$1 AND p.action=$2`, account, action).Scan(p.scanFields()...)
	if errors.Is(err, sql.ErrNoRows) {
		return disabledPrivilege(account, action), nil
	}
	if err != nil {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	return p, nil
}

func (s *SQLStore) ListCapabilities(ctx context.Context) ([]CapabilityStatus, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+privilegeColumns+`,
		COALESCE(t.poll_count,0), COALESCE(t.owner_actions,0), COALESCE(t.approvals,0),
		COALESCE(t.rejections,0), COALESCE(t.failures,0), COALESCE(t.unknown_outcomes,0), t.updated_at
		FROM capability_privileges p LEFT JOIN capability_telemetry t USING (account, action)
		ORDER BY p.account, p.action`)
	if err != nil {
		return nil, ErrPrivilegeStore
	}
	defer rows.Close()
	statuses := make([]CapabilityStatus, 0)
	for rows.Next() {
		var status CapabilityStatus
		var updatedAt sql.NullTime
		fields := append(status.CapabilityPrivilege.scanFields(), status.Telemetry.scanFields(&updatedAt)...)
		if err := rows.Scan(fields...); err != nil {
			return nil, ErrPrivilegeStore
		}
		status.Telemetry.UpdatedAt = updatedAt.Time
		statuses = append(statuses, status)
	}
	if rows.Err() != nil {
		return nil, ErrPrivilegeStore
	}
	return statuses, nil
}

func (s *SQLStore) changeCapability(ctx context.Context, account, action string, change capabilityMutation) (CapabilityPrivilege, error) {
	if !validCapabilityKey(account, action) {
		return CapabilityPrivilege{}, ErrInvalidPrivilege
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	defer tx.Rollback()

	p, err := changeCapabilityTx(ctx, tx, account, action, change)
	if err != nil {
		return CapabilityPrivilege{}, err
	}
	if tx.Commit() != nil {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	return p, nil
}

func changeCapabilityTx(ctx context.Context, tx *sql.Tx, account, action string, change capabilityMutation) (CapabilityPrivilege, error) {
	// Serialize every writer on the same privilege row before reading counters.
	// The initial INSERT also acquires SQLite's write lock for a new or existing key.
	if _, err := tx.ExecContext(ctx, `INSERT INTO capability_privileges (account, action, domain, updated_at)
		VALUES ($1,$2,$3,$4) ON CONFLICT (account, action) DO NOTHING`, account, action, disabledPrivilege(account, action).Domain, time.Now().UTC()); err != nil {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	var status CapabilityStatus
	p, t := &status.CapabilityPrivilege, &status.Telemetry
	if err := tx.QueryRowContext(ctx, `SELECT `+privilegeColumns+` FROM capability_privileges p
		WHERE p.account=$1 AND p.action=$2 FOR UPDATE`, account, action).Scan(p.scanFields()...); err != nil {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	var updatedAt sql.NullTime
	err := tx.QueryRowContext(ctx, `SELECT poll_count, owner_actions, approvals, rejections, failures, unknown_outcomes, updated_at
		FROM capability_telemetry WHERE account=$1 AND action=$2`, account, action).Scan(t.scanFields(&updatedAt)...)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return CapabilityPrivilege{}, ErrPrivilegeStore
	}
	t.UpdatedAt = updatedAt.Time
	before := status
	if err := change(&status, time.Now().UTC()); err != nil {
		return CapabilityPrivilege{}, err
	}
	if *p != before.CapabilityPrivilege {
		_, err = tx.ExecContext(ctx, `UPDATE capability_privileges SET domain=$3, level=$4, policy_revision=$5,
			breaker_tripped=$6, consecutive_failures=$7, last_error=$8, updated_at=$9, updated_by=$10
			WHERE account=$1 AND action=$2`, account, action, p.Domain, p.Level, p.PolicyRevision,
			p.BreakerTripped, p.ConsecutiveFailures, p.LastError, p.UpdatedAt, p.UpdatedBy)
		if err != nil {
			return CapabilityPrivilege{}, ErrPrivilegeStore
		}
	}
	if *t != before.Telemetry {
		_, err = tx.ExecContext(ctx, `INSERT INTO capability_telemetry
			(account, action, poll_count, owner_actions, approvals, rejections, failures, unknown_outcomes, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT (account, action) DO UPDATE SET poll_count=excluded.poll_count,
			owner_actions=excluded.owner_actions, approvals=excluded.approvals, rejections=excluded.rejections,
			failures=excluded.failures, unknown_outcomes=excluded.unknown_outcomes, updated_at=excluded.updated_at`,
			account, action, t.PollCount, t.OwnerActions, t.Approvals, t.Rejections, t.Failures, t.UnknownOutcomes, t.UpdatedAt)
		if err != nil {
			return CapabilityPrivilege{}, ErrPrivilegeStore
		}
	}
	return *p, nil
}

func (s *SQLStore) SetPrivilege(ctx context.Context, account, action string, domain contracts.Domain, level contracts.PrivilegeLevel, actor string) (CapabilityPrivilege, error) {
	return s.changeCapability(ctx, account, action, setPrivilege(domain, level, actor))
}

func (s *SQLStore) RecordPoll(ctx context.Context, account, action string) error {
	_, err := s.changeCapability(ctx, account, action, recordPoll)
	return err
}

func (s *SQLStore) RecordOwnerAction(ctx context.Context, account, action string) error {
	_, err := s.changeCapability(ctx, account, action, recordOwnerAction)
	return err
}

func (s *SQLStore) RecordApprovalDecision(ctx context.Context, account, action string, approved bool) error {
	_, err := s.changeCapability(ctx, account, action, recordApprovalDecision(approved))
	return err
}

func (s *SQLStore) RecordOutcome(ctx context.Context, account, action string, outcome CapabilityOutcome) error {
	_, err := s.changeCapability(ctx, account, action, recordOutcome(outcome))
	return err
}

func (s *SQLStore) EvaluateHygieneRecommendations(ctx context.Context, now time.Time) ([]HygieneRecommendation, error) {
	return hygieneRecommendations(ctx, s, now)
}
