package assistant

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const reminderColumns = `id,owner_id,title,notes,due_at,status,approval_id,receipt_id,created_at,updated_at`
const reminderProposalColumns = `id,owner_id,account,action,title,notes,due_at,preview_text,canonical_args_sha256,
    policy_revision,expires_at,status,receipt_id,decided_at,created_at`

// SQLite keeps this optional date as RFC3339 text. database/sql also converts
// PostgreSQL timestamptz values to RFC3339Nano when scanning a string.
func reminderDue(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func (a *ReminderInput) scanDue(due sql.NullString) error {
	if !due.Valid {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, due.String)
	if err != nil {
		return err
	}
	t = t.UTC()
	a.DueAt = &t
	return nil
}

func scanReminder(row rowScanner) (Reminder, error) {
	var r Reminder
	var due sql.NullString
	err := row.Scan(&r.ID, &r.OwnerID, &r.Title, &r.Notes, &due, &r.Status, &r.ApprovalID, &r.ReceiptID, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Reminder{}, ErrReminderNotFound
	}
	if err != nil {
		return Reminder{}, err
	}
	err = r.scanDue(due)
	return r, err
}

func scanReminderProposal(row rowScanner) (ReminderProposal, error) {
	var p ReminderProposal
	var due, receipt sql.NullString
	err := row.Scan(&p.ID, &p.OwnerID, &p.Account, &p.Action, &p.Title, &p.Notes, &due, &p.PreviewText, &p.CanonicalArgsSHA256,
		&p.PolicyRevision, &p.ExpiresAt, &p.Status, &receipt, &p.DecidedAt, &p.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ReminderProposal{}, ErrReminderNotFound
	}
	if err != nil {
		return ReminderProposal{}, err
	}
	p.ReceiptID = receipt.String
	err = p.scanDue(due)
	return p, err
}

// Acquire the same privilege row as changeCapability before touching proposals.
// A no-op UPDATE also takes SQLite's writer lock, where FOR UPDATE is stripped.
func (s *SQLStore) beginReminderWrite(ctx context.Context, owner string) (*sql.Tx, CapabilityPrivilege, error) {
	var grant CapabilityPrivilege
	if err := reminderAccess(ctx, owner); err != nil {
		return nil, grant, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, grant, err
	}
	err = tx.QueryRowContext(ctx, `UPDATE capability_privileges SET level=level
        WHERE account=$1 AND action=$2 RETURNING domain,level,policy_revision`,
		reminderAccount, reminderAction).Scan(&grant.Domain, &grant.Level, &grant.PolicyRevision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		tx.Rollback()
		return nil, grant, err
	}
	return tx, grant, nil
}

func (s *SQLStore) ProposeReminder(ctx context.Context, owner string, args ReminderInput, clock func() time.Time) (ReminderProposal, error) {
	tx, grant, err := s.beginReminderWrite(ctx, owner)
	if err != nil {
		return ReminderProposal{}, err
	}
	defer tx.Rollback()
	p, err := makeReminderProposal(owner, args, grant, clock())
	if err != nil {
		return ReminderProposal{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO reminder_proposals (`+reminderProposalColumns+`)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NULL,NULL,$13)`,
		p.ID, p.OwnerID, p.Account, p.Action, p.Title, p.Notes, reminderDue(p.DueAt), p.PreviewText, p.CanonicalArgsSHA256,
		p.PolicyRevision, p.ExpiresAt, p.Status, p.CreatedAt)
	if err != nil {
		return ReminderProposal{}, err
	}
	if err := tx.Commit(); err != nil {
		return ReminderProposal{}, err
	}
	return p, nil
}

func (s *SQLStore) ApproveReminderProposal(ctx context.Context, owner, id string, clock func() time.Time) (Reminder, error) {
	r, _, err := s.decideReminder(ctx, owner, id, true, clock)
	return r, err
}

func (s *SQLStore) RejectReminderProposal(ctx context.Context, owner, id string, clock func() time.Time) (ReminderProposal, error) {
	_, p, err := s.decideReminder(ctx, owner, id, false, clock)
	return p, err
}

func (s *SQLStore) decideReminder(ctx context.Context, owner, id string, approve bool, clock func() time.Time) (Reminder, ReminderProposal, error) {
	tx, grant, err := s.beginReminderWrite(ctx, owner)
	if err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	defer tx.Rollback()
	p, err := scanReminderProposal(tx.QueryRowContext(ctx, `SELECT `+reminderProposalColumns+`
        FROM reminder_proposals WHERE owner_id=$1 AND id=$2 FOR UPDATE`, owner, id))
	if err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	if approve && p.Status == "approved" {
		r, err := scanReminder(tx.QueryRowContext(ctx, `SELECT `+reminderColumns+`
            FROM reminders WHERE owner_id=$1 AND approval_id=$2 AND receipt_id=$3`, owner, id, p.ReceiptID))
		return r, p, err
	}
	if !approve && p.Status == "rejected" {
		return Reminder{}, p, nil
	}
	now := clock().UTC()
	r, decisionErr := p.decide(grant, approve, now)
	if decisionErr != nil && decisionErr != ErrApprovalExpired {
		return Reminder{}, ReminderProposal{}, decisionErr
	}
	_, err = tx.ExecContext(ctx, `UPDATE reminder_proposals SET status=$3,receipt_id=NULLIF($4,''),decided_at=$5
        WHERE owner_id=$1 AND id=$2 AND status='pending'`, owner, id, p.Status, p.ReceiptID, now)
	if err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	if decisionErr == ErrApprovalExpired {
		if err := tx.Commit(); err != nil {
			return Reminder{}, ReminderProposal{}, err
		}
		return Reminder{}, ReminderProposal{}, decisionErr
	}
	var approvals, rejections int
	if approve {
		approvals = 1
		_, err = tx.ExecContext(ctx, `INSERT INTO reminders (`+reminderColumns+`)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)`, r.ID, r.OwnerID, r.Title, r.Notes, reminderDue(r.DueAt),
			r.Status, r.ApprovalID, r.ReceiptID, r.CreatedAt)
		if err != nil {
			return Reminder{}, ReminderProposal{}, err
		}
	} else {
		rejections = 1
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO capability_telemetry (account,action,approvals,rejections,updated_at)
        VALUES ($1,$2,$3,$4,$5) ON CONFLICT (account,action) DO UPDATE SET
        approvals=capability_telemetry.approvals+excluded.approvals,rejections=capability_telemetry.rejections+excluded.rejections,
        updated_at=excluded.updated_at`, reminderAccount, reminderAction, approvals, rejections, now)
	if err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	if err := tx.Commit(); err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	return r, p, nil
}

func (s *SQLStore) CompleteReminder(ctx context.Context, owner, id string, clock func() time.Time) (Reminder, error) {
	tx, grant, err := s.beginReminderWrite(ctx, owner)
	if err != nil {
		return Reminder{}, err
	}
	defer tx.Rollback()
	r, err := scanReminder(tx.QueryRowContext(ctx, `SELECT `+reminderColumns+`
        FROM reminders WHERE owner_id=$1 AND id=$2 FOR UPDATE`, owner, id))
	if err != nil {
		return Reminder{}, err
	}
	if r.Status == "done" {
		return r, nil
	}
	if r.Status != "open" {
		return Reminder{}, ErrReminderDecided
	}
	if !reminderEnabled(grant) {
		return Reminder{}, ErrReminderDisabled
	}
	r.Status, r.UpdatedAt = "done", clock().UTC()
	if _, err = tx.ExecContext(ctx, `UPDATE reminders SET status='done',updated_at=$3
        WHERE owner_id=$1 AND id=$2`, owner, id, r.UpdatedAt); err != nil {
		return Reminder{}, err
	}
	if err := tx.Commit(); err != nil {
		return Reminder{}, err
	}
	return r, nil
}

func (s *SQLStore) ListReminders(ctx context.Context, owner string) ([]Reminder, error) {
	if err := reminderAccess(ctx, owner); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+reminderColumns+` FROM reminders
        WHERE owner_id=$1 AND (status='open' OR id IN (
            SELECT id FROM reminders WHERE owner_id=$1 AND status<>'open' ORDER BY updated_at DESC,id LIMIT $2
        )) ORDER BY (status='open') DESC,updated_at DESC,id`, owner, recentReminderLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Reminder{}
	for rows.Next() {
		r, err := scanReminder(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (s *SQLStore) ListPendingReminderProposals(ctx context.Context, owner string, now time.Time) ([]ReminderProposal, error) {
	if err := reminderAccess(ctx, owner); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+reminderProposalColumns+` FROM reminder_proposals
        WHERE owner_id=$1 AND status='pending' AND expires_at>=$2 ORDER BY created_at DESC,id`, owner, now.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []ReminderProposal{}
	for rows.Next() {
		p, err := scanReminderProposal(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, p)
	}
	return result, rows.Err()
}
