package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const defaultMaxSignalAttempts = 5

// ErrLeaseLost indicates a worker's lease was reclaimed or superseded before commit.
var ErrLeaseLost = errors.New("assistant: signal lease lost or expired")

// PriorityQueueStore extends Store with priority-ordered SKIP LOCKED signal leasing,
// retry backoff, dead-letter visibility/replay, and cooperative task cancellation.
type PriorityQueueStore interface {
	Store
	RecentConversationTurns(context.Context, StoredSignal) ([]ConversationTurn, error)
	LastInteractiveActivity(context.Context) (time.Time, error)

	// IngestPrioritySignal durably persists a signal with its lane, priority, and
	// canonical channel metadata, enforcing UNIQUE(source, event_id).
	IngestPrioritySignal(ctx context.Context, sig contracts.Signal) (seq int64, inserted bool, err error)

	// ClaimNextSignal atomically leases the highest-priority eligible signal for lane
	// (ordered by priority ASC, id ASC) using FOR UPDATE SKIP LOCKED on PostgreSQL.
	// Returns (nil, nil) when no ready signal exists.
	ClaimNextSignal(ctx context.Context, lane, leaseOwner string, leaseTTL time.Duration, now time.Time) (*StoredSignal, error)

	// CompleteLeasedSignal atomically verifies lease ownership and commits the decision,
	// optionally persisting a follow-up signal (e.g. Lane 1 offloading work to Lane 2)
	// in the same transaction so zero events are lost on crash.
	CompleteLeasedSignal(ctx context.Context, seq int64, leaseOwner string, commit DecisionCommit, followUp *contracts.Signal) (committed bool, err error)

	// ReleaseSignalRetry clears the worker lease and schedules a retry, or moves the
	// signal to dead-letter status once attempts >= max_attempts.
	ReleaseSignalRetry(ctx context.Context, seq int64, leaseOwner string, retryAt time.Time, errMsg string) (deadLettered bool, err error)

	// ListDeadLetterSignals returns dead-lettered signals newest-first for operator review.
	ListDeadLetterSignals(ctx context.Context, limit int) ([]StoredSignal, error)

	// ReplayDeadLetterSignal resets attempts and dead_lettered_at so the signal is eligible again.
	ReplayDeadLetterSignal(ctx context.Context, seq int64, now time.Time) error

	// RequestTaskCancel marks cancel_requested_at on an active task for cooperative cancellation.
	RequestTaskCancel(ctx context.Context, taskID string, now time.Time) error
}

func (m *MemoryStore) LastInteractiveActivity(_ context.Context) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest time.Time
	for _, signal := range m.signals {
		if signal.Lane != contracts.LaneInteractive {
			continue
		}
		at := signal.ReceivedAt
		if signal.ProcessedAt != nil {
			at = *signal.ProcessedAt
		}
		if at.After(latest) {
			latest = at
		}
	}
	return latest, nil
}

func (s *SQLStore) LastInteractiveActivity(ctx context.Context) (time.Time, error) {
	var processedAt sql.NullTime
	var receivedAt time.Time
	err := s.db.QueryRowContext(ctx,
		`SELECT processed_at, received_at FROM signals WHERE lane = $1 ORDER BY COALESCE(processed_at, received_at) DESC, id DESC LIMIT 1`,
		contracts.LaneInteractive,
	).Scan(&processedAt, &receivedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	if processedAt.Valid {
		return processedAt.Time.UTC(), nil
	}
	return receivedAt.UTC(), nil
}

func effectiveSignalPriorityAndLane(sig contracts.Signal) (int, string) {
	lane := strings.TrimSpace(sig.Lane)
	if lane != contracts.LaneInteractive && lane != contracts.LaneBackend {
		lane = DefaultLaneForSignal(sig)
	}
	priority := DefaultPriorityForSignal(sig)
	if sig.Priority != nil && *sig.Priority >= contracts.PriorityUrgent && *sig.Priority <= contracts.PriorityBackground {
		priority = *sig.Priority
	}
	return priority, lane
}

// DefaultLaneForSignal keeps non-user events out of Lane 1 so the interactive receptionist never blocks.
func DefaultLaneForSignal(sig contracts.Signal) string {
	src := strings.ToLower(strings.TrimSpace(sig.Source))
	prov := strings.ToLower(strings.TrimSpace(sig.Provider))
	kind := strings.ToLower(strings.TrimSpace(sig.Kind))
	evKind := strings.ToLower(strings.TrimSpace(sig.EventKind))

	if kind == "backend.job" || kind == "consumer_result" || kind == "node.ready" ||
		strings.HasPrefix(kind, "cron.") || evKind == contracts.EventCron ||
		evKind == contracts.EventWebhook || evKind == contracts.EventAgentResult {
		return contracts.LaneBackend
	}
	for _, nonUser := range []string{"github", "dagu", "cron", "webhook", "agent", "consumer", "system", "node"} {
		if prov == nonUser || src == nonUser || strings.HasPrefix(src, nonUser+".") || strings.HasPrefix(src, nonUser+":") {
			return contracts.LaneBackend
		}
	}
	return contracts.LaneInteractive
}

// DefaultPriorityForSignal assigns trusted initial priority before any LLM inspects content.
func DefaultPriorityForSignal(sig contracts.Signal) int {
	kind := strings.ToLower(strings.TrimSpace(sig.Kind))
	evKind := strings.ToLower(strings.TrimSpace(sig.EventKind))
	src := strings.ToLower(strings.TrimSpace(sig.Source))
	if strings.HasPrefix(kind, "cron.") || evKind == contracts.EventCron || src == "cron" || strings.HasPrefix(src, "cron.") {
		return contracts.PriorityBackground
	}
	if DefaultLaneForSignal(sig) == contracts.LaneBackend {
		return contracts.PriorityEvent
	}
	if evKind == contracts.EventApproval || evKind == contracts.EventCancel {
		return contracts.PriorityUrgent
	}
	return contracts.PriorityInteractive
}

// --- MemoryStore implementation of PriorityQueueStore ---

func (m *MemoryStore) IngestPrioritySignal(_ context.Context, sig contracts.Signal) (int64, bool, error) {
	if err := normalizeSignal(&sig); err != nil {
		return 0, false, err
	}
	priority, lane := effectiveSignalPriorityAndLane(sig)
	sig.Priority = &priority
	sig.Lane = lane

	m.mu.Lock()
	defer m.mu.Unlock()

	key := signalKey{source: sig.Source, eventID: sig.EventID}
	if existing, exists := m.signalByKey[key]; exists {
		return existing.Seq, false, nil
	}
	m.nextSeq++
	now := time.Now().UTC()
	stored := &StoredSignal{
		Seq:         m.nextSeq,
		Signal:      cloneSignal(sig),
		ReceivedAt:  now,
		Priority:    priority,
		Lane:        lane,
		AvailableAt: now,
		MaxAttempts: defaultMaxSignalAttempts,
	}
	m.signals = append(m.signals, stored)
	m.signalByKey[key] = stored
	return stored.Seq, true, nil
}

func (m *MemoryStore) ClaimNextSignal(_ context.Context, lane, leaseOwner string, leaseTTL time.Duration, now time.Time) (*StoredSignal, error) {
	if lane != contracts.LaneInteractive && lane != contracts.LaneBackend {
		return nil, fmt.Errorf("invalid lane %q", lane)
	}
	if strings.TrimSpace(leaseOwner) == "" {
		return nil, errors.New("lease_owner is required")
	}
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	candidates := make([]*StoredSignal, 0)
	for _, s := range m.signals {
		if s.ProcessedAt != nil || s.DeadLetteredAt != nil {
			continue
		}
		effPriority, effLane := effectiveSignalPriorityAndLane(s.Signal)
		if s.Lane != "" {
			effLane = s.Lane
		}
		if effLane != lane {
			continue
		}
		if s.Lane == "" {
			s.Lane = effLane
			s.Priority = effPriority
		}
		maxAtt := s.MaxAttempts
		if maxAtt <= 0 {
			maxAtt = defaultMaxSignalAttempts
		}
		// Dead-letter expired leases that already exhausted max_attempts (worker crash loop protection).
		if s.LeaseExpiresAt != nil && !s.LeaseExpiresAt.After(now) && s.Attempts >= maxAtt {
			ts := now.UTC()
			s.DeadLetteredAt = &ts
			s.LeaseOwner = ""
			s.LeaseExpiresAt = nil
			if s.LastError == "" {
				s.LastError = "lease expired at max_attempts"
			}
			continue
		}
		if s.Attempts >= maxAtt {
			continue
		}
		if !s.AvailableAt.IsZero() && s.AvailableAt.After(now) {
			continue
		}
		if s.LeaseExpiresAt != nil && s.LeaseExpiresAt.After(now) {
			continue
		}
		candidates = append(candidates, s)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority < candidates[j].Priority
		}
		return candidates[i].Seq < candidates[j].Seq
	})
	picked := candidates[0]
	picked.Attempts++
	if picked.MaxAttempts <= 0 {
		picked.MaxAttempts = defaultMaxSignalAttempts
	}
	picked.LeaseOwner = leaseOwner
	exp := now.Add(leaseTTL).UTC()
	picked.LeaseExpiresAt = &exp
	cp := cloneStoredSignal(*picked)
	return &cp, nil
}

func (m *MemoryStore) CompleteLeasedSignal(ctx context.Context, seq int64, leaseOwner string, commit DecisionCommit, followUp *contracts.Signal) (bool, error) {
	if followUp != nil {
		if err := normalizeSignal(followUp); err != nil {
			return false, err
		}
		p, l := effectiveSignalPriorityAndLane(*followUp)
		followUp.Priority = &p
		followUp.Lane = l
	}

	m.mu.Lock()
	var target *StoredSignal
	for _, s := range m.signals {
		if s.Seq == seq {
			target = s
			break
		}
	}
	if target == nil {
		m.mu.Unlock()
		return false, fmt.Errorf("%w: signal seq %d", ErrNotFound, seq)
	}
	if target.ProcessedAt != nil {
		m.mu.Unlock()
		return false, nil
	}
	if target.LeaseOwner != leaseOwner {
		m.mu.Unlock()
		return false, ErrLeaseLost
	}
	m.mu.Unlock()

	committed, err := m.CommitDecision(ctx, commit)
	if err != nil || !committed {
		return committed, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	target.LeaseOwner = ""
	target.LeaseExpiresAt = nil
	if followUp != nil {
		key := signalKey{source: followUp.Source, eventID: followUp.EventID}
		if _, exists := m.signalByKey[key]; !exists {
			m.nextSeq++
			now := time.Now().UTC()
			stored := &StoredSignal{
				Seq:         m.nextSeq,
				Signal:      cloneSignal(*followUp),
				ReceivedAt:  now,
				Priority:    *followUp.Priority,
				Lane:        followUp.Lane,
				AvailableAt: now,
				MaxAttempts: defaultMaxSignalAttempts,
			}
			m.signals = append(m.signals, stored)
			m.signalByKey[key] = stored
		}
	}
	return true, nil
}

func (m *MemoryStore) ReleaseSignalRetry(_ context.Context, seq int64, leaseOwner string, retryAt time.Time, errMsg string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, s := range m.signals {
		if s.Seq != seq {
			continue
		}
		if s.ProcessedAt != nil {
			return false, nil
		}
		if s.LeaseOwner != leaseOwner {
			return false, ErrLeaseLost
		}
		s.LeaseOwner = ""
		s.LeaseExpiresAt = nil
		s.LastError = errMsg
		maxAttempts := s.MaxAttempts
		if maxAttempts <= 0 {
			maxAttempts = defaultMaxSignalAttempts
		}
		if s.Attempts >= maxAttempts {
			now := time.Now().UTC()
			s.DeadLetteredAt = &now
			return true, nil
		}
		if retryAt.IsZero() {
			retryAt = time.Now().UTC()
		}
		s.AvailableAt = retryAt.UTC()
		return false, nil
	}
	return false, fmt.Errorf("%w: signal seq %d", ErrNotFound, seq)
}

func (m *MemoryStore) ListDeadLetterSignals(_ context.Context, limit int) ([]StoredSignal, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]StoredSignal, 0)
	for _, s := range m.signals {
		if s.DeadLetteredAt != nil {
			out = append(out, cloneStoredSignal(*s))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].DeadLetteredAt.After(*out[j].DeadLetteredAt)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) ReplayDeadLetterSignal(_ context.Context, seq int64, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, s := range m.signals {
		if s.Seq != seq {
			continue
		}
		if s.DeadLetteredAt == nil {
			return fmt.Errorf("%w: dead-letter signal seq %d", ErrNotFound, seq)
		}
		s.DeadLetteredAt = nil
		s.Attempts = 0
		s.LastError = ""
		s.LeaseOwner = ""
		s.LeaseExpiresAt = nil
		s.AvailableAt = now.UTC()
		return nil
	}
	return fmt.Errorf("%w: dead-letter signal seq %d", ErrNotFound, seq)
}

func (m *MemoryStore) RequestTaskCancel(_ context.Context, taskID string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[taskID]
	if !ok {
		return fmt.Errorf("%w: task %s", ErrNotFound, taskID)
	}
	ts := now.UTC()
	t.CancelRequestedAt = &ts
	t.UpdatedAt = ts
	return nil
}

// --- SQLStore implementation of PriorityQueueStore (PostgreSQL 16+ & SQLite WAL) ---

const insertPrioritySignalSQL = `
INSERT INTO signals (
    schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
    priority, lane, provider, account_id, conversation_id, thread_id, reply_to_id, event_kind, is_direct
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
ON CONFLICT (source, event_id) DO NOTHING
RETURNING id`

func prioritySignalInsertArgs(sig contracts.Signal) ([]any, error) {
	base, err := signalInsertArgs(sig)
	if err != nil {
		return nil, err
	}
	priority, lane := effectiveSignalPriorityAndLane(sig)
	return append(base,
		priority,
		lane,
		sig.Provider,
		sig.AccountID,
		sig.ConversationID,
		sig.ThreadID,
		sig.ReplyToID,
		sig.EventKind,
		sig.IsDirect,
	), nil
}

func (s *SQLStore) IngestPrioritySignal(ctx context.Context, sig contracts.Signal) (int64, bool, error) {
	if err := normalizeSignal(&sig); err != nil {
		return 0, false, err
	}
	args, err := prioritySignalInsertArgs(sig)
	if err != nil {
		return 0, false, err
	}
	var seq int64
	err = s.db.QueryRowContext(ctx, insertPrioritySignalSQL, args...).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		var existingSeq int64
		if qerr := s.db.QueryRowContext(ctx, `SELECT id FROM signals WHERE source = $1 AND event_id = $2`, sig.Source, sig.EventID).Scan(&existingSeq); qerr != nil {
			return 0, false, fmt.Errorf("lookup duplicate signal (%s, %s): %w", sig.Source, sig.EventID, qerr)
		}
		return existingSeq, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("ingest priority signal (%s, %s): %w", sig.Source, sig.EventID, err)
	}
	return seq, true, nil
}

func (s *SQLStore) ClaimNextSignal(ctx context.Context, lane, leaseOwner string, leaseTTL time.Duration, now time.Time) (*StoredSignal, error) {
	if lane != contracts.LaneInteractive && lane != contracts.LaneBackend {
		return nil, fmt.Errorf("invalid lane %q", lane)
	}
	if strings.TrimSpace(leaseOwner) == "" {
		return nil, errors.New("lease_owner is required")
	}
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUTC := now.UTC()
	expiresAt := nowUTC.Add(leaseTTL)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin claim signal tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Dead-letter expired leases that already exhausted max_attempts (crash-loop guard).
	if _, err := tx.ExecContext(ctx, `
UPDATE signals
SET dead_lettered_at = $2,
    lease_owner = '',
    lease_expires_at = NULL,
    last_error = CASE WHEN last_error = '' THEN 'lease expired at max_attempts' ELSE last_error END
WHERE lane = $1
  AND processed_at IS NULL
  AND dead_lettered_at IS NULL
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at <= $2
  AND attempts >= max_attempts`, lane, nowUTC); err != nil {
		return nil, fmt.Errorf("dead-letter expired exhausted signals: %w", err)
	}

	const selectQ = `
SELECT id, schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
       received_at, processed_at, decision_task_id,
       priority, lane, provider, account_id, conversation_id, thread_id, reply_to_id, event_kind, is_direct,
       available_at, lease_owner, lease_expires_at, attempts, max_attempts, last_error, dead_lettered_at
FROM signals
WHERE lane = $1
  AND processed_at IS NULL
  AND dead_lettered_at IS NULL
  AND attempts < max_attempts
  AND available_at <= $2
  AND (lease_expires_at IS NULL OR lease_expires_at <= $2)
ORDER BY priority ASC, id ASC
LIMIT 1
FOR UPDATE SKIP LOCKED`

	row := tx.QueryRowContext(ctx, selectQ, lane, nowUTC)
	st, err := scanPrioritySignalRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		if cerr := tx.Commit(); cerr != nil {
			return nil, fmt.Errorf("commit expired dead-letter sweep: %w", cerr)
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim next signal for lane %q: %w", lane, err)
	}

	const updateQ = `
UPDATE signals
SET lease_owner = $2,
    lease_expires_at = $3,
    attempts = attempts + 1
WHERE id = $1`
	if _, err := tx.ExecContext(ctx, updateQ, st.Seq, leaseOwner, expiresAt); err != nil {
		return nil, fmt.Errorf("lease signal seq %d: %w", st.Seq, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim signal seq %d: %w", st.Seq, err)
	}
	st.LeaseOwner = leaseOwner
	st.LeaseExpiresAt = &expiresAt
	st.Attempts++
	return &st, nil
}

func (s *SQLStore) CompleteLeasedSignal(ctx context.Context, seq int64, leaseOwner string, commit DecisionCommit, followUp *contracts.Signal) (bool, error) {
	if commit.SignalSource == "" || commit.SignalEventID == "" {
		return false, errors.New("commit requires signal_source and signal_event_id")
	}
	if followUp != nil {
		if err := normalizeSignal(followUp); err != nil {
			return false, err
		}
	}
	updates, err := commit.updates()
	if err != nil {
		return false, err
	}
	now := commit.CommittedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin complete leased signal tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		processedAt sql.NullTime
		curOwner    string
	)
	err = tx.QueryRowContext(ctx,
		`SELECT processed_at, lease_owner FROM signals WHERE id = $1 FOR UPDATE`, seq,
	).Scan(&processedAt, &curOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w: signal seq %d", ErrNotFound, seq)
	}
	if err != nil {
		return false, fmt.Errorf("lock leased signal seq %d: %w", seq, err)
	}
	if processedAt.Valid {
		return false, nil
	}
	if curOwner != leaseOwner {
		return false, ErrLeaseLost
	}

	decisionTaskID := ""
	if commit.Task != nil {
		decisionTaskID = commit.Task.ID
	} else if len(updates) > 0 {
		decisionTaskID = updates[0].Task.ID
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE signals SET processed_at = $2, decision_task_id = $3, lease_owner = '', lease_expires_at = NULL WHERE id = $1`,
		seq, now.UTC(), decisionTaskID,
	); err != nil {
		return false, fmt.Errorf("mark leased signal processed: %w", err)
	}

	for _, u := range updates {
		if err := upsertTaskWithMetadataTx(ctx, tx, u.Task, u.IsNewTask, commit.eventsFor(u.Task.ID), now); err != nil {
			// The interactive decision has one task. Keep only the processed
			// marker so lease expiry cannot apply this answer to a new question.
			if commit.consumeStaleIssueReview && len(updates) == 1 && errors.Is(err, errIssueRevisionChanged) {
				return false, tx.Commit()
			}
			return false, err
		}
	}
	for _, ev := range commit.Events {
		created := ev.CreatedAt
		if created.IsZero() {
			created = now
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO task_events (id, task_id, signal_source, signal_event_id, from_status, to_status, rationale, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			ev.ID, ev.TaskID, ev.SignalSource, ev.SignalEventID, string(ev.FromStatus), string(ev.ToStatus), ev.Rationale, created.UTC(),
		); err != nil {
			return false, fmt.Errorf("insert task_event %s: %w", ev.ID, err)
		}
	}
	for _, act := range commit.OutboxActions {
		if err := insertPriorityOutboxTx(ctx, tx, act, now); err != nil {
			return false, err
		}
	}
	if followUp != nil {
		fArgs, err := prioritySignalInsertArgs(*followUp)
		if err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO signals (
    schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
    priority, lane, provider, account_id, conversation_id, thread_id, reply_to_id, event_kind, is_direct
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
ON CONFLICT (source, event_id) DO NOTHING`, fArgs...,
		); err != nil {
			return false, fmt.Errorf("insert follow-up signal: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit complete leased signal: %w", err)
	}
	return true, nil
}

func insertPriorityOutboxTx(ctx context.Context, tx *sql.Tx, act contracts.OutboxAction, now time.Time) error {
	if act.ActionID == "" || act.TaskID == "" || act.Consumer == "" {
		return errors.New("outbox action requires action_id, task_id, and consumer")
	}
	status := act.Status
	if status == "" {
		status = contracts.OutboxPending
	}
	actTime := act.CreatedAt
	if actTime.IsZero() {
		actTime = now
	}
	payload := act.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (action_id) DO NOTHING`,
		act.ActionID, act.TaskID, act.Consumer, act.Operation, string(payload), string(status), act.Attempts, act.LastError, actTime.UTC(),
	)
	if err != nil {
		return fmt.Errorf("insert outbox_action %q: %w", act.ActionID, err)
	}
	return nil
}

func upsertTaskWithMetadataTx(ctx context.Context, tx *sql.Tx, task *contracts.Task, isNew bool, events []contracts.TaskEvent, now time.Time) error {
	if isNew {
		if err := validateTransitionChain(contracts.TaskNew, true, events, task.Status); err != nil {
			return err
		}
	} else {
		var currentStatus string
		var currentRevision int
		var currentIssueDraft, currentApprovalBinding sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT status, revision, issue_draft, approval_binding FROM tasks WHERE id = $1 FOR UPDATE`, task.ID).Scan(&currentStatus, &currentRevision, &currentIssueDraft, &currentApprovalBinding)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: task %q", ErrNotFound, task.ID)
		}
		if err != nil {
			return fmt.Errorf("lock task %q: %w", task.ID, err)
		}
		var currentAction string
		if currentApprovalBinding.Valid && strings.TrimSpace(currentApprovalBinding.String) != "" {
			var ab contracts.ApprovalBinding
			if json.Unmarshal([]byte(currentApprovalBinding.String), &ab) == nil {
				currentAction = ab.Action
			}
		}
		if err := checkIssueReviewRevision(task, contracts.TaskStatus(currentStatus), currentIssueDraft.Valid, currentAction, events, currentRevision); err != nil {
			return err
		}
		if err := validateTransitionChain(contracts.TaskStatus(currentStatus), false, events, task.Status); err != nil {
			return err
		}
	}
	var originJSON any
	if task.OriginChannel != nil {
		b, err := json.Marshal(task.OriginChannel)
		if err != nil {
			return fmt.Errorf("marshal origin_channel: %w", err)
		}
		originJSON = string(b)
	}
	if isNew {
		createdAt := task.CreatedAt
		if createdAt.IsZero() {
			createdAt = now
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO tasks (id, title, status, origin_channel, summary, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			task.ID, task.Title, string(task.Status), originJSON, task.Summary, createdAt.UTC(), now.UTC(),
		); err != nil {
			return fmt.Errorf("insert task %q: %w", task.ID, err)
		}
	} else {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE tasks SET title = $1, status = $2, origin_channel = $3, summary = $4, updated_at = $5 WHERE id = $6`,
			task.Title, string(task.Status), originJSON, task.Summary, now.UTC(), task.ID,
		); err != nil {
			return fmt.Errorf("update task %q: %w", task.ID, err)
		}
	}
	var draftJSON any
	if task.IssueDraft != nil {
		data, err := json.Marshal(task.IssueDraft)
		if err != nil {
			return err
		}
		draftJSON = string(data)
	}
	var bindingJSON any
	if task.ApprovalBinding != nil {
		b, err := json.Marshal(task.ApprovalBinding)
		if err != nil {
			return fmt.Errorf("marshal approval_binding: %w", err)
		}
		bindingJSON = string(b)
	}
	rev := task.Revision
	if rev <= 0 {
		rev = 1
	}
	var cancelAt any
	if task.CancelRequestedAt != nil {
		cancelAt = task.CancelRequestedAt.UTC()
	}
	_, err := tx.ExecContext(ctx,
		`UPDATE tasks
SET conversation_id = $2,
    turn_id = $3,
    revision = $4,
    superseded_by = $5,
    cancel_requested_at = COALESCE($6, cancel_requested_at),
    pool = $7,
    domain = CASE WHEN $10 <> '' THEN $10 ELSE domain END,
    approval_binding = CASE WHEN CAST($9 AS TEXT) IS NULL THEN COALESCE($8, approval_binding) ELSE $8 END,
    issue_draft = $9
WHERE id = $1`,
		task.ID, task.ConversationID, task.TurnID, rev, task.SupersededBy, cancelAt, task.Pool, bindingJSON, draftJSON, string(task.Domain),
	)
	if err != nil {
		return fmt.Errorf("update task metadata %s: %w", task.ID, err)
	}
	return nil
}

func (s *SQLStore) ReleaseSignalRetry(ctx context.Context, seq int64, leaseOwner string, retryAt time.Time, errMsg string) (bool, error) {
	if retryAt.IsZero() {
		retryAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin release retry tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		processedAt sql.NullTime
		curOwner    string
		attempts    int
		maxAttempts int
	)
	err = tx.QueryRowContext(ctx,
		`SELECT processed_at, lease_owner, attempts, max_attempts FROM signals WHERE id = $1 FOR UPDATE`, seq,
	).Scan(&processedAt, &curOwner, &attempts, &maxAttempts)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w: signal seq %d", ErrNotFound, seq)
	}
	if err != nil {
		return false, err
	}
	if processedAt.Valid {
		return false, nil
	}
	if curOwner != leaseOwner {
		return false, ErrLeaseLost
	}
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxSignalAttempts
	}

	deadLettered := attempts >= maxAttempts
	if deadLettered {
		if _, err := tx.ExecContext(ctx,
			`UPDATE signals SET lease_owner = '', lease_expires_at = NULL, last_error = $2, dead_lettered_at = $3 WHERE id = $1`,
			seq, errMsg, time.Now().UTC(),
		); err != nil {
			return false, err
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			`UPDATE signals SET lease_owner = '', lease_expires_at = NULL, last_error = $2, available_at = $3 WHERE id = $1`,
			seq, errMsg, retryAt.UTC(),
		); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return deadLettered, nil
}

func (s *SQLStore) ListDeadLetterSignals(ctx context.Context, limit int) ([]StoredSignal, error) {
	if limit <= 0 {
		limit = 50
	}
	const q = `
SELECT id, schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
       received_at, processed_at, decision_task_id,
       priority, lane, provider, account_id, conversation_id, thread_id, reply_to_id, event_kind, is_direct,
       available_at, lease_owner, lease_expires_at, attempts, max_attempts, last_error, dead_lettered_at
FROM signals
WHERE dead_lettered_at IS NOT NULL
ORDER BY dead_lettered_at DESC, id DESC
LIMIT $1`
	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead-letter signals: %w", err)
	}
	defer rows.Close()
	out := make([]StoredSignal, 0)
	for rows.Next() {
		st, err := scanPrioritySignalRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

func (s *SQLStore) ReplayDeadLetterSignal(ctx context.Context, seq int64, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	res, err := s.db.ExecContext(ctx, `
UPDATE signals
SET dead_lettered_at = NULL,
    attempts = 0,
    last_error = '',
    lease_owner = '',
    lease_expires_at = NULL,
    available_at = $2
WHERE id = $1 AND dead_lettered_at IS NOT NULL`, seq, now.UTC())
	if err != nil {
		return fmt.Errorf("replay dead-letter signal %d: %w", seq, err)
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return fmt.Errorf("%w: dead-letter signal seq %d", ErrNotFound, seq)
	}
	return nil
}

func (s *SQLStore) RequestTaskCancel(ctx context.Context, taskID string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE tasks SET cancel_requested_at = $2, updated_at = $2 WHERE id = $1`,
		taskID, now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("request cancel task %s: %w", taskID, err)
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return fmt.Errorf("%w: task %s", ErrNotFound, taskID)
	}
	return nil
}

type priorityRowScanner interface {
	Scan(dest ...any) error
}

func scanPrioritySignalRow(row priorityRowScanner) (StoredSignal, error) {
	var (
		st             StoredSignal
		replyRaw       sql.NullString
		payloadRaw     string
		processedAt    sql.NullTime
		leaseExpiresAt sql.NullTime
		deadLetteredAt sql.NullTime
		isDirect       sql.NullBool
	)
	err := row.Scan(
		&st.Seq,
		&st.Signal.SchemaVersion,
		&st.Signal.Source,
		&st.Signal.EventID,
		&st.Signal.EmittedAt,
		&st.Signal.Actor,
		&replyRaw,
		&st.Signal.Kind,
		&payloadRaw,
		&st.ReceivedAt,
		&processedAt,
		&st.DecisionTaskID,
		&st.Priority,
		&st.Lane,
		&st.Signal.Provider,
		&st.Signal.AccountID,
		&st.Signal.ConversationID,
		&st.Signal.ThreadID,
		&st.Signal.ReplyToID,
		&st.Signal.EventKind,
		&isDirect,
		&st.AvailableAt,
		&st.LeaseOwner,
		&leaseExpiresAt,
		&st.Attempts,
		&st.MaxAttempts,
		&st.LastError,
		&deadLetteredAt,
	)
	if err != nil {
		return StoredSignal{}, err
	}
	if replyRaw.Valid && replyRaw.String != "" {
		var rt contracts.ReplyTarget
		if err := json.Unmarshal([]byte(replyRaw.String), &rt); err != nil {
			return StoredSignal{}, fmt.Errorf("unmarshal signal reply_target: %w", err)
		}
		st.Signal.ReplyTarget = &rt
	}
	if isDirect.Valid {
		st.Signal.IsDirect = &isDirect.Bool
	}
	st.Signal.Payload = json.RawMessage(payloadRaw)
	p := st.Priority
	st.Signal.Priority = &p
	st.Signal.Lane = st.Lane
	if processedAt.Valid {
		ts := processedAt.Time
		st.ProcessedAt = &ts
	}
	if leaseExpiresAt.Valid {
		ts := leaseExpiresAt.Time
		st.LeaseExpiresAt = &ts
	}
	if deadLetteredAt.Valid {
		ts := deadLetteredAt.Time
		st.DeadLetteredAt = &ts
	}
	return st, nil
}
