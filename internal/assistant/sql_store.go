package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// SQLStore implements Store against PostgreSQL using standard database/sql.
// Callers inject any stdlib-compatible Postgres *sql.DB (such as pgx/v5/stdlib).
type SQLStore struct {
	db *sql.DB
}

// NewSQLStore wraps an initialized PostgreSQL *sql.DB connection pool.
func NewSQLStore(db *sql.DB) (*SQLStore, error) {
	if db == nil {
		return nil, errors.New("sql db is required")
	}
	return &SQLStore{db: db}, nil
}

func signalInsertArgs(sig contracts.Signal) ([]any, error) {
	var replyJSON any
	if sig.ReplyTarget != nil {
		b, err := json.Marshal(sig.ReplyTarget)
		if err != nil {
			return nil, fmt.Errorf("marshal reply_target: %w", err)
		}
		replyJSON = string(b)
	}

	return []any{
		sig.SchemaVersion,
		sig.Source,
		sig.EventID,
		sig.EmittedAt.UTC(),
		sig.Actor,
		replyJSON,
		sig.Kind,
		string(sig.Payload),
	}, nil
}

func (s *SQLStore) IngestSignal(ctx context.Context, sig contracts.Signal) (bool, error) {
	if err := normalizeSignal(&sig); err != nil {
		return false, err
	}
	args, err := prioritySignalInsertArgs(sig)
	if err != nil {
		return false, err
	}
	var seq int64
	err = s.db.QueryRowContext(ctx, insertPrioritySignalSQL, args...).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ingest signal (%s, %s): %w", sig.Source, sig.EventID, err)
	}
	return true, nil
}

const signalHistoryColumns = `id, schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
       received_at, processed_at, decision_task_id, provider, account_id, conversation_id, lane, event_kind, is_direct`

func (s *SQLStore) ListUnprocessedSignals(ctx context.Context, limit int) ([]StoredSignal, error) {
	if limit <= 0 {
		limit = 100
	}
	const q = `
SELECT ` + signalHistoryColumns + `
FROM signals
WHERE processed_at IS NULL
ORDER BY id ASC
LIMIT $1`

	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("list unprocessed signals: %w", err)
	}
	return readSignalRows(rows)
}

func readSignalRows(rows *sql.Rows) ([]StoredSignal, error) {
	defer rows.Close()

	out := make([]StoredSignal, 0)
	for rows.Next() {
		var (
			st          StoredSignal
			replyRaw    sql.NullString
			payloadRaw  string
			processedAt sql.NullTime
			isDirect    sql.NullBool
		)
		if err := rows.Scan(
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
			&st.Signal.Provider,
			&st.Signal.AccountID,
			&st.Signal.ConversationID,
			&st.Signal.Lane,
			&st.Signal.EventKind,
			&isDirect,
		); err != nil {
			return nil, fmt.Errorf("scan signal: %w", err)
		}
		if replyRaw.Valid && replyRaw.String != "" {
			var rt contracts.ReplyTarget
			if err := json.Unmarshal([]byte(replyRaw.String), &rt); err != nil {
				return nil, fmt.Errorf("unmarshal signal reply_target: %w", err)
			}
			st.Signal.ReplyTarget = &rt
		}
		st.Signal.Payload = json.RawMessage(payloadRaw)
		if isDirect.Valid {
			st.Signal.IsDirect = &isDirect.Bool
		}
		if processedAt.Valid {
			ts := processedAt.Time
			st.ProcessedAt = &ts
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate signals: %w", err)
	}
	return out, nil
}

func (s *SQLStore) CommitDecision(ctx context.Context, commit DecisionCommit) (bool, error) {
	if commit.SignalSource == "" || commit.SignalEventID == "" {
		return false, errors.New("commit requires signal_source and signal_event_id")
	}
	now := commit.CommittedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin decision tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var processedAt sql.NullTime
	err = tx.QueryRowContext(
		ctx,
		`SELECT processed_at FROM signals WHERE source = $1 AND event_id = $2 FOR UPDATE`,
		commit.SignalSource, commit.SignalEventID,
	).Scan(&processedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w: signal (%s, %s)", ErrNotFound, commit.SignalSource, commit.SignalEventID)
	}
	if err != nil {
		return false, fmt.Errorf("lock signal: %w", err)
	}
	if processedAt.Valid {
		return false, nil
	}

	decisionTaskID := ""
	if commit.Task != nil {
		decisionTaskID = commit.Task.ID
	}
	updates, err := commit.updates()
	if err != nil {
		return false, err
	}
	for _, u := range updates {
		if u.IsNewTask {
			if err := validateTransitionChain(contracts.TaskNew, true, commit.eventsFor(u.Task.ID), u.Task.Status); err != nil {
				return false, err
			}
			continue
		}
		var currentStatus string
		err := tx.QueryRowContext(
			ctx,
			`SELECT status FROM tasks WHERE id = $1 FOR UPDATE`,
			u.Task.ID,
		).Scan(&currentStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: task %q", ErrNotFound, u.Task.ID)
		}
		if err != nil {
			return false, fmt.Errorf("lock task %q: %w", u.Task.ID, err)
		}
		if err := validateTransitionChain(contracts.TaskStatus(currentStatus), false, commit.eventsFor(u.Task.ID), u.Task.Status); err != nil {
			return false, err
		}
	}
	for _, u := range updates {
		if err := upsertTaskWithMetadataTx(ctx, tx, u.Task, u.IsNewTask, commit.eventsFor(u.Task.ID), now); err != nil {
			return false, err
		}
	}

	for _, ev := range commit.Events {
		evTime := ev.CreatedAt
		if evTime.IsZero() {
			evTime = now
		}
		_, err := tx.ExecContext(
			ctx,
			`INSERT INTO task_events (id, task_id, signal_source, signal_event_id, from_status, to_status, rationale, created_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			ev.ID, ev.TaskID, ev.SignalSource, ev.SignalEventID, string(ev.FromStatus), string(ev.ToStatus), ev.Rationale, evTime.UTC(),
		)
		if err != nil {
			return false, fmt.Errorf("insert task_event %q: %w", ev.ID, err)
		}
	}

	for _, act := range commit.OutboxActions {
		if act.ActionID == "" || act.TaskID == "" || act.Consumer == "" {
			return false, errors.New("outbox action requires action_id, task_id, and consumer")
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
			return false, fmt.Errorf("insert outbox_action %q: %w", act.ActionID, err)
		}
	}

	_, err = tx.ExecContext(
		ctx,
		`UPDATE signals SET processed_at = $1, decision_task_id = $2 WHERE source = $3 AND event_id = $4`,
		now.UTC(), decisionTaskID, commit.SignalSource, commit.SignalEventID,
	)
	if err != nil {
		return false, fmt.Errorf("mark signal processed: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit decision tx: %w", err)
	}
	return true, nil
}

const taskSelectColumns = `id, title, status, origin_channel, summary, conversation_id, turn_id, revision, superseded_by, cancel_requested_at, pool, domain, approval_binding, issue_draft, created_at, updated_at`

func scanTaskRow(scan func(dest ...any) error) (contracts.Task, error) {
	var (
		t          contracts.Task
		status     string
		originRaw  sql.NullString
		convID     sql.NullString
		turnID     sql.NullInt64
		revision   sql.NullInt64
		superseded sql.NullString
		cancelAt   sql.NullTime
		pool       sql.NullString
		domain     sql.NullString
		draftRaw   sql.NullString
		bindingRaw sql.NullString
	)
	if err := scan(
		&t.ID, &t.Title, &status, &originRaw, &t.Summary,
		&convID, &turnID, &revision, &superseded, &cancelAt, &pool, &domain, &bindingRaw, &draftRaw,
		&t.CreatedAt, &t.UpdatedAt,
	); err != nil {
		return contracts.Task{}, err
	}
	t.Status = contracts.TaskStatus(status)
	// Engine-generated child IDs retain ancestry with the original tasks schema.
	if i := strings.LastIndex(t.ID, childIDSeparator+"task-"); i >= 0 {
		t.ParentTaskID = t.ID[:i]
	}
	if originRaw.Valid && originRaw.String != "" {
		var rt contracts.ReplyTarget
		if err := json.Unmarshal([]byte(originRaw.String), &rt); err != nil {
			return contracts.Task{}, fmt.Errorf("unmarshal origin_channel: %w", err)
		}
		t.OriginChannel = &rt
	}
	t.ConversationID = convID.String
	t.TurnID = turnID.Int64
	if revision.Valid {
		t.Revision = int(revision.Int64)
	}
	t.SupersededBy = superseded.String
	if cancelAt.Valid {
		ts := cancelAt.Time
		t.CancelRequestedAt = &ts
	}
	t.Pool = pool.String
	t.Domain = contracts.Domain(strings.TrimSpace(domain.String))
	if draftRaw.Valid {
		if err := json.Unmarshal([]byte(draftRaw.String), &t.IssueDraft); err != nil {
			return contracts.Task{}, fmt.Errorf("unmarshal issue draft: %w", err)
		}
	}
	if bindingRaw.Valid && strings.TrimSpace(bindingRaw.String) != "" {
		var ab contracts.ApprovalBinding
		if err := json.Unmarshal([]byte(bindingRaw.String), &ab); err != nil {
			return contracts.Task{}, fmt.Errorf("unmarshal approval_binding: %w", err)
		}
		t.ApprovalBinding = &ab
	}
	return t, nil
}

func (s *SQLStore) GetTask(ctx context.Context, taskID string) (*contracts.Task, error) {
	const q = `SELECT ` + taskSelectColumns + ` FROM tasks WHERE id = $1`
	t, err := scanTaskRow(s.db.QueryRowContext(ctx, q, taskID).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get task %q: %w", taskID, err)
	}
	return &t, nil
}

func (s *SQLStore) ListTaskAckCandidateIDs(ctx context.Context, after string, limit int) ([]string, error) {
	const query = `SELECT id FROM tasks WHERE status IN ('completed', 'cancelled') AND id > $1 ORDER BY id LIMIT $2`
	rows, err := s.db.QueryContext(ctx, query, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *SQLStore) ListTasks(ctx context.Context, filter TaskFilter) ([]contracts.Task, error) {
	q := "SELECT " + taskSelectColumns + " FROM tasks"
	var predicates []string
	var args []any
	if filter.Status != "" {
		predicates = append(predicates, "status = $1")
		args = append(args, string(filter.Status))
	}
	if filter.ConversationID != "" {
		args = append(args, filter.ConversationID)
		predicates = append(predicates, fmt.Sprintf("conversation_id = $%d", len(args)))
	}
	if filter.ExcludeTerminal {
		predicates = append(predicates, "status NOT IN ('completed', 'failed', 'cancelled')")
	}
	if filter.ParentTaskID != "" {
		// Strip exactly one generated child suffix so nested children stay distinct.
		args = append(args, filter.ParentTaskID+childIDSeparator+"task-")
		predicates = append(predicates, fmt.Sprintf("left(id, -16) = $%d", len(args)))
	}
	if len(predicates) > 0 {
		q += " WHERE " + strings.Join(predicates, " AND ")
	}
	q += " ORDER BY updated_at DESC, id"
	if filter.Limit > 0 {
		args = append(args, filter.Limit)
		q += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	out := make([]contracts.Task, 0)
	for rows.Next() {
		t, err := scanTaskRow(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tasks: %w", err)
	}
	return out, nil
}

func (s *SQLStore) ListTaskEvents(ctx context.Context, taskID string) ([]contracts.TaskEvent, error) {
	const q = `
SELECT id, task_id, signal_source, signal_event_id, from_status, to_status, rationale, created_at
FROM task_events
WHERE task_id = $1
ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, q, taskID)
	if err != nil {
		return nil, fmt.Errorf("list task events: %w", err)
	}
	defer rows.Close()

	out := make([]contracts.TaskEvent, 0)
	for rows.Next() {
		var (
			ev         contracts.TaskEvent
			fromStatus string
			toStatus   string
		)
		if err := rows.Scan(
			&ev.ID, &ev.TaskID, &ev.SignalSource, &ev.SignalEventID,
			&fromStatus, &toStatus, &ev.Rationale, &ev.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan task_event: %w", err)
		}
		ev.FromStatus = contracts.TaskStatus(fromStatus)
		ev.ToStatus = contracts.TaskStatus(toStatus)
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task_events: %w", err)
	}
	return out, nil
}

func (s *SQLStore) ListOutboxByTask(ctx context.Context, taskID string) ([]contracts.OutboxAction, error) {
	const q = `
SELECT action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at, delivered_at
FROM outbox_actions
WHERE task_id = $1
ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, q, taskID)
	if err != nil {
		return nil, fmt.Errorf("list outbox by task: %w", err)
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (s *SQLStore) GetOutboxAction(ctx context.Context, actionID string) (*contracts.OutboxAction, error) {
	const q = `
SELECT action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at, delivered_at
FROM outbox_actions
WHERE action_id = $1`

	var (
		a           contracts.OutboxAction
		payloadRaw  string
		status      string
		deliveredAt sql.NullTime
	)
	err := s.db.QueryRowContext(ctx, q, actionID).Scan(
		&a.ActionID, &a.TaskID, &a.Consumer, &a.Operation, &payloadRaw,
		&status, &a.Attempts, &a.LastError, &a.CreatedAt, &deliveredAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get outbox action %q: %w", actionID, err)
	}
	a.Payload = json.RawMessage(payloadRaw)
	a.Status = contracts.OutboxStatus(status)
	if deliveredAt.Valid {
		ts := deliveredAt.Time
		a.DeliveredAt = &ts
	}
	return &a, nil
}

func (s *SQLStore) ClaimPendingOutbox(ctx context.Context, limit int) ([]contracts.OutboxAction, error) {
	if limit <= 0 {
		limit = 50
	}
	const q = `
SELECT action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at, delivered_at
FROM outbox_actions
WHERE status = 'pending'
ORDER BY created_at ASC
LIMIT $1`

	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("claim pending outbox: %w", err)
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (s *SQLStore) MarkOutboxUncertain(ctx context.Context, actionID string, _ time.Time) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE outbox_actions SET status='uncertain', attempts=attempts+1 WHERE action_id=$1 AND status='pending'`, actionID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return count == 1, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE proactive_turns SET status='uncertain' WHERE outbox_action_id=$1 AND status='pending'`, actionID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SQLStore) RevertOutboxPending(ctx context.Context, actionID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// Rotate deferred actions (e.g. quiet-hours replies) to the back of the pending queue
	// so a burst of deferred replies cannot head-of-line block urgent replies or backend work.
	if _, err := tx.ExecContext(ctx, `UPDATE outbox_actions SET status='pending', attempts=CASE WHEN attempts > 0 THEN attempts-1 ELSE 0 END, created_at=CASE WHEN created_at < $2 THEN $2 ELSE created_at END WHERE action_id=$1 AND status='uncertain'`, actionID, time.Now().UTC()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE proactive_turns SET status='pending' WHERE outbox_action_id=$1 AND status='uncertain'`, actionID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLStore) AckOutboxDropped(ctx context.Context, actionID string, droppedAt time.Time) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin outbox drop: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if droppedAt.IsZero() {
		droppedAt = time.Now().UTC()
	}
	res, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_actions SET status = 'dropped', attempts = attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END, last_error = '', delivered_at = $1 WHERE action_id = $2 AND status IN ('pending','uncertain')`,
		droppedAt.UTC(), actionID,
	)
	if err != nil {
		return false, fmt.Errorf("drop outbox %q: %w", actionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM outbox_actions WHERE action_id = $1`, actionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		if err != nil {
			return false, err
		}
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE proactive_turns SET status = 'dropped_quiet' WHERE outbox_action_id = $1 AND status IN ('pending','uncertain')`, actionID); err != nil {
		return false, fmt.Errorf("mark proactive_turn dropped for %q: %w", actionID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SQLStore) AckOutbox(ctx context.Context, actionID string, deliveredAt time.Time) error {
	_, err := s.AckOutboxWithResult(ctx, actionID, deliveredAt, nil)
	return err
}

func (s *SQLStore) AckOutboxWithResult(ctx context.Context, actionID string, deliveredAt time.Time, resultSignal *contracts.Signal) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin outbox acknowledgement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if deliveredAt.IsZero() {
		deliveredAt = time.Now().UTC()
	}
	res, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_actions SET status = 'delivered', attempts = attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END, last_error = '', delivered_at = $1 WHERE action_id = $2 AND status IN ('pending','uncertain')`,
		deliveredAt.UTC(), actionID,
	)
	if err != nil {
		return false, fmt.Errorf("ack outbox %q: %w", actionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count acknowledged outbox rows: %w", err)
	}
	if n == 0 {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM outbox_actions WHERE action_id = $1`, actionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		if err != nil {
			return false, fmt.Errorf("check outbox action %q: %w", actionID, err)
		}
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE proactive_turns SET status = 'delivered', delivered_at = COALESCE(delivered_at, $1) WHERE outbox_action_id = $2 AND status IN ('pending','uncertain')`, deliveredAt.UTC(), actionID); err != nil {
		return false, fmt.Errorf("mark proactive_turn delivered for %q: %w", actionID, err)
	}
	if resultSignal != nil {
		sig := *resultSignal
		if err := normalizeResultSignal(&sig); err != nil {
			return false, err
		}
		args, err := prioritySignalInsertArgs(sig)
		if err != nil {
			return false, err
		}
		const insertResultSignalSQL = `
INSERT INTO signals (
    schema_version, source, event_id, emitted_at, actor, reply_target, kind, payload,
    priority, lane, provider, account_id, conversation_id, thread_id, reply_to_id, event_kind, is_direct
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
ON CONFLICT (source, event_id) DO NOTHING`
		if _, err := tx.ExecContext(ctx, insertResultSignalSQL, args...); err != nil {
			return false, fmt.Errorf("ingest consumer_result signal for %q: %w", actionID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SQLStore) AckPersonalOutbox(ctx context.Context, actionID, taskID, resultStatus string, deliveredAt time.Time) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin personal outbox acknowledgement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if deliveredAt.IsZero() {
		deliveredAt = time.Now().UTC()
	}
	ts := deliveredAt.UTC()
	res, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_actions SET status = 'delivered', attempts = attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END, last_error = '', delivered_at = $1 WHERE action_id = $2 AND status IN ('pending','uncertain')`,
		ts, actionID,
	)
	if err != nil {
		return false, fmt.Errorf("ack personal outbox %q: %w", actionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count acknowledged personal outbox rows: %w", err)
	}
	if n == 0 {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM outbox_actions WHERE action_id = $1`, actionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		if err != nil {
			return false, fmt.Errorf("check personal outbox action %q: %w", actionID, err)
		}
		return false, nil
	}

	target, rationale := personalTerminalTaskStatus(resultStatus)
	if target != "" && taskID != "" {
		var pendingOther int
		if err := tx.QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM outbox_actions WHERE task_id = $1 AND action_id <> $2 AND consumer NOT LIKE 'reply.%' AND status IN ('pending','uncertain')`,
			taskID, actionID,
		).Scan(&pendingOther); err != nil {
			return false, fmt.Errorf("check sibling personal outbox actions for %q: %w", taskID, err)
		}
		if pendingOther == 0 {
			var statusStr string
			var rev int
			err := tx.QueryRowContext(ctx, `SELECT status, revision FROM tasks WHERE id = $1 FOR UPDATE`, taskID).Scan(&statusStr, &rev)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return false, fmt.Errorf("lock personal task %q: %w", taskID, err)
			}
			if err == nil {
				cur := contracts.TaskStatus(statusStr)
				if cur == contracts.TaskWaitingConsumer || cur == contracts.TaskActive || cur == contracts.TaskWaitingWorker {
					var steps []contracts.TaskEvent
					if target == contracts.TaskCompleted && cur != contracts.TaskActive && contracts.ValidTaskTransition(cur, contracts.TaskActive) {
						steps = append(steps, contracts.TaskEvent{
							ID:            "ev-personal-" + actionID + "-active",
							TaskID:        taskID,
							SignalSource:  "personal:dispatcher",
							SignalEventID: actionID,
							FromStatus:    cur,
							ToStatus:      contracts.TaskActive,
							Rationale:     rationale,
							CreatedAt:     ts,
						})
						cur = contracts.TaskActive
					}
					if contracts.ValidTaskTransition(cur, target) {
						steps = append(steps, contracts.TaskEvent{
							ID:            "ev-personal-" + actionID + "-terminal",
							TaskID:        taskID,
							SignalSource:  "personal:dispatcher",
							SignalEventID: actionID,
							FromStatus:    cur,
							ToStatus:      target,
							Rationale:     rationale,
							CreatedAt:     ts,
						})
						for _, ev := range steps {
							if _, err := tx.ExecContext(
								ctx,
								`INSERT INTO task_events (id, task_id, signal_source, signal_event_id, from_status, to_status, rationale, created_at)
								 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (id) DO NOTHING`,
								ev.ID, ev.TaskID, ev.SignalSource, ev.SignalEventID, string(ev.FromStatus), string(ev.ToStatus), ev.Rationale, ev.CreatedAt,
							); err != nil {
								return false, fmt.Errorf("insert personal task_event %q: %w", ev.ID, err)
							}
						}
						if _, err := tx.ExecContext(
							ctx,
							`UPDATE tasks SET status = $2, domain = $3, revision = $4, updated_at = $5 WHERE id = $1`,
							taskID, string(target), string(contracts.DomainPersonal), rev+1, ts,
						); err != nil {
							return false, fmt.Errorf("update personal task %q: %w", taskID, err)
						}
					}
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SQLStore) FailOutbox(ctx context.Context, actionID string, errMsg string, maxAttempts int) error {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin outbox failure: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_actions
		 SET attempts = attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END,
		     last_error = $1,
		     status = CASE WHEN attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END >= $2 THEN 'failed' ELSE 'pending' END
		 WHERE action_id = $3 AND status IN ('pending','uncertain')`,
		errMsg, maxAttempts, actionID,
	)
	if err != nil {
		return fmt.Errorf("fail outbox %q: %w", actionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("count failed outbox rows: %w", err)
	}
	if n == 0 {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM outbox_actions WHERE action_id = $1`, actionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("check outbox action %q: %w", actionID, err)
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE proactive_turns SET status = 'failed' WHERE outbox_action_id = $1 AND status IN ('pending','uncertain')
		 AND EXISTS (SELECT 1 FROM outbox_actions WHERE action_id = $1 AND status = 'failed')`,
		actionID,
	); err != nil {
		return fmt.Errorf("mark proactive_turn failed for %q: %w", actionID, err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}

func scanOutboxRows(rows *sql.Rows) ([]contracts.OutboxAction, error) {
	out := make([]contracts.OutboxAction, 0)
	for rows.Next() {
		var (
			a           contracts.OutboxAction
			payloadRaw  string
			status      string
			deliveredAt sql.NullTime
		)
		if err := rows.Scan(
			&a.ActionID, &a.TaskID, &a.Consumer, &a.Operation, &payloadRaw,
			&status, &a.Attempts, &a.LastError, &a.CreatedAt, &deliveredAt,
		); err != nil {
			return nil, fmt.Errorf("scan outbox_action: %w", err)
		}
		a.Payload = json.RawMessage(payloadRaw)
		a.Status = contracts.OutboxStatus(status)
		if deliveredAt.Valid {
			ts := deliveredAt.Time
			a.DeliveredAt = &ts
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox_actions: %w", err)
	}
	return out, nil
}
