package assistant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// fakePGDriver is a minimal stdlib-only database/sql/driver verifying SQLStore SQL flows offline.
type fakePGState struct {
	mu          sync.Mutex
	nextSigID   int64
	signals     map[string]*fakeSignalRow
	tasks       map[string]*fakeTaskRow
	taskEvents  []fakeEventRow
	outbox      map[string]*fakeOutboxRow
	committedTx int
	rolledBack  int
	txs         []*fakePGTx
	insertError error
}

type fakeSignalRow struct {
	id          int64
	source      string
	eventID     string
	processedAt *time.Time
	taskID      string
}

type fakeTaskRow struct {
	id                string
	title             string
	status            string
	origin            string
	summary           string
	conversationID    string
	turnID            int64
	revision          int64
	supersededBy      string
	cancelRequestedAt *time.Time
	pool              string
	domain            string
	issueDraft        driver.Value
	approvalBinding   string
	createdAt         time.Time
	updatedAt         time.Time
}

type fakeEventRow struct {
	id, taskID, source, eventID, from, to, rationale string
	createdAt                                        time.Time
}

type fakeOutboxRow struct {
	actionID, taskID, consumer, operation, payload, status, lastError string
	attempts                                                          int
	createdAt                                                         time.Time
	deliveredAt                                                       *time.Time
}

type fakePGDriver struct{ state *fakePGState }

func (d *fakePGDriver) Connect(context.Context) (driver.Conn, error) { return d.Open("") }
func (d *fakePGDriver) Driver() driver.Driver                        { return d }

type fakePGConn struct {
	state *fakePGState
	tx    *fakePGTx
}

type fakePGTx struct {
	conn   *fakePGConn
	writes []string
	ack    *fakeOutboxRow
	signal *fakeSignalRow
}

func (d *fakePGDriver) Open(_ string) (driver.Conn, error) {
	return &fakePGConn{state: d.state}, nil
}

func (c *fakePGConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not implemented") }
func (c *fakePGConn) Close() error                        { return nil }

func (c *fakePGConn) Begin() (driver.Tx, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.tx = &fakePGTx{conn: c}
	c.state.txs = append(c.state.txs, c.tx)
	return c.tx, nil
}

func (c *fakePGConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c.Begin()
}

func (t *fakePGTx) Commit() error {
	state := t.conn.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if t.ack != nil {
		state.outbox[t.ack.actionID] = t.ack
	}
	if t.signal != nil {
		key := t.signal.source + "|" + t.signal.eventID
		state.signals[key] = t.signal
	}
	state.committedTx++
	t.conn.tx = nil
	return nil
}

func (t *fakePGTx) Rollback() error {
	state := t.conn.state
	state.mu.Lock()
	defer state.mu.Unlock()
	state.rolledBack++
	t.conn.tx = nil
	return nil
}

type fakeRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func (c *fakePGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.TrimSpace(query)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	taskCols := []string{
		"id", "title", "status", "origin_channel", "summary",
		"conversation_id", "turn_id", "revision", "superseded_by", "cancel_requested_at", "pool", "domain", "approval_binding", "issue_draft",
		"created_at", "updated_at",
	}
	switch {
	case q == "SELECT id, title, status, origin_channel, summary, conversation_id, turn_id, revision, superseded_by, cancel_requested_at, pool, domain, approval_binding, issue_draft, created_at, updated_at FROM tasks WHERE status NOT IN ('completed', 'failed', 'cancelled') ORDER BY updated_at DESC, id LIMIT $1" && len(args) == 1 && args[0].Value == int64(50):
		rows := &fakeRows{cols: taskCols}
		for _, t := range c.state.tasks {
			switch t.status {
			case "failed", "cancelled", "completed":
				continue
			}
			var origin, cancelAt, binding driver.Value
			if t.origin != "" {
				origin = t.origin
			}
			if t.cancelRequestedAt != nil {
				cancelAt = *t.cancelRequestedAt
			}
			if t.approvalBinding != "" {
				binding = t.approvalBinding
			}
			rows.data = append(rows.data, []driver.Value{
				t.id, t.title, t.status, origin, t.summary,
				t.conversationID, t.turnID, t.revision, t.supersededBy, cancelAt, t.pool, t.domain, binding, t.issueDraft,
				t.createdAt, t.updatedAt,
			})
		}
		return rows, nil
	case q == "SELECT 1 FROM outbox_actions WHERE action_id = $1":
		if c.tx == nil {
			return nil, errors.New("outbox existence check requires a transaction")
		}
		rows := &fakeRows{cols: []string{"exists"}}
		if _, ok := c.state.outbox[args[0].Value.(string)]; ok {
			rows.data = [][]driver.Value{{int64(1)}}
		}
		return rows, nil

	case strings.HasPrefix(q, "INSERT INTO signals"):
		source := args[1].Value.(string)
		eventID := args[2].Value.(string)
		key := source + "|" + eventID
		if _, exists := c.state.signals[key]; exists {
			return &fakeRows{cols: []string{"id"}}, nil
		}
		c.state.nextSigID++
		c.state.signals[key] = &fakeSignalRow{id: c.state.nextSigID, source: source, eventID: eventID}
		return &fakeRows{cols: []string{"id"}, data: [][]driver.Value{{c.state.nextSigID}}}, nil

	case strings.HasPrefix(q, "SELECT processed_at FROM signals"):
		key := args[0].Value.(string) + "|" + args[1].Value.(string)
		row, ok := c.state.signals[key]
		if !ok {
			return &fakeRows{cols: []string{"processed_at"}}, nil
		}
		var val driver.Value
		if row.processedAt != nil {
			val = *row.processedAt
		}
		return &fakeRows{cols: []string{"processed_at"}, data: [][]driver.Value{{val}}}, nil

	case strings.HasPrefix(q, "SELECT id, title, status, origin_channel, summary, conversation_id, turn_id, revision, superseded_by, cancel_requested_at, pool, domain, approval_binding, issue_draft, created_at, updated_at FROM tasks WHERE id ="):
		id := args[0].Value.(string)
		t, ok := c.state.tasks[id]
		if !ok {
			return &fakeRows{cols: taskCols}, nil
		}
		var origin, cancelAt, binding driver.Value
		if t.origin != "" {
			origin = t.origin
		}
		if t.cancelRequestedAt != nil {
			cancelAt = *t.cancelRequestedAt
		}
		if t.approvalBinding != "" {
			binding = t.approvalBinding
		}
		return &fakeRows{
			cols: taskCols,
			data: [][]driver.Value{{
				t.id, t.title, t.status, origin, t.summary,
				t.conversationID, t.turnID, t.revision, t.supersededBy, cancelAt, t.pool, t.domain, binding, t.issueDraft,
				t.createdAt, t.updatedAt,
			}},
		}, nil

	case strings.HasPrefix(q, "SELECT action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at, delivered_at") && strings.Contains(q, "WHERE status = 'pending'"):
		rows := make([][]driver.Value, 0)
		for _, a := range c.state.outbox {
			if a.status != "pending" {
				continue
			}
			var del driver.Value
			if a.deliveredAt != nil {
				del = *a.deliveredAt
			}
			rows = append(rows, []driver.Value{a.actionID, a.taskID, a.consumer, a.operation, a.payload, a.status, int64(a.attempts), a.lastError, a.createdAt, del})
		}
		return &fakeRows{
			cols: []string{"action_id", "task_id", "consumer", "operation", "payload", "status", "attempts", "last_error", "created_at", "delivered_at"},
			data: rows,
		}, nil
	}
	return nil, errors.New("unexpected query in fakePGConn: " + q)
}

func (c *fakePGConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.TrimSpace(query)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	switch {
	case strings.HasPrefix(q, "INSERT INTO tasks"):
		origin := ""
		if args[3].Value != nil {
			origin = args[3].Value.(string)
		}
		c.state.tasks[args[0].Value.(string)] = &fakeTaskRow{
			id:        args[0].Value.(string),
			title:     args[1].Value.(string),
			status:    args[2].Value.(string),
			origin:    origin,
			summary:   args[4].Value.(string),
			revision:  1,
			createdAt: args[5].Value.(time.Time),
			updatedAt: args[6].Value.(time.Time),
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE tasks") && strings.Contains(q, "approval_binding"):
		id := args[0].Value.(string)
		if row, ok := c.state.tasks[id]; ok {
			row.conversationID = args[1].Value.(string)
			row.turnID = args[2].Value.(int64)
			row.revision = args[3].Value.(int64)
			row.supersededBy = args[4].Value.(string)
			if args[5].Value != nil {
				ts := args[5].Value.(time.Time)
				row.cancelRequestedAt = &ts
			}
			row.pool = args[6].Value.(string)
			if len(args) > 9 {
				if d, ok := args[9].Value.(string); ok && d != "" {
					row.domain = d
				}
			}
			row.issueDraft = args[8].Value
			if row.issueDraft != nil {
				row.approvalBinding = ""
			}
			if args[7].Value != nil {
				row.approvalBinding = args[7].Value.(string)
			}
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO task_events"):
		c.state.taskEvents = append(c.state.taskEvents, fakeEventRow{
			id:        args[0].Value.(string),
			taskID:    args[1].Value.(string),
			source:    args[2].Value.(string),
			eventID:   args[3].Value.(string),
			from:      args[4].Value.(string),
			to:        args[5].Value.(string),
			rationale: args[6].Value.(string),
			createdAt: args[7].Value.(time.Time),
		})
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO outbox_actions"):
		id := args[0].Value.(string)
		if _, dup := c.state.outbox[id]; !dup {
			c.state.outbox[id] = &fakeOutboxRow{
				actionID:  id,
				taskID:    args[1].Value.(string),
				consumer:  args[2].Value.(string),
				operation: args[3].Value.(string),
				payload:   args[4].Value.(string),
				status:    args[5].Value.(string),
				attempts:  int(args[6].Value.(int64)),
				lastError: args[7].Value.(string),
				createdAt: args[8].Value.(time.Time),
			}
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE signals SET processed_at"):
		ts := args[0].Value.(time.Time)
		key := args[2].Value.(string) + "|" + args[3].Value.(string)
		if row, ok := c.state.signals[key]; ok {
			row.processedAt = &ts
			row.taskID = args[1].Value.(string)
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE proactive_turns"):
		return driver.RowsAffected(0), nil

	case strings.HasPrefix(q, "UPDATE outbox_actions SET status = 'delivered'"):
		if c.tx != nil {
			c.tx.writes = append(c.tx.writes, "ack")
		}
		ts := args[0].Value.(time.Time)
		id := args[1].Value.(string)
		row, ok := c.state.outbox[id]
		if !ok || (strings.Contains(q, "AND status IN ('pending','uncertain')") && row.status != "pending" && row.status != "uncertain") {
			return driver.RowsAffected(0), nil
		}
		if c.tx != nil {
			pendingAck := *row
			c.tx.ack = &pendingAck
			row = c.tx.ack
		}
		row.status = "delivered"
		row.deliveredAt = &ts
		row.attempts++
		row.lastError = ""
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO signals"):
		if c.tx == nil {
			return nil, errors.New("signal exec requires a transaction")
		}
		c.tx.writes = append(c.tx.writes, "insert")
		if c.state.insertError != nil {
			return nil, c.state.insertError
		}
		source := args[1].Value.(string)
		eventID := args[2].Value.(string)
		c.tx.signal = &fakeSignalRow{source: source, eventID: eventID}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE outbox_actions"):
		if c.tx != nil {
			c.tx.writes = append(c.tx.writes, "fail")
		}
		errMsg := args[0].Value.(string)
		maxAtt := int(args[1].Value.(int64))
		id := args[2].Value.(string)
		row, ok := c.state.outbox[id]
		if !ok || (strings.Contains(q, "AND status IN ('pending','uncertain')") && row.status != "pending" && row.status != "uncertain") {
			return driver.RowsAffected(0), nil
		}
		if c.tx != nil {
			pendingFail := *row
			c.tx.ack = &pendingFail
			row = c.tx.ack
		}
		row.attempts++
		row.lastError = errMsg
		if row.attempts >= maxAtt {
			row.status = "failed"
		}
		return driver.RowsAffected(1), nil
	}
	return nil, errors.New("unexpected exec in fakePGConn: " + q)
}

func TestSQLStoreAckOutboxWithResultAtomic(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	signal := contracts.Signal{Source: "dagu", EventID: "action:succeeded", Kind: "consumer_result"}
	invalidSignal := contracts.Signal{Source: "dagu", EventID: "action:bad", Payload: json.RawMessage("{")}
	insertError := errors.New("injected signal insert failure")
	for _, tc := range []struct {
		name        string
		actionID    string
		sig         contracts.Signal
		insertError error
		wantError   error
		wantAnyErr  bool
		writes      string
	}{
		{name: "commit", actionID: "action", sig: signal, writes: "ack,insert"},
		{name: "insert failure", actionID: "action", sig: signal, insertError: insertError, wantError: insertError, writes: "ack,insert"},
		{name: "invalid signal rolls back ack", actionID: "action", sig: invalidSignal, wantAnyErr: true, writes: "ack"},
		{name: "missing action", actionID: "missing", sig: signal, wantError: assistant.ErrNotFound, writes: "ack"},
		{name: "missing action with invalid signal", actionID: "missing", sig: invalidSignal, wantError: assistant.ErrNotFound, writes: "ack"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &fakePGState{
				outbox: map[string]*fakeOutboxRow{
					"action": {actionID: "action", status: "pending"},
				},
				signals:     make(map[string]*fakeSignalRow),
				insertError: tc.insertError,
			}
			db := sql.OpenDB(&fakePGDriver{state: state})
			defer db.Close()
			store, err := assistant.NewSQLStore(db)
			if err != nil {
				t.Fatal(err)
			}
			acked, err := store.AckOutboxWithResult(ctx, tc.actionID, now, &tc.sig)
			expectErr := tc.wantError != nil || tc.wantAnyErr
			if expectErr {
				if acked || err == nil || (tc.wantError != nil && !errors.Is(err, tc.wantError)) {
					t.Fatalf("ack: acked=%v err=%v, want error %v", acked, err, tc.wantError)
				}
			} else if !acked || err != nil {
				t.Fatalf("ack: acked=%v err=%v", acked, err)
			}
			if len(state.txs) != 1 {
				t.Fatalf("transactions = %d, want 1", len(state.txs))
			}
			if writes := strings.Join(state.txs[0].writes, ","); writes != tc.writes {
				t.Fatalf("transaction writes = %q, want %q", writes, tc.writes)
			}
			action := state.outbox["action"]
			if !expectErr {
				if state.committedTx != 1 || state.rolledBack != 0 || action.status != "delivered" || action.attempts != 1 {
					t.Fatalf("commits=%d rollbacks=%d action=%+v", state.committedTx, state.rolledBack, action)
				}
			} else if state.committedTx != 0 || state.rolledBack != 1 || action.status != "pending" || action.attempts != 0 {
				t.Fatalf("commits=%d rollbacks=%d action=%+v", state.committedTx, state.rolledBack, action)
			}
			if expectErr {
				return
			}

			replay := contracts.Signal{Source: "dagu", EventID: "action:failed", Kind: "consumer_result"}
			if acked, err := store.AckOutboxWithResult(ctx, tc.actionID, now.Add(time.Hour), &replay); acked || err != nil {
				t.Fatalf("replay: acked=%v err=%v", acked, err)
			}
			if acked, err := store.AckOutboxWithResult(ctx, tc.actionID, now.Add(2*time.Hour), &invalidSignal); acked || err != nil {
				t.Fatalf("already-delivered invalid signal: acked=%v err=%v", acked, err)
			}
			if err := store.FailOutbox(ctx, tc.actionID, "stale failure", 1); err != nil {
				t.Fatalf("stale fail outbox: err=%v", err)
			}
			if err := store.FailOutbox(ctx, "missing", "stale failure", 1); !errors.Is(err, assistant.ErrNotFound) {
				t.Fatalf("missing fail outbox: err=%v, want ErrNotFound", err)
			}
			action = state.outbox["action"]
			if action.status != "delivered" || action.attempts != 1 || action.lastError != "" || action.deliveredAt == nil || !action.deliveredAt.Equal(now) {
				t.Fatalf("first acknowledgement changed: %+v", action)
			}
			if len(state.signals) != 1 || state.signals[signal.Source+"|"+signal.EventID] == nil {
				t.Fatalf("unexpected result signals: %v", state.signals)
			}
		})
	}
}

func TestSQLStoreTransactionalFlow(t *testing.T) {
	state := &fakePGState{
		signals: make(map[string]*fakeSignalRow),
		tasks:   make(map[string]*fakeTaskRow),
		outbox:  make(map[string]*fakeOutboxRow),
	}
	driverName := "fakepg_assistant_test"
	sql.Register(driverName, &fakePGDriver{state: state})

	db, err := sql.Open(driverName, "dsn://local-test")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer db.Close()

	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatalf("NewSQLStore failed: %v", err)
	}

	ctx := context.Background()
	sig := contracts.Signal{
		Source:  "telegram",
		EventID: "sql-ev-1",
		Kind:    "message",
		Payload: json.RawMessage(`{"text":"hello"}`),
	}

	inserted, err := store.IngestSignal(ctx, sig)
	if err != nil || !inserted {
		t.Fatalf("expected first insert true, got %v err=%v", inserted, err)
	}
	inserted2, err := store.IngestSignal(ctx, sig)
	if err != nil || inserted2 {
		t.Fatalf("expected duplicate insert false, got %v err=%v", inserted2, err)
	}

	now := time.Now().UTC()
	committed, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  "telegram",
		SignalEventID: "sql-ev-1",
		Task: &contracts.Task{
			ID:        "task-sql-1",
			Title:     "SQL Task",
			Status:    contracts.TaskWaitingConsumer,
			CreatedAt: now,
			UpdatedAt: now,
		},
		IsNewTask:       true,
		AdditionalTasks: []assistant.TaskCommitUpdate{{Task: &contracts.Task{ID: "finished", Status: contracts.TaskCompleted}, IsNewTask: true}},
		Events: []contracts.TaskEvent{
			{ID: "e1", TaskID: "task-sql-1", SignalSource: "telegram", SignalEventID: "sql-ev-1", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, Rationale: "start", CreatedAt: now},
			{ID: "e2", TaskID: "task-sql-1", SignalSource: "telegram", SignalEventID: "sql-ev-1", FromStatus: contracts.TaskActive, ToStatus: contracts.TaskWaitingConsumer, Rationale: "delegate", CreatedAt: now},
			{ID: "extra-active", TaskID: "finished", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive},
			{ID: "extra-done", TaskID: "finished", FromStatus: contracts.TaskActive, ToStatus: contracts.TaskCompleted},
		},
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-sql-1", TaskID: "task-sql-1", Consumer: "consumer.dagu", Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
		},
		CommittedAt: now,
	})
	if err != nil || !committed {
		t.Fatalf("CommitDecision failed: committed=%v err=%v", committed, err)
	}

	// Second CommitDecision for same signal must be an idempotent no-op.
	active, err := store.ListTasks(ctx, assistant.TaskFilter{ExcludeTerminal: true, Limit: 50})
	if err != nil || len(active) != 1 || active[0].ID != "task-sql-1" || state.tasks["finished"] == nil || state.committedTx != 1 {
		t.Fatalf("active=%v tasks=%v transactions=%d err=%v", active, state.tasks, state.committedTx, err)
	}
	committed2, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  "telegram",
		SignalEventID: "sql-ev-1",
	})
	if err != nil || committed2 {
		t.Fatalf("expected idempotent false on re-commit, got %v err=%v", committed2, err)
	}

	gotTask, err := store.GetTask(ctx, "task-sql-1")
	if err != nil || gotTask.Status != contracts.TaskWaitingConsumer {
		t.Fatalf("GetTask mismatch: %+v err=%v", gotTask, err)
	}

	pending, err := store.ClaimPendingOutbox(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].ActionID != "act-sql-1" {
		t.Fatalf("ClaimPendingOutbox mismatch: %+v err=%v", pending, err)
	}

	if err := store.FailOutbox(ctx, "act-sql-1", "transient error", 3); err != nil {
		t.Fatalf("FailOutbox failed: %v", err)
	}
	if err := store.AckOutbox(ctx, "act-sql-1", now); err != nil {
		t.Fatalf("AckOutbox failed: %v", err)
	}
	pendingAfter, err := store.ClaimPendingOutbox(ctx, 10)
	if err != nil || len(pendingAfter) != 0 {
		t.Fatalf("expected 0 pending after ack, got %d err=%v", len(pendingAfter), err)
	}
}

func TestMultiTaskCommitRejectsInvalidAdditionalTransition(t *testing.T) {
	ctx := context.Background()
	state := &fakePGState{signals: map[string]*fakeSignalRow{}, tasks: map[string]*fakeTaskRow{}}
	db := sql.OpenDB(&fakePGDriver{state: state})
	defer db.Close()
	sqlStore, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	for name, store := range map[string]assistant.Store{"sql": sqlStore, "memory": assistant.NewMemoryStore()} {
		t.Run(name, func(t *testing.T) {
			sig := contracts.Signal{Source: "test", EventID: "invalid-extra"}
			if _, err := store.IngestSignal(ctx, sig); err != nil {
				t.Fatal(err)
			}
			commit := assistant.DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, Task: &contracts.Task{ID: "first", Status: contracts.TaskNew}, IsNewTask: true,
				AdditionalTasks: []assistant.TaskCommitUpdate{{Task: &contracts.Task{ID: "second", Status: contracts.TaskCompleted}, IsNewTask: true}},
				Events:          []contracts.TaskEvent{{TaskID: "second", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskCompleted}}}
			if ok, err := store.CommitDecision(ctx, commit); ok || !errors.Is(err, assistant.ErrInvalidTransition) {
				t.Fatal(ok, err)
			}
			if _, err := store.GetTask(ctx, "first"); !errors.Is(err, assistant.ErrNotFound) {
				t.Fatal("primary task persisted", err)
			}
			commit.Events = nil
			commit.AdditionalTasks = nil
			if ok, err := store.CommitDecision(ctx, commit); !ok || err != nil {
				t.Fatal("retry failed", ok, err)
			}
		})
	}
}

func TestMigration001SchemaCompleteness(t *testing.T) {
	path := filepath.Join("..", "..", "migrations", "001_init.sql")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	sqlText := string(raw)
	requiredSnippets := []string{
		"CREATE TABLE IF NOT EXISTS signals",
		"UNIQUE (source, event_id)",
		"CREATE TABLE IF NOT EXISTS tasks",
		"CREATE TABLE IF NOT EXISTS task_events",
		"CREATE TABLE IF NOT EXISTS outbox_actions",
		"action_id    TEXT PRIMARY KEY",
		"CREATE TABLE IF NOT EXISTS memories",
		"TSVECTOR",
		"USING GIN (fts)",
		"CREATE TABLE IF NOT EXISTS dream_runs",
		"CREATE TABLE IF NOT EXISTS improvement_proposals",
	}
	for _, snippet := range requiredSnippets {
		if !strings.Contains(sqlText, snippet) {
			t.Errorf("001_init.sql missing required schema element: %q", snippet)
		}
	}
}
