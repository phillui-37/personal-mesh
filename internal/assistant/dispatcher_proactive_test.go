package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubResultConsumer struct {
	name   string
	res    *contracts.ConsumerResult
	err    error
	called int
}

func (s *stubResultConsumer) Name() string { return s.name }
func (s *stubResultConsumer) Dispatch(_ context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	s.called++
	if s.err != nil {
		return nil, s.err
	}
	if s.res != nil {
		cp := *s.res
		if cp.ActionID == "" {
			cp.ActionID = action.ActionID
		}
		if cp.TaskID == "" {
			cp.TaskID = action.TaskID
		}
		return &cp, nil
	}
	return &contracts.ConsumerResult{ActionID: action.ActionID, TaskID: action.TaskID, Status: "succeeded"}, nil
}

func TestDispatcher_QuietDropCommitsAtomicallyWithProactiveTurn(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "drop.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 17, 16, 0, 0, 0, time.UTC)
	if _, err := store.IngestSignal(ctx, contracts.Signal{
		Source: "proactive", EventID: "ev-1", EmittedAt: now, Kind: "proactive.chat",
	}); err != nil {
		t.Fatal(err)
	}
	rawIntent, _ := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1", ActionID: "act-pro-drop", TaskID: "task-pro-drop",
		Consumer: "reply.telegram", Operation: "send", Input: json.RawMessage(`{"channel":"telegram","address":"123","text":"hi","quiet_policy":"drop"}`),
	})
	if _, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource: "proactive", SignalEventID: "ev-1",
		Task:      &contracts.Task{ID: "task-pro-drop", Title: "proactive", Status: contracts.TaskCompleted, Pool: "proactive", CreatedAt: now, UpdatedAt: now},
		IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{{
			ActionID: "act-pro-drop", TaskID: "task-pro-drop", Consumer: "reply.telegram",
			Operation: "send", Payload: rawIntent, Status: contracts.OutboxPending, CreatedAt: now,
		}},
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO proactive_turns (id,task_id,outbox_action_id,owner_id,conversation_id,channel,kind,text,status,created_at) VALUES ('pro-1','task-pro-drop','act-pro-drop','owner1','telegram:bot:123','telegram','proactive_chat','hi','pending',$1)`, now); err != nil {
		t.Fatal(err)
	}

	disp := NewDispatcher(store, 3, nil)
	disp.nowFn = func() time.Time { return now }
	disp.Register(&stubResultConsumer{
		name: "reply.telegram",
		res:  &contracts.ConsumerResult{Status: "dropped", Summary: "dropped by quiet hours policy"},
	})
	delivered, err := disp.DispatchBatch(ctx, 10)
	if err != nil {
		t.Fatalf("DispatchBatch failed: %v", err)
	}
	if delivered != 0 {
		t.Fatalf("expected delivered=0 on dropped action, got %d", delivered)
	}

	act, err := store.GetOutboxAction(ctx, "act-pro-drop")
	if err != nil || act.Status != contracts.OutboxDropped {
		t.Fatalf("expected outbox status=dropped, got %+v err=%v", act, err)
	}
	var turnStatus string
	if err := db.QueryRowContext(ctx, `SELECT status FROM proactive_turns WHERE id='pro-1'`).Scan(&turnStatus); err != nil {
		t.Fatal(err)
	}
	if turnStatus != "dropped_quiet" {
		t.Fatalf("expected proactive_turns.status=dropped_quiet, got %q", turnStatus)
	}
}

func TestDispatcher_RejectsExpiredOrInvalidApprovalBindingBeforeConsumer(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	expired := now.Add(-1 * time.Minute)

	// 1. Expired approval binding fails closed before consumer runs.
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "gh", EventID: "e1", EmittedAt: now, Kind: "backend.job"}); err != nil {
		t.Fatal(err)
	}
	wiExp, _ := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1", ActionID: "act-exp", TaskID: "t-exp", Consumer: "consumer.github", Operation: "execute",
		Constraints:     contracts.ConsumerConstraints{DeadlineAt: &expired},
		ApprovalBinding: &contracts.ApprovalBinding{Action: "create_issue", PayloadSHA256: "abc", ExpiresAt: &expired},
		Input:           json.RawMessage(`{}`),
	})
	if _, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource: "gh", SignalEventID: "e1",
		Task:      &contracts.Task{ID: "t-exp", Title: "exp", Status: contracts.TaskActive, CreatedAt: now, UpdatedAt: now},
		IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{{
			ActionID: "act-exp", TaskID: "t-exp", Consumer: "consumer.github", Operation: "execute", Payload: wiExp, Status: contracts.OutboxPending, CreatedAt: now,
		}},
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Non-expired binding rejected by BindingRevalidator (e.g. policy/account changed).
	future := now.Add(time.Hour)
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "gh", EventID: "e2", EmittedAt: now, Kind: "backend.job"}); err != nil {
		t.Fatal(err)
	}
	wiRev, _ := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1", ActionID: "act-rev", TaskID: "t-rev", Consumer: "consumer.github", Operation: "execute",
		Constraints:     contracts.ConsumerConstraints{DeadlineAt: &future},
		ApprovalBinding: &contracts.ApprovalBinding{Action: "create_issue", PayloadSHA256: "abc", Account: "old-acct", ExpiresAt: &future},
		Input:           json.RawMessage(`{}`),
	})
	if _, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource: "gh", SignalEventID: "e2",
		Task:      &contracts.Task{ID: "t-rev", Title: "rev", Status: contracts.TaskActive, CreatedAt: now, UpdatedAt: now},
		IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{{
			ActionID: "act-rev", TaskID: "t-rev", Consumer: "consumer.github", Operation: "execute", Payload: wiRev, Status: contracts.OutboxPending, CreatedAt: now,
		}},
		CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	cons := &stubResultConsumer{name: "consumer.github"}
	disp := NewDispatcher(store, 5, nil)
	disp.nowFn = func() time.Time { return now }
	disp.BindingRevalidator = func(_ context.Context, _ contracts.OutboxAction, intent contracts.WorkIntent, _ time.Time) error {
		if intent.ApprovalBinding.Account == "old-acct" {
			return errors.New("account changed since approval")
		}
		return nil
	}
	disp.Register(cons)

	if _, err := disp.DispatchBatch(ctx, 10); err != nil {
		t.Fatalf("DispatchBatch failed: %v", err)
	}
	if cons.called != 0 {
		t.Fatalf("expected consumer never to be called for expired/revalidation-failed actions, got called=%d", cons.called)
	}
	for _, id := range []string{"act-exp", "act-rev"} {
		act, err := store.GetOutboxAction(ctx, id)
		if err != nil || act.Status != contracts.OutboxFailed {
			t.Fatalf("expected action %s to fail terminally, got %+v err=%v", id, act, err)
		}
	}
}
