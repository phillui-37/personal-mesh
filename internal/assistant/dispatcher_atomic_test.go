package assistant_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

type atomicResultStore struct {
	*assistant.MemoryStore
	rejectResult bool
}

func (s *atomicResultStore) AckOutboxWithResult(ctx context.Context, actionID string, deliveredAt time.Time, result *contracts.Signal) (bool, error) {
	if s.rejectResult && result != nil {
		invalid := *result
		invalid.Kind = ""
		result = &invalid
	}
	return s.MemoryStore.AckOutboxWithResult(ctx, actionID, deliveredAt, result)
}

type atomicResultConsumer struct {
	name   string
	result contracts.ConsumerResult
}

func (c *atomicResultConsumer) Name() string { return c.name }

func (c *atomicResultConsumer) Dispatch(context.Context, contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	return &c.result, nil
}

func TestConsumerResultAckAtomic(t *testing.T) {
	ctx := context.Background()
	newStore := func(t *testing.T, consumer, status string) (*atomicResultStore, *assistant.Dispatcher) {
		t.Helper()
		store := &atomicResultStore{MemoryStore: assistant.NewMemoryStore()}
		if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "input", Kind: "message"}); err != nil {
			t.Fatal(err)
		}
		committed, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource:  "test",
			SignalEventID: "input",
			OutboxActions: []contracts.OutboxAction{
				{ActionID: "action", TaskID: "task", Consumer: consumer},
			},
		})
		if err != nil || !committed {
			t.Fatalf("seed outbox: committed=%v err=%v", committed, err)
		}
		dispatcher := assistant.NewDispatcher(store, 5, nil)
		dispatcher.Register(&atomicResultConsumer{
			name:   consumer,
			result: contracts.ConsumerResult{Status: status, ExternalRunID: "run"},
		})
		return store, dispatcher
	}
	assertState := func(t *testing.T, store *atomicResultStore, status contracts.OutboxStatus, count int) []assistant.StoredSignal {
		t.Helper()
		action, err := store.GetOutboxAction(ctx, "action")
		if err != nil {
			t.Fatal(err)
		}
		if action.Status != status {
			t.Fatalf("action status = %s, want %s", action.Status, status)
		}
		if status == contracts.OutboxPending && (action.Attempts != 0 || action.DeliveredAt != nil || action.LastError != "") {
			t.Fatalf("pending action changed: %+v", action)
		}
		signals, err := store.ListUnprocessedSignals(ctx, 10)
		if err != nil || len(signals) != count {
			t.Fatalf("unprocessed signals = %v, err = %v, want %d signals", signals, err, count)
		}
		return signals
	}

	t.Run("failed write and retry", func(t *testing.T) {
		store, dispatcher := newStore(t, "dagu", "succeeded")
		store.rejectResult = true
		if delivered, err := dispatcher.DispatchBatch(ctx, 1); err == nil || delivered != 0 {
			t.Fatalf("failed dispatch: delivered=%d err=%v", delivered, err)
		}
		assertState(t, store, contracts.OutboxPending, 0)

		store.rejectResult = false
		if delivered, err := dispatcher.DispatchBatch(ctx, 1); err != nil || delivered != 1 {
			t.Fatalf("retry: delivered=%d err=%v", delivered, err)
		}
		sig := assertState(t, store, contracts.OutboxDelivered, 1)[0].Signal
		if sig.EventID != "action:succeeded" || sig.Source != "dagu" || sig.Kind != "consumer_result" || sig.SchemaVersion != "1" || sig.EmittedAt.IsZero() {
			t.Fatalf("unexpected result signal: %+v", sig)
		}
		var result contracts.ConsumerResult
		if err := json.Unmarshal(sig.Payload, &result); err != nil {
			t.Fatal(err)
		}
		if result.ActionID != "action" || result.TaskID != "task" || result.Status != "succeeded" || result.ExternalRunID != "run" {
			t.Fatalf("unexpected result payload: %+v", result)
		}
	})

	t.Run("duplicate result", func(t *testing.T) {
		store, dispatcher := newStore(t, "dagu", "succeeded")
		sig := contracts.Signal{
			Source: "dagu", EventID: "action:succeeded", Kind: "consumer_result",
			Payload: json.RawMessage(`{"summary":"original"}`),
		}
		if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
			t.Fatalf("seed result: inserted=%v err=%v", inserted, err)
		}
		if delivered, err := dispatcher.DispatchBatch(ctx, 1); err != nil || delivered != 1 {
			t.Fatalf("duplicate dispatch: delivered=%d err=%v", delivered, err)
		}
		got := assertState(t, store, contracts.OutboxDelivered, 1)[0].Signal
		if got.EventID != sig.EventID || string(got.Payload) != string(sig.Payload) {
			t.Fatalf("existing result changed: %+v", got)
		}
	})

	t.Run("invalid signal and missing action", func(t *testing.T) {
		store, _ := newStore(t, "dagu", "succeeded")
		now := time.Now().UTC()
		sig := contracts.Signal{Source: "dagu", EventID: "action:succeeded"}
		if acked, err := store.MemoryStore.AckOutboxWithResult(ctx, "action", now, &sig); acked || err == nil {
			t.Fatal("ack accepted a result with no kind")
		}
		assertState(t, store, contracts.OutboxPending, 0)

		sig.Kind = "consumer_result"
		sig.Payload = json.RawMessage("{")
		if acked, err := store.AckOutboxWithResult(ctx, "action", now, &sig); acked || err == nil {
			t.Fatalf("malformed result: acked=%v err=%v", acked, err)
		}
		assertState(t, store, contracts.OutboxPending, 0)
		if acked, err := store.MemoryStore.AckOutboxWithResult(ctx, "missing", now, &sig); acked || !errors.Is(err, assistant.ErrNotFound) {
			t.Fatalf("missing action with invalid signal: acked=%v err=%v, want ErrNotFound", acked, err)
		}
		assertState(t, store, contracts.OutboxPending, 0)
		sig.Payload = nil
		if acked, err := store.MemoryStore.AckOutboxWithResult(ctx, "missing", now, &sig); acked || !errors.Is(err, assistant.ErrNotFound) {
			t.Fatalf("missing action: err=%v, want ErrNotFound", err)
		}
		assertState(t, store, contracts.OutboxPending, 0)

		if acked, err := store.MemoryStore.AckOutboxWithResult(ctx, "action", now, &sig); !acked || err != nil {
			t.Fatalf("ack: acked=%v err=%v", acked, err)
		}
		got := assertState(t, store, contracts.OutboxDelivered, 1)[0].Signal
		if got.SchemaVersion != "1" || got.EmittedAt.IsZero() || string(got.Payload) != "{}" {
			t.Fatalf("result defaults missing: %+v", got)
		}
		invalidReplay := contracts.Signal{Source: "dagu", EventID: "action:bad", Payload: json.RawMessage("{")}
		if acked, err := store.MemoryStore.AckOutboxWithResult(ctx, "action", now.Add(time.Minute), &invalidReplay); acked || err != nil {
			t.Fatalf("already-delivered invalid signal: acked=%v err=%v", acked, err)
		}
		assertState(t, store, contracts.OutboxDelivered, 1)
	})

	t.Run("stale dispatch after acknowledgement", func(t *testing.T) {
		store, dispatcher := newStore(t, "dagu", "failed")
		firstAt := time.Now().UTC().Add(-time.Hour)
		first := contracts.Signal{Source: "dagu", EventID: "action:completed", Kind: "consumer_result"}
		dispatcher.BeforeAckHook = func(action contracts.OutboxAction, _ *contracts.ConsumerResult) error {
			if acked, err := store.AckOutboxWithResult(ctx, action.ActionID, firstAt, &first); !acked || err != nil {
				t.Fatalf("first ack: acked=%v err=%v", acked, err)
			}
			return nil
		}
		if delivered, err := dispatcher.DispatchBatch(ctx, 1); delivered != 0 || err != nil {
			t.Fatalf("stale dispatch: delivered=%d err=%v", delivered, err)
		}

		replay := contracts.Signal{Source: "dagu", EventID: "action:failed", Kind: "consumer_result"}
		if acked, err := store.AckOutboxWithResult(ctx, "action", time.Now(), &replay); acked || err != nil {
			t.Fatalf("replay: acked=%v err=%v", acked, err)
		}
		if err := store.FailOutbox(ctx, "action", "stale failure", 1); err != nil {
			t.Fatalf("stale fail outbox: err=%v", err)
		}
		if err := store.FailOutbox(ctx, "missing", "stale failure", 1); !errors.Is(err, assistant.ErrNotFound) {
			t.Fatalf("missing fail outbox: err=%v, want ErrNotFound", err)
		}
		if got := assertState(t, store, contracts.OutboxDelivered, 1)[0].Signal; got.EventID != first.EventID {
			t.Fatalf("unexpected result signal: %+v", got)
		}
		action, err := store.GetOutboxAction(ctx, "action")
		if err != nil || action.Status != contracts.OutboxDelivered || action.Attempts != 1 || action.LastError != "" || action.DeliveredAt == nil || !action.DeliveredAt.Equal(firstAt) {
			t.Fatalf("first acknowledgement changed: action=%+v err=%v", action, err)
		}
	})

	t.Run("deferred reply", func(t *testing.T) {
		store, dispatcher := newStore(t, "reply.test", "deferred")
		if delivered, err := dispatcher.DispatchBatch(ctx, 1); err != nil || delivered != 0 {
			t.Fatalf("deferred reply: delivered=%d err=%v", delivered, err)
		}
		assertState(t, store, contracts.OutboxPending, 0)
	})
}
