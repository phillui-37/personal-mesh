package assistant_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

type stubSnapshotStore struct {
	snap    contracts.UserSnapshot
	snapErr error
	digests []contracts.SnapshotDigest
}

func (s stubSnapshotStore) ReadSnapshot(_ context.Context, _ contracts.SnapshotQuery) (contracts.UserSnapshot, error) {
	if s.snapErr != nil {
		return contracts.UserSnapshot{}, s.snapErr
	}
	return s.snap, nil
}
func (s stubSnapshotStore) Compile(_ context.Context, _ contracts.CompileRequest) (contracts.UserSnapshot, error) {
	return s.snap, nil
}
func (s stubSnapshotStore) ListProposals(_ context.Context, _ contracts.Identity) (contracts.ProposalList, error) {
	return contracts.ProposalList{}, nil
}
func (s stubSnapshotStore) DecideAspect(_ context.Context, _ contracts.AspectDecision) (contracts.UserSnapshot, error) {
	return s.snap, nil
}
func (s stubSnapshotStore) DecideSlot(_ context.Context, _ contracts.SlotDecision) (contracts.UserSnapshot, error) {
	return s.snap, nil
}
func (s stubSnapshotStore) Rollback(_ context.Context, _ contracts.RollbackRequest) (contracts.UserSnapshot, error) {
	return s.snap, nil
}
func (s stubSnapshotStore) ListDigests(_ context.Context, q contracts.DigestQuery) (contracts.DigestList, error) {
	var out []contracts.SnapshotDigest
	for _, d := range s.digests {
		if d.ToVersion > q.AfterVersion {
			out = append(out, d)
		}
	}
	return contracts.DigestList{Digests: out}, nil
}
func (s stubSnapshotStore) RecordManifest(_ context.Context, m contracts.TurnContextManifest) (contracts.TurnContextManifest, error) {
	return m, nil
}
func (s stubSnapshotStore) Trace(_ context.Context, _ contracts.TurnTraceQuery) (contracts.TurnContextTraceResponse, error) {
	return contracts.TurnContextTraceResponse{}, nil
}

func TestRunPersonaDreamDigestEmitsOnceAndDeduplicatesViaStore(t *testing.T) {
	store := assistant.NewMemoryStore()
	ss := stubSnapshotStore{
		snap: contracts.UserSnapshot{
			OwnerID:         "phil",
			SnapshotVersion: 4,
			Slots: []contracts.SnapshotSlot{{
				SlotID:    "slot-persona-concise",
				Key:       "reply_length",
				ValueCode: "concise_bullet",
				Aspect:    "persona",
				State:     "adopted",
			}},
		},
		digests: []contracts.SnapshotDigest{{
			DigestID:    "dig-1",
			FromVersion: 3,
			ToVersion:   4,
			Changes: []contracts.SnapshotChange{{
				SlotID: "slot-persona-concise",
				Change: "adopted",
			}},
		}},
	}
	cfg := assistant.PersonaDreamDigestConfig{
		Enabled:        true,
		OwnerID:        "phil",
		TelegramChatID: "646056329",
	}
	now := time.Date(2026, 12, 6, 4, 0, 0, 0, time.UTC)

	// ReadSnapshot failure must fail closed rather than silently advancing or skipping.
	badSS := ss
	badSS.snapErr = errors.New("db temporarily unavailable")
	if _, _, err := assistant.RunPersonaDreamDigest(context.Background(), store, badSS, cfg, now); err == nil {
		t.Fatal("expected error when ReadSnapshot fails")
	}

	res, emitted, err := assistant.RunPersonaDreamDigest(context.Background(), store, ss, cfg, now)
	if err != nil || !emitted || res == nil || res.Outbox == nil || res.Task == nil {
		t.Fatalf("first RunPersonaDreamDigest = (%+v, %v, %v)", res, emitted, err)
	}
	if res.Outbox.Consumer != "reply.telegram" || !strings.Contains(res.Text, "reply_length = concise_bullet") {
		t.Fatalf("unexpected digest output: %+v", res)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(res.Outbox.Payload, &intent); err != nil {
		t.Fatalf("outbox payload must be WorkIntent: %v", err)
	}

	// Simulate transactional commit of task + outbox inside CompleteLeasedSignal.
	_, _, _ = store.IngestPrioritySignal(context.Background(), contracts.Signal{Source: "cron", EventID: "d1", Kind: "cron.dream_cycle", Payload: json.RawMessage(`{}`)})
	if _, err := store.CommitDecision(context.Background(), assistant.DecisionCommit{
		SignalSource:  "cron",
		SignalEventID: "d1",
		Task:          res.Task,
		IsNewTask:     true,
		OutboxActions: []contracts.OutboxAction{*res.Outbox},
		CommittedAt:   now,
	}); err != nil {
		t.Fatal(err)
	}

	// Second call for the same (owner, to_version) must deduplicate via store.GetTask.
	res2, emitted2, err := assistant.RunPersonaDreamDigest(context.Background(), store, ss, cfg, now.Add(time.Hour))
	if err != nil || emitted2 || res2 != nil {
		t.Fatalf("second RunPersonaDreamDigest should deduplicate: (%+v, %v, %v)", res2, emitted2, err)
	}
}
