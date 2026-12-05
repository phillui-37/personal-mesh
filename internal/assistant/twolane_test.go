package assistant_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestTwoLaneNonBlockingHeadOfLineAndOutboxDelivery(t *testing.T) {
	store := assistant.NewMemoryStore()
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}

	// Enqueue a slow backend GitHub event first (must bypass Lane 1 and enter Lane 2).
	ghRes, err := agg.Ingest(context.Background(), contracts.ChannelMessage{
		Provider:      "github",
		AccountID:     "phillui-37",
		SourceEventID: "delivery-slow-1",
		EventKind:     contracts.EventWebhook,
		Text:          "Refactor multi-repo architecture",
		Metadata:      map[string]any{"github_event": "pull_request"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ghRes.Lane != contracts.LaneBackend || ghRes.Priority != contracts.PriorityEvent {
		t.Fatalf("github event routed to lane=%q priority=%d, want backend/2", ghRes.Lane, ghRes.Priority)
	}

	backendStarted := make(chan struct{})
	releaseBackend := make(chan struct{})
	lane1Done := make(chan struct{})
	var lane1SawNonUser atomic.Bool

	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{
			InteractiveWorkers: 1,
			BackendWorkers:     1,
			PollInterval:       10 * time.Millisecond,
			InteractiveTimeout: 2 * time.Second,
			BackendTimeout:     5 * time.Second,
			LeaseTTL:           10 * time.Second,
		},
		func(ctx context.Context, stored assistant.StoredSignal) (assistant.TriageOutcome, error) {
			if stored.Signal.Provider == "github" {
				lane1SawNonUser.Store(true)
			}
			defer close(lane1Done)
			return assistant.TriageOutcome{
				Reply: &assistant.ReplyPayload{
					Channel: "telegram",
					Address: "646056329",
					Text:    "Received immediately while deep work is running",
				},
			}, nil
		},
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{
			contracts.PoolCodingStandard: func(ctx context.Context, stored assistant.StoredSignal, cls assistant.ClassificationResult) (assistant.BackendOutcome, error) {
				close(backendStarted)
				select {
				case <-releaseBackend:
				case <-ctx.Done():
					return assistant.BackendOutcome{}, ctx.Err()
				}
				return assistant.BackendOutcome{}, nil
			},
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- orch.Run(ctx) }()

	// Wait until Lane 2 is actively blocked inside the slow coding job.
	select {
	case <-backendStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Lane 2 backend worker to start")
	}

	// Send an urgent Telegram DM while Lane 2 is blocked.
	tgRes, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider:      "telegram",
		AccountID:     "bot-1",
		SourceEventID: "upd-100",
		PrincipalID:   "646056329",
		IsDirect:      true,
		ReplyTarget:   &contracts.ReplyTarget{Channel: "telegram", Address: "646056329"},
		Text:          "Quick status check",
	})
	if err != nil {
		t.Fatal(err)
	}
	if tgRes.Lane != contracts.LaneInteractive || tgRes.Priority != contracts.PriorityUrgent {
		t.Fatalf("telegram DM routed to lane=%q priority=%d, want interactive/0", tgRes.Lane, tgRes.Priority)
	}

	// Lane 1 MUST complete and write its reply into outbox_actions WHILE Lane 2 is still blocked.
	select {
	case <-lane1Done:
	case <-time.After(2 * time.Second):
		t.Fatal("Lane 1 was head-of-line blocked by slow Lane 2 work")
	}
	if lane1SawNonUser.Load() {
		t.Fatal("non-user GitHub event leaked into Lane 1")
	}

	// Verify Lane 1 reply landed durably in outbox_actions before Lane 2 finishes.
	deadline := time.Now().Add(2 * time.Second)
	var outbox []contracts.OutboxAction
	for time.Now().Before(deadline) {
		outbox, err = store.ClaimPendingOutbox(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(outbox) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(outbox) != 1 || outbox[0].Consumer != "reply.telegram" {
		t.Fatalf("expected 1 reply.telegram outbox action from Lane 1, got %+v", outbox)
	}

	close(releaseBackend)
	cancel()
	<-done
}

func TestRuleFirstClassifierAndSpecialistPoolRouting(t *testing.T) {
	var fallbackCalls atomic.Int32
	cls := assistant.RuleFirstClassifier{
		Fallback: func(ctx context.Context, stored assistant.StoredSignal) (assistant.ClassificationResult, error) {
			fallbackCalls.Add(1)
			return assistant.ClassificationResult{Pool: contracts.PoolMechanical, Reason: "tiny-model", UsedModel: true}, nil
		},
	}

	cases := []struct {
		name      string
		sig       contracts.Signal
		wantPool  string
		wantModel bool
	}{
		{
			name: "approved PR merge goes to deterministic $0 pool",
			sig: contracts.Signal{
				Source: "github:main", EventID: "e1", Provider: "github", Kind: "github.webhook",
				Payload: json.RawMessage(`{"action":"merge_pr","approved":true}`),
			},
			wantPool: contracts.PoolDeterministic,
		},
		{
			name: "routine Dagu result goes to deterministic $0 pool",
			sig: contracts.Signal{
				Source: "dagu:vps", EventID: "e2", Provider: "dagu", Kind: "consumer_result",
				Payload: json.RawMessage(`{"status":"succeeded"}`),
			},
			wantPool: contracts.PoolDeterministic,
		},
		{
			name: "GitHub PR webhook goes to coding_standard pool",
			sig: contracts.Signal{
				Source: "github:main", EventID: "e3", Provider: "github", Kind: "github.webhook",
				Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request"}}`),
			},
			wantPool: contracts.PoolCodingStandard,
		},
		{
			name: "multi-repo architecture task goes to deep_planner pool",
			sig: contracts.Signal{
				Source: "assistant:offload", EventID: "e4", Kind: "backend.job",
				Payload: json.RawMessage(`{"text":"Design multi-repo architecture trade-off"}`),
			},
			wantPool: contracts.PoolDeepPlanner,
		},
		{
			name: "ambiguous task falls back to tiny-model classifier",
			sig: contracts.Signal{
				Source: "assistant:offload", EventID: "e5", Kind: "backend.job",
				Payload: json.RawMessage(`{"text":"Handle misc follow up"}`),
			},
			wantPool:  contracts.PoolMechanical,
			wantModel: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := fallbackCalls.Load()
			got, err := cls.Classify(context.Background(), assistant.StoredSignal{Signal: tc.sig})
			if err != nil {
				t.Fatal(err)
			}
			if got.Pool != tc.wantPool {
				t.Fatalf("pool = %q, want %q (reason=%s)", got.Pool, tc.wantPool, got.Reason)
			}
			called := fallbackCalls.Load() > before
			if called != tc.wantModel {
				t.Fatalf("fallback model called = %v, want %v", called, tc.wantModel)
			}
		})
	}
}

func TestPriorityQueueOrderingLeaseRecoveryAndDLQReplay_RealSQLite(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "pq.db")
	db, dialect, err := assistant.OpenDatabase(context.Background(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if dialect != assistant.DialectSQLite {
		t.Fatalf("dialect = %q, want sqlite", dialect)
	}
	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 6, 3, 0, 0, 0, time.UTC)

	// Ingest low-priority cron (P3), then GitHub event (P2), then explicit P0 offload into backend lane.
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{Provider: "cron", AccountID: "vps", SourceEventID: "cron-1", EmittedAt: baseTime}); err != nil {
		t.Fatal(err)
	}
	if _, err := agg.Ingest(ctx, contracts.ChannelMessage{Provider: "github", AccountID: "org", SourceEventID: "gh-1", EmittedAt: baseTime}); err != nil {
		t.Fatal(err)
	}
	p0 := contracts.PriorityUrgent
	if _, inserted, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		Source: "assistant:offload", EventID: "urg-1", Kind: "backend.job",
		Lane: contracts.LaneBackend, Priority: &p0, EmittedAt: baseTime, Payload: json.RawMessage(`{"text":"urgent"}`),
	}); err != nil || !inserted {
		t.Fatalf("ingest urgent backend signal: inserted=%v err=%v", inserted, err)
	}

	// Duplicate ingest must be a safe no-op returning inserted=false.
	dup, err := agg.Ingest(ctx, contracts.ChannelMessage{Provider: "github", AccountID: "org", SourceEventID: "gh-1", EmittedAt: baseTime})
	if err != nil || dup.Inserted {
		t.Fatalf("expected idempotent duplicate no-op, got %+v err=%v", dup, err)
	}

	// Claim order must strictly obey priority ASC (P0 -> P2 -> P3).
	c1, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", 30*time.Second, baseTime)
	if err != nil || c1 == nil || c1.Signal.EventID != "urg-1" {
		t.Fatalf("first claim = %+v, err=%v; want urg-1 (P0)", c1, err)
	}

	// Simulate worker w1 crash (never completes): after lease expiry, worker w2 reclaims urg-1 cleanly.
	afterExpiry := baseTime.Add(31 * time.Second)
	reclaimed, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w2", 30*time.Second, afterExpiry)
	if err != nil || reclaimed == nil || reclaimed.Seq != c1.Seq || reclaimed.Attempts != 2 {
		t.Fatalf("reclaimed = %+v, err=%v; want seq=%d attempts=2", reclaimed, err, c1.Seq)
	}

	// Stale worker w1 attempting to commit after losing lease must receive ErrLeaseLost.
	_, err = store.CompleteLeasedSignal(ctx, c1.Seq, "w1", assistant.DecisionCommit{
		SignalSource: c1.Signal.Source, SignalEventID: c1.Signal.EventID, CommittedAt: afterExpiry,
	}, nil)
	if !errors.Is(err, assistant.ErrLeaseLost) {
		t.Fatalf("stale worker commit err = %v, want ErrLeaseLost", err)
	}

	// Exhaust remaining attempts (max_attempts=5) -> moves to DLQ.
	cur := reclaimed
	curTime := afterExpiry
	for cur.Attempts < 5 {
		dead, err := store.ReleaseSignalRetry(ctx, cur.Seq, "w2", curTime.Add(time.Second), "transient upstream 503")
		if err != nil || dead {
			t.Fatalf("attempt %d unexpected dead=%v err=%v", cur.Attempts, dead, err)
		}
		curTime = curTime.Add(2 * time.Second)
		cur, err = store.ClaimNextSignal(ctx, contracts.LaneBackend, "w2", 30*time.Second, curTime)
		if err != nil || cur == nil {
			t.Fatalf("re-claim failed: %+v %v", cur, err)
		}
	}
	dead, err := store.ReleaseSignalRetry(ctx, cur.Seq, "w2", curTime.Add(time.Second), "final failure")
	if err != nil || !dead {
		t.Fatalf("expected dead-letter on max_attempts, got dead=%v err=%v", dead, err)
	}

	dlq, err := store.ListDeadLetterSignals(ctx, 10)
	if err != nil || len(dlq) != 1 || dlq[0].Seq != c1.Seq {
		t.Fatalf("dlq = %+v, err=%v; want 1 entry for seq=%d", dlq, err, c1.Seq)
	}

	// Replay dead-lettered signal -> re-claimable at attempt 1 and commits cleanly!
	if err := store.ReplayDeadLetterSignal(ctx, c1.Seq, curTime.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	replayed, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w3", 30*time.Second, curTime.Add(6*time.Second))
	if err != nil || replayed == nil || replayed.Seq != c1.Seq || replayed.Attempts != 1 {
		t.Fatalf("replayed claim = %+v, err=%v; want seq=%d attempts=1", replayed, err, c1.Seq)
	}
	committed, err := store.CompleteLeasedSignal(ctx, replayed.Seq, "w3", assistant.DecisionCommit{
		SignalSource: replayed.Signal.Source, SignalEventID: replayed.Signal.EventID, CommittedAt: curTime.Add(7 * time.Second),
	}, nil)
	if err != nil || !committed {
		t.Fatalf("complete replayed signal: committed=%v err=%v", committed, err)
	}

	// Next claims must be P2 (gh-1) then P3 (cron-1).
	c2, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w3", 30*time.Second, curTime.Add(8*time.Second))
	if err != nil || c2 == nil || c2.Signal.EventID != "gh-1" {
		t.Fatalf("second claim = %+v, err=%v; want gh-1 (P2)", c2, err)
	}
	c3, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w3", 30*time.Second, curTime.Add(8*time.Second))
	if err != nil || c3 == nil || c3.Signal.EventID != "cron-1" {
		t.Fatalf("third claim = %+v, err=%v; want cron-1 (P3)", c3, err)
	}
}

func TestLane1OffloadCancelAndApprovalBindingTamperProtection(t *testing.T) {
	store := assistant.NewMemoryStore()
	agg, err := assistant.NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed an active task that the user will cancel.
	now := time.Now().UTC()
	activeTask := &contracts.Task{
		ID: "task-running-1", Title: "Deep analysis", Status: contracts.TaskActive,
		ConversationID: "telegram:bot:646056329", Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-1", Kind: "user.message", Payload: json.RawMessage(`{}`)})
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "seed-1", Task: activeTask, IsNewTask: true, CommittedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// User sends cancel command while task is active.
	res, err := agg.Ingest(ctx, contracts.ChannelMessage{
		Provider: "telegram", AccountID: "bot", SourceEventID: "upd-cancel-1",
		PrincipalID: "646056329", IsDirect: true,
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "646056329"},
		Text:        "/cancel task-running-1",
	})
	if err != nil || res.Lane != contracts.LaneInteractive || res.Priority != contracts.PriorityUrgent {
		t.Fatalf("cancel ingest = %+v, err=%v", res, err)
	}

	var mu sync.Mutex
	var backendHandled []string
	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{InteractiveWorkers: 1, BackendWorkers: 1},
		func(ctx context.Context, stored assistant.StoredSignal) (assistant.TriageOutcome, error) {
			return assistant.TriageOutcome{
				CancelTaskID: "task-running-1",
				FollowUpKind: contracts.FollowUpCancel,
				Reply:        &assistant.ReplyPayload{Text: "Cancellation requested for task-running-1"},
				Offload: &contracts.Signal{
					Source: "assistant:offload", EventID: "cleanup-1", Kind: "backend.job",
					Payload: json.RawMessage(`{"pool_hint":"deterministic","action":"cleanup"}`),
				},
			}, nil
		},
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{
			contracts.PoolDeterministic: func(ctx context.Context, stored assistant.StoredSignal, cls assistant.ClassificationResult) (assistant.BackendOutcome, error) {
				mu.Lock()
				backendHandled = append(backendHandled, stored.Signal.EventID)
				mu.Unlock()
				return assistant.BackendOutcome{}, nil
			},
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "l1")
	if err != nil || !claimed {
		t.Fatalf("StepLane interactive: claimed=%v err=%v", claimed, err)
	}
	gotTask, err := store.GetTask(ctx, "task-running-1")
	if err != nil || gotTask.CancelRequestedAt == nil {
		t.Fatalf("expected cancel_requested_at set on task-running-1, got %+v err=%v", gotTask, err)
	}
	outbox, err := store.ClaimPendingOutbox(ctx, 10)
	if err != nil || len(outbox) != 1 || outbox[0].Consumer != "reply.telegram" {
		t.Fatalf("expected immediate cancel reply in outbox_actions, got %+v err=%v", outbox, err)
	}

	// Offloaded cleanup signal must be claimed and handled on Lane 2 deterministic pool.
	claimed2, err := orch.StepLane(ctx, contracts.LaneBackend, "l2")
	if err != nil || !claimed2 {
		t.Fatalf("StepLane backend: claimed=%v err=%v", claimed2, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(backendHandled) != 1 || backendHandled[0] != "cleanup-1" {
		t.Fatalf("backendHandled = %v, want [cleanup-1]", backendHandled)
	}

	// Verify cryptographic ApprovalBinding blocks execution if head_sha changes (force-push).
	payload := []byte(`{"pr":69,"action":"merge_pr"}`)
	binding := assistant.ComputeApprovalBinding("phillui-37/personal_ai_infra", "aaa111", "bbb222", "merge_pr", payload, 1)
	if err := assistant.VerifyApprovalBinding(binding, "phillui-37/personal_ai_infra", "bbb222", "merge_pr", payload); err != nil {
		t.Fatalf("valid approval binding rejected: %v", err)
	}
	if err := assistant.VerifyApprovalBinding(binding, "phillui-37/personal_ai_infra", "ccc333", "merge_pr", payload); err == nil {
		t.Fatal("expected force-pushed head_sha mismatch to be rejected")
	}
}

func TestCrashLoopExpiredLeaseMovesToDLQAtMaxAttempts_RealSQLite(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "crash.db")
	db, _, err := assistant.OpenDatabase(context.Background(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := assistant.NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t0 := time.Date(2026, 12, 6, 4, 0, 0, 0, time.UTC)
	seq, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		Source: "github:org", EventID: "crash-1", Kind: "github.webhook",
		Lane: contracts.LaneBackend, EmittedAt: t0, Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate 5 consecutive worker crashes without calling ReleaseSignalRetry.
	cur := t0
	for i := 1; i <= 5; i++ {
		claimed, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "crash-w", 10*time.Second, cur)
		if err != nil || claimed == nil || claimed.Attempts != i {
			t.Fatalf("crash attempt %d: claimed=%+v err=%v", i, claimed, err)
		}
		cur = cur.Add(11 * time.Second)
	}
	// 6th claim after expiry must dead-letter the exhausted row and return nil.
	none, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "crash-w", 10*time.Second, cur)
	if err != nil || none != nil {
		t.Fatalf("expected nil after max_attempts crash loop, got %+v err=%v", none, err)
	}
	dlq, err := store.ListDeadLetterSignals(ctx, 10)
	if err != nil || len(dlq) != 1 || dlq[0].Seq != seq {
		t.Fatalf("expected seq %d in DLQ after crash loop, got %+v err=%v", seq, dlq, err)
	}
}
