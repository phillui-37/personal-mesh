package assistant

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func openTestA2AStores(t *testing.T) []struct {
	name  string
	store *A2ARoomStore
} {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "a2a.db")
	db, _, err := OpenDatabase(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("OpenDatabase sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return []struct {
		name  string
		store *A2ARoomStore
	}{
		{name: "memory", store: NewA2ARoomStore(nil)},
		{name: "sqlite", store: NewA2ARoomStore(db)},
	}
}

func TestA2ARoomLifecycleMentionWakeupAndSingleWriter(t *testing.T) {
	ctx := context.Background()
	for _, tc := range openTestA2AStores(t) {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.store
			now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
			st.SetClock(func() time.Time { return now })

			var woken []string
			st.SetWakeupHook(func(_ context.Context, _ contracts.A2ARoom, _ contracts.A2ARoomMessage, targets []contracts.A2ARoomMember) {
				for _, mb := range targets {
					woken = append(woken, mb.AgentID)
				}
			})

			// Reject private/reserved scopes on room creation.
			if _, err := st.CreateRoom(ctx, "owner-1", contracts.A2ACreateRoomRequest{
				RoomID:              "bad-room",
				Title:               "Leak test",
				AllowedMemoryScopes: []string{"core"},
			}); !errors.Is(err, ErrA2AScopeForbidden) {
				t.Fatalf("expected ErrA2AScopeForbidden for core scope, got %v", err)
			}

			room, err := st.CreateRoom(ctx, "owner-1", contracts.A2ACreateRoomRequest{
				RoomID:              "pr-review-1",
				Title:               "PR Review Hive",
				Topic:               "Implement A2A room",
				TaskContext:         "Task-scoped context only",
				AllowedMemoryScopes: []string{"project:mesh", "docs"},
				DefaultAskBudget:    4,
				StaleTimeoutSeconds: 120,
				CreatedBy:           "super-agent",
			})
			if err != nil {
				t.Fatalf("CreateRoom: %v", err)
			}
			if room.RoomID != "pr-review-1" || room.DefaultAskBudget != 4 || room.StaleTimeoutSeconds != 120 {
				t.Fatalf("unexpected room: %+v", room)
			}

			if _, err := st.JoinRoom(ctx, "owner-1", room.RoomID, contracts.A2AJoinRoomRequest{
				AgentID: "codex-pc", DeviceID: "win-pc", Role: contracts.A2ARoleWorker, Capabilities: []string{"go", "test"},
			}); err != nil {
				t.Fatalf("JoinRoom codex-pc: %v", err)
			}
			if _, err := st.JoinRoom(ctx, "owner-1", room.RoomID, contracts.A2AJoinRoomRequest{
				AgentID: "judge-xps", DeviceID: "xps-linux", Role: contracts.A2ARoleReviewer, Capabilities: []string{"review"},
			}); err != nil {
				t.Fatalf("JoinRoom judge-xps: %v", err)
			}

			// Plain post without @mention must trigger ZERO wakeups.
			res1, err := st.PostMessage(ctx, "owner-1", room.RoomID, contracts.A2APostMessageRequest{
				SenderAgent: "codex-pc",
				SenderNode:  "win-pc",
				Body:        "Starting implementation on branch feat/a2a.",
			})
			if err != nil {
				t.Fatalf("PostMessage 1: %v", err)
			}
			if len(res1.WakeTargets) != 0 || len(woken) != 0 {
				t.Fatalf("expected zero wakeups for unmentioned post, got wake=%v hook=%v", res1.WakeTargets, woken)
			}
			if res1.Message.SenderSeq != 1 || res1.Message.LamportClock != 1 {
				t.Fatalf("unexpected seq/clock: %+v", res1.Message)
			}

			// Single-writer sender_seq conflict must fail closed.
			if _, err := st.PostMessage(ctx, "owner-1", room.RoomID, contracts.A2APostMessageRequest{
				SenderAgent: "codex-pc",
				SenderNode:  "win-pc",
				SenderSeq:   5,
				Body:        "Out of order sequence",
			}); !errors.Is(err, ErrA2ASenderSeqConflict) {
				t.Fatalf("expected ErrA2ASenderSeqConflict, got %v", err)
			}

			// ReadSince for judge-xps sees message 1 but wake_required MUST be false.
			read1, err := st.ReadSince(ctx, "owner-1", room.RoomID, "judge-xps", 0, 50, false)
			if err != nil {
				t.Fatalf("ReadSince 1: %v", err)
			}
			if read1.WakeRequired || len(read1.Messages) != 1 {
				t.Fatalf("expected wake_required=false and 1 msg, got wake=%v len=%d", read1.WakeRequired, len(read1.Messages))
			}

			// Post with @judge-xps must wake ONLY judge-xps.
			res2, err := st.PostMessage(ctx, "owner-1", room.RoomID, contracts.A2APostMessageRequest{
				SenderAgent:  "codex-pc",
				SenderNode:   "win-pc",
				SenderSeq:    2,
				LamportClock: 5,
				Body:         "Tests are green. @judge-xps please review diff.",
			})
			if err != nil {
				t.Fatalf("PostMessage 2: %v", err)
			}
			if !slices.Equal(res2.WakeTargets, []string{"judge-xps"}) || !slices.Equal(woken, []string{"judge-xps"}) {
				t.Fatalf("expected wake=[judge-xps], got wake=%v hook=%v", res2.WakeTargets, woken)
			}
			if res2.Message.LamportClock != 6 {
				t.Fatalf("expected lamport clock 6 (max(5,1)+1), got %d", res2.Message.LamportClock)
			}

			// Resumable cursor read from read1.NextSeq sees wake_required=true.
			read2, err := st.ReadSince(ctx, "owner-1", room.RoomID, "judge-xps", read1.NextSeq, 50, true)
			if err != nil {
				t.Fatalf("ReadSince 2: %v", err)
			}
			if !read2.WakeRequired || len(read2.Messages) != 1 || read2.Messages[0].MessageID != res2.Message.MessageID {
				t.Fatalf("expected wake_required=true with msg2, got %+v", read2)
			}
		})
	}
}

func TestA2AAskDeadlockCycleBudgetHalvingAndWatchdog(t *testing.T) {
	ctx := context.Background()
	for _, tc := range openTestA2AStores(t) {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.store
			now := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)
			st.SetClock(func() time.Time { return now })

			room, err := st.CreateRoom(ctx, "owner-1", contracts.A2ACreateRoomRequest{
				RoomID:              "ask-tree-1",
				Title:               "Ask Tree Test",
				DefaultAskBudget:    4,
				StaleTimeoutSeconds: 60,
			})
			if err != nil {
				t.Fatalf("CreateRoom: %v", err)
			}

			// Self-ask must be rejected as a deadlock cycle.
			if _, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-a", TargetAgent: "agent-a", Body: "Self loop",
			}); !errors.Is(err, ErrA2ADeadlockCycle) {
				t.Fatalf("expected ErrA2ADeadlockCycle for self-ask, got %v", err)
			}

			// Root ask: A -> B (budget = 4, chain = [agent-a]).
			ask1, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-a", SenderNode: "node-a", TargetAgent: "agent-b", Body: "Check migration parity?",
			})
			if err != nil {
				t.Fatalf("Ask 1: %v", err)
			}
			if ask1.Message.AskBudget != 4 || !slices.Equal(ask1.Message.AskChain, []string{"agent-a"}) {
				t.Fatalf("unexpected root ask: %+v", ask1.Message)
			}

			// Hop 1: B -> C (budget halves 4 -> 2, chain = [agent-a, agent-b]).
			ask2, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-b", SenderNode: "node-b", TargetAgent: "agent-c",
				ParentAskID: ask1.Message.AskID, Body: "Verify SQLite rewrite?",
			})
			if err != nil {
				t.Fatalf("Ask 2: %v", err)
			}
			if ask2.Message.AskBudget != 2 || !slices.Equal(ask2.Message.AskChain, []string{"agent-a", "agent-b"}) {
				t.Fatalf("unexpected hop 1 ask: %+v", ask2.Message)
			}

			// Cycle attempt: C -> A under ask2 MUST be rejected!
			if _, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-c", SenderNode: "node-c", TargetAgent: "agent-a",
				ParentAskID: ask2.Message.AskID, Body: "Back to A?",
			}); !errors.Is(err, ErrA2ADeadlockCycle) {
				t.Fatalf("expected ErrA2ADeadlockCycle for C->A cycle, got %v", err)
			}

			// Hop 2: C -> D (budget halves 2 -> 1, chain = [agent-a, agent-b, agent-c]).
			ask3, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-c", SenderNode: "node-c", TargetAgent: "agent-d",
				ParentAskID: ask2.Message.AskID, Body: "Confirm test fixture?",
			})
			if err != nil {
				t.Fatalf("Ask 3: %v", err)
			}
			if ask3.Message.AskBudget != 1 {
				t.Fatalf("expected hop 2 budget 1, got %d", ask3.Message.AskBudget)
			}

			// Hop 3: D -> E (budget halves 1 -> 0) MUST fail with ErrA2ABudgetExhausted!
			if _, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-d", SenderNode: "node-d", TargetAgent: "agent-e",
				ParentAskID: ask3.Message.AskID, Body: "One hop too far",
			}); !errors.Is(err, ErrA2ABudgetExhausted) {
				t.Fatalf("expected ErrA2ABudgetExhausted, got %v", err)
			}

			// Answering ask3 closes ask3 and wakes agent-c.
			ans, err := st.PostMessage(ctx, "owner-1", room.RoomID, contracts.A2APostMessageRequest{
				SenderAgent: "agent-d", SenderNode: "node-d", ReplyTo: ask3.Message.MessageID, Body: "Fixture verified.",
			})
			if err != nil {
				t.Fatalf("Answer ask3: %v", err)
			}
			if ans.Message.Kind != contracts.A2AMsgAnswer || !slices.Contains(ans.WakeTargets, "agent-c") {
				t.Fatalf("expected answer kind and wake agent-c, got %+v", ans)
			}

			// Advancing clock past 60s triggers deterministic watchdog on remaining open asks (ask1, ask2).
			now = now.Add(61 * time.Second)
			sweep, err := st.SweepStaleAsks(ctx, "owner-1", room.RoomID)
			if err != nil {
				t.Fatalf("SweepStaleAsks: %v", err)
			}
			if sweep.TimedOutCount != 2 || len(sweep.WatchdogMsgs) != 2 {
				t.Fatalf("expected 2 timed-out asks, got %+v", sweep)
			}
			// Second sweep must be idempotent (0 new timeouts).
			sweep2, err := st.SweepStaleAsks(ctx, "owner-1", room.RoomID)
			if err != nil {
				t.Fatalf("SweepStaleAsks 2: %v", err)
			}
			if sweep2.TimedOutCount != 0 {
				t.Fatalf("expected 0 timeouts on repeat sweep, got %+v", sweep2)
			}

			// Sub-ask on a timed-out ask must fail with ErrA2AParentAskNotOpen.
			if _, err := st.AskAgent(ctx, "owner-1", room.RoomID, contracts.A2AAskRequest{
				SenderAgent: "agent-b", TargetAgent: "agent-e", ParentAskID: ask1.Message.AskID, Body: "Too late",
			}); !errors.Is(err, ErrA2AParentAskNotOpen) {
				t.Fatalf("expected ErrA2AParentAskNotOpen, got %v", err)
			}
		})
	}
}

func TestA2ARoomHardMemoryIsolation(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemoryLedger()

	// Seed 3 claims: 1 private/core personal claim, 1 sensitive project claim, 1 public project claim.
	seed := func(reqID, scope, subject, body string, dc contracts.DataClass) {
		t.Helper()
		_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			ClientMutationID:  reqID,
			OwnerID:           "owner-1",
			DeviceID:          "dev-1",
			Actor:             "user",
			SourceType:        "cockpit",
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordFact,
			ClaimStatus:       contracts.ClaimSupported,
			Scope:             scope,
			Subject:           subject,
			VerificationState: contracts.VerifyUserVerified,
			DataClass:         dc,
			AllowedPurposes:   []string{"assistant_context", "a2a_room"},
			PermittedRoutes:   []string{"pool/cloud-public", "pool/local-fast"},
			ContentType:       "text/plain",
			ContentBody:       body,
		})
		if err != nil {
			t.Fatalf("seed %s: %v", reqID, err)
		}
	}
	seed("mut-private", "core", "home_address", "Private home address secret info", contracts.DataClassPersonal)
	seed("mut-sensitive", "project:mesh", "vps_notes", "Sensitive deployment note", contracts.DataClassSensitive)
	seed("mut-public", "project:mesh", "build_cmd", "Run go test -count=1 ./... before opening PR", contracts.DataClassPublic)

	for _, tc := range openTestA2AStores(t) {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.store
			room, err := st.CreateRoom(ctx, "owner-1", contracts.A2ACreateRoomRequest{
				RoomID:              "iso-room",
				Title:               "Memory Isolation Test",
				AllowedMemoryScopes: []string{"project:mesh"},
			})
			if err != nil {
				t.Fatalf("CreateRoom: %v", err)
			}

			// Explicitly requesting forbidden scope must fail closed.
			if _, err := st.SearchRoomMemory(ctx, ledger, "owner-1", room.RoomID, contracts.A2AMemorySearchRequest{
				AgentID: "codex-pc", Scope: "core",
			}); !errors.Is(err, ErrA2AScopeForbidden) {
				t.Fatalf("expected ErrA2AScopeForbidden for core scope, got %v", err)
			}

			// Unscoped search must return ONLY the DataClassPublic claim in project:mesh.
			res, err := st.SearchRoomMemory(ctx, ledger, "owner-1", room.RoomID, contracts.A2AMemorySearchRequest{
				AgentID: "codex-pc",
			})
			if err != nil {
				t.Fatalf("SearchRoomMemory: %v", err)
			}
			if len(res.Items) != 1 || res.Items[0].Subject != "build_cmd" {
				t.Fatalf("expected only public build_cmd claim, got %+v", res.Items)
			}
		})
	}
}
