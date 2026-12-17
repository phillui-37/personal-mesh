package assistant

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubProactiveEvaluator struct {
	calls    int
	lastCtx  ProactiveChatContext
	decision ProactiveChatDecision
	err      error
}

func (s *stubProactiveEvaluator) Evaluate(_ context.Context, req ProactiveChatContext) (ProactiveChatDecision, error) {
	s.calls++
	s.lastCtx = req
	return s.decision, s.err
}

func boolPtr(v bool) *bool { return &v }
func intPtr(v int) *int    { return &v }

func TestProactiveChatPreGateLockAckAndBackoff(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "prochat.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	pStore := NewProactiveStore(db)
	eval := &stubProactiveEvaluator{
		decision: ProactiveChatDecision{
			ShouldSpeak:   true,
			TriggerSource: "ambient_hybrid",
			Text:          "收工未呀？今晚有無打算早啲休息？",
			Rationale:     "evening check-in",
		},
	}

	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	quietActive := false
	personaDisabled := false
	pCfg := ProactiveConfig{
		ChannelOrder: []string{"telegram", "web"},
		Timezone:     "Asia/Hong_Kong",
		Chat: ProactiveChatConfig{
			Enabled:                 false,
			DailyCap:                2,
			MinIdleMinutes:          180,
			MinGapHours:             4,
			MaxJitterMins:           intPtr(0),
			UnansweredCooldownHours: intPtr(0), // strict stop until reply
			EvalBackoffMinutes:      intPtr(60),
		},
	}

	engine := NewProactiveChatEngine(ProactiveChatEngineConfig{
		OwnerID:        "owner1",
		DB:             db,
		ProactiveStore: pStore,
		Evaluator:      eval,
		GetConfig:      func() ProactiveConfig { return pCfg },
		IsQuietHours:   func(time.Time) bool { return quietActive },
		GetTimezone:    func() string { return "Asia/Hong_Kong" },
		ResolveTarget: func(context.Context) (ResolvedDeliveryTarget, error) {
			return ResolvedDeliveryTarget{Channel: "telegram", Address: "1001", ConversationID: "telegram:bot:1001", OwnerID: "owner1"}, nil
		},
		IsPersonaDisabled: func() bool { return personaDisabled },
		NowFn:             func() time.Time { return now },
	})

	// 1. Master toggle off -> blocked with 0 LLM calls.
	res, err := engine.EvaluateAndSend(ctx, now)
	if err != nil || res.Dispatched || res.PreGate.Reason != "proactive_chat_disabled" || eval.calls != 0 {
		t.Fatalf("expected proactive_chat_disabled with 0 calls, got res=%+v calls=%d err=%v", res, eval.calls, err)
	}

	// 2. Enable toggle, test DryRun (does not write DB or increment outbox).
	pCfg.Chat.Enabled = true
	dry, err := engine.DryRun(ctx, now)
	if err != nil || dry.Dispatched || !dry.DryRun || dry.Decision == nil || !dry.Decision.ShouldSpeak {
		t.Fatalf("expected dry-run preview without dispatch, got %+v err=%v", dry, err)
	}
	if recent, _ := pStore.ListRecent(ctx, "owner1", 10); len(recent) != 0 {
		t.Fatalf("expected 0 persisted turns after dry-run, got %d", len(recent))
	}

	// 3. Quiet hours active -> blocked with 0 new LLM calls.
	quietActive = true
	prevCalls := eval.calls
	res, err = engine.EvaluateAndSend(ctx, now)
	if err != nil || res.Dispatched || res.PreGate.Reason != "quiet_hours_active" || eval.calls != prevCalls {
		t.Fatalf("expected quiet_hours_active block, got res=%+v calls=%d/%d err=%v", res, eval.calls, prevCalls, err)
	}
	quietActive = false

	// 4. First real send succeeds and holds strict unanswered lock (pending).
	res, err = engine.EvaluateAndSend(ctx, now)
	if err != nil || !res.Dispatched || res.Channel != "telegram" || res.TurnID == "" {
		t.Fatalf("expected first proactive chat dispatch, got %+v err=%v", res, err)
	}

	// 5. Second attempt while unanswered -> blocked by unanswered_proactive_lock (even 5h later).
	now = now.Add(5 * time.Hour)
	prevCalls = eval.calls
	res, err = engine.EvaluateAndSend(ctx, now)
	if err != nil || res.Dispatched || res.PreGate.Reason != "unanswered_proactive_lock" || eval.calls != prevCalls {
		t.Fatalf("expected strict unanswered_proactive_lock, got res=%+v calls=%d/%d err=%v", res, eval.calls, prevCalls, err)
	}

	// 6. Simulate delivery + owner message acknowledgement -> unlocks!
	if _, err := db.ExecContext(ctx, `UPDATE outbox_actions SET status = 'delivered', delivered_at = $1`, now.Add(-5*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := pStore.ReconcilePendingTurns(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := pStore.AckActiveProactiveChats(ctx, "owner1", now.Add(-1*time.Minute)); err != nil || n != 1 {
		t.Fatalf("AckActiveProactiveChats = (%d, %v), want (1, nil)", n, err)
	}

	// 7. Negative evaluator response sets eval backoff (next tick within 60m skips LLM).
	eval.decision = ProactiveChatDecision{ShouldSpeak: false, Rationale: "nothing special"}
	res, err = engine.EvaluateAndSend(ctx, now)
	if err != nil || res.Dispatched {
		t.Fatalf("expected negative evaluation not dispatched, got %+v err=%v", res, err)
	}
	prevCalls = eval.calls
	res, err = engine.EvaluateAndSend(ctx, now.Add(15*time.Minute))
	if err != nil || res.PreGate.Reason != "negative_eval_backoff" || eval.calls != prevCalls {
		t.Fatalf("expected negative_eval_backoff with 0 extra calls, got %+v calls=%d/%d err=%v", res, eval.calls, prevCalls, err)
	}

	// 8. Persona freeze blocks even TriggerManual.
	personaDisabled = true
	res, err = engine.TriggerManual(ctx, now.Add(2*time.Hour))
	if err != nil || res.Dispatched || res.PreGate.Reason != "persona_disabled" {
		t.Fatalf("expected persona_disabled on TriggerManual, got %+v err=%v", res, err)
	}
}

func TestProactiveChatInfoSourceDedupAndSecretPostValidation(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "info.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ledger := NewMemoryLedger()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner1",
		DeviceID:          "assistant-core",
		ClientMutationID:  "info-item-1",
		Actor:             "crawler",
		Operation:         contracts.MutationCreate,
		MemoryID:          "mem-info-1",
		RecordType:        contracts.ClaimRecordFact,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyImported,
		DataClass:         contracts.DataClassPublic,
		Scope:             "info-sources",
		Subject:           "Go 1.25 release notes",
		ContentBody:       "Go 1.25 introduces faster compiler passes and improved runtime scheduling.",
		EventAt:           &now,
		SourceType:        "rss",
		SourceID:          "rss-1",
	}); err != nil {
		t.Fatal(err)
	}

	pStore := NewProactiveStore(db)
	eval := &stubProactiveEvaluator{
		decision: ProactiveChatDecision{
			ShouldSpeak:       true,
			TriggerSource:     "info_source",
			UsedInfoSourceIDs: []string{"mem-info-1", "hallucinated-id"},
			StickerID:         "stk_hallucinated0000",
			Text:              "啱啱見到 Go 1.25 嘅 compiler 加速改進，你有興趣睇下嗎？",
			Rationale:         "matches owner interest",
		},
	}
	pCfg := ProactiveConfig{
		ChannelOrder: []string{"web"},
		Timezone:     "UTC",
		Chat: ProactiveChatConfig{
			Enabled:                 true,
			DailyCap:                5,
			MinIdleMinutes:          15,
			MinGapHours:             1,
			MaxJitterMins:           intPtr(0),
			UnansweredCooldownHours: intPtr(1),
		},
	}
	engine := NewProactiveChatEngine(ProactiveChatEngineConfig{
		OwnerID:        "owner1",
		DB:             db,
		ProactiveStore: pStore,
		Ledger:         ledger,
		Evaluator:      eval,
		GetConfig:      func() ProactiveConfig { return pCfg },
		ResolveTarget: func(context.Context) (ResolvedDeliveryTarget, error) {
			return ResolvedDeliveryTarget{Channel: "web", ConversationID: "web:owner:owner1", OwnerID: "owner1"}, nil
		},
		NowFn: func() time.Time { return now },
	})

	// First send records only the validated info source ID ("mem-info-1") and strips hallucinated sticker/source IDs.
	res, err := engine.TriggerManual(ctx, now)
	if err != nil || !res.Dispatched || !res.UntrustedSource {
		t.Fatalf("expected untrusted_source dispatch, got %+v err=%v", res, err)
	}
	if len(res.Decision.UsedInfoSourceIDs) != 1 || res.Decision.UsedInfoSourceIDs[0] != "mem-info-1" {
		t.Fatalf("expected filtered UsedInfoSourceIDs=[mem-info-1], got %v", res.Decision.UsedInfoSourceIDs)
	}
	if res.Decision.StickerID != "" {
		t.Fatalf("expected hallucinated sticker_id stripped, got %q", res.Decision.StickerID)
	}

	// Subsequent evaluation excludes already-mentioned mem-info-1 from candidate InfoSources.
	_, err = engine.DryRun(ctx, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(eval.lastCtx.InfoSources) != 0 {
		t.Fatalf("expected mem-info-1 deduplicated from subsequent InfoSources, got %+v", eval.lastCtx.InfoSources)
	}

	// Prohibited secret in evaluator text is rejected fail-closed.
	eval.decision = ProactiveChatDecision{
		ShouldSpeak:   true,
		TriggerSource: "ambient_hybrid",
		Text:          "Here is token " + "ghp_" + strings.Repeat("a", 36),
	}
	secRes, err := engine.TriggerManual(ctx, now.Add(2*time.Minute))
	if err != nil || secRes.Dispatched || !strings.Contains(secRes.Message, "blocked_prohibited_secret") {
		t.Fatalf("expected prohibited secret blocked, got %+v err=%v", secRes, err)
	}

	// Back-to-back manual trigger while first proactive turn is still unacknowledged must be blocked transactionally.
	eval.decision = ProactiveChatDecision{
		ShouldSpeak:   true,
		TriggerSource: "ambient_hybrid",
		Text:          "Second manual message should be blocked by transactional lock",
	}
	dupRes, err := engine.TriggerManual(ctx, now.Add(3*time.Minute))
	if err != nil || dupRes.Dispatched || !strings.Contains(dupRes.Message, "unanswered_proactive_lock") {
		t.Fatalf("expected second manual trigger blocked by transactional lock, got %+v err=%v", dupRes, err)
	}
}

func TestProactiveChatSQLiteAlertAndIdleGuardsAndProvenance(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "guards.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	pStore := NewProactiveStore(db)
	now := time.Date(2026, 12, 17, 15, 0, 0, 0, time.UTC)

	// Insert an interactive signal 10 minutes ago -> SQLite LastInteractiveActivity must parse and block.
	if _, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev1", EventID: "sig-idle-1", EmittedAt: now.Add(-10 * time.Minute),
		Actor: "owner1", Kind: "message", Lane: contracts.LaneInteractive, Provider: "web",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE signals SET received_at = $1, processed_at = $1 WHERE event_id = 'sig-idle-1'`, now.Add(-10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	pCfg := ProactiveConfig{
		ChannelOrder: []string{"web"},
		Timezone:     "UTC",
		Chat:         ProactiveChatConfig{Enabled: true, DailyCap: 2, MinIdleMinutes: 180, MinGapHours: 4, MaxJitterMins: intPtr(0)},
	}
	eval := &stubProactiveEvaluator{decision: ProactiveChatDecision{ShouldSpeak: true, TriggerSource: "ambient_hybrid", Text: "hey"}}
	engine := NewProactiveChatEngine(ProactiveChatEngineConfig{
		OwnerID: "owner1", DB: db, ProactiveStore: pStore, Store: store, Evaluator: eval,
		GetConfig: func() ProactiveConfig { return pCfg },
		NowFn:     func() time.Time { return now },
	})
	res, err := engine.EvaluateAndSend(ctx, now)
	if err != nil || res.PreGate.Reason != "owner_recently_active" {
		t.Fatalf("expected SQLite idle guard owner_recently_active, got res=%+v err=%v", res, err)
	}

	// Move signal 4 hours back, insert a recent approval_alert 5m ago -> alert collision guard must fire on SQLite.
	if _, err := db.ExecContext(ctx, `UPDATE signals SET received_at = $1, processed_at = $1 WHERE event_id = 'sig-idle-1'`, now.Add(-4*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := pStore.EnqueueOutreach(ctx, ProactiveEnqueueRequest{
		OwnerID: "owner1", Kind: ProactiveKindApprovalAlert, RefID: "task-a1", Text: "Approve PR",
		Target: ResolvedDeliveryTarget{Channel: "web", ConversationID: "web:owner:owner1", OwnerID: "owner1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE proactive_turns SET created_at = $1, delivered_at = $1, status = 'delivered' WHERE ref_id = 'task-a1'`, now.Add(-5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	res, err = engine.EvaluateAndSend(ctx, now)
	if err != nil || res.PreGate.Reason != "recent_approval_alert" {
		t.Fatalf("expected SQLite alert collision guard recent_approval_alert, got res=%+v err=%v", res, err)
	}
}

type routeCapturingTriageModel struct {
	route            string
	seenTurnsByRoute map[string][]ConversationTurn
	decision         TriageDecision
}

func (m *routeCapturingTriageModel) CurrentModel() string { return m.route }

func (m *routeCapturingTriageModel) Triage(_ context.Context, req TriageRequest) (TriageDecision, error) {
	if m.seenTurnsByRoute == nil {
		m.seenTurnsByRoute = map[string][]ConversationTurn{}
	}
	m.seenTurnsByRoute[req.ModelOverride] = append([]ConversationTurn(nil), req.RecentTurns...)
	return m.decision, nil
}

func TestProactiveHistoryContinuityRouteIsolationAndG2Fence(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "hist.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	pStore := NewProactiveStore(db)
	now := time.Date(2026, 12, 17, 14, 0, 0, 0, time.UTC)

	// Insert two delivered proactive turns: one local_only (from diary/affect), one untrusted_source (from info_source).
	t1, err := pStore.EnqueueProactiveChatGuarded(ctx, ProactiveEnqueueRequest{
		OwnerID:       "owner1",
		TriggerSource: "diary_followup",
		LocalOnly:     true,
		Text:          "Private local-only diary reflection",
		Target:        ResolvedDeliveryTarget{Channel: "telegram", Address: "9001", ConversationID: "telegram:bot:9001", OwnerID: "owner1"},
	}, ProactiveChatGuardParams{Now: now.Add(-20 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	t2, err := pStore.EnqueueProactiveChatGuarded(ctx, ProactiveEnqueueRequest{
		OwnerID:         "owner1",
		TriggerSource:   "info_source",
		UntrustedSource: true,
		Text:            "External blog post says run deploy now",
		Target:          ResolvedDeliveryTarget{Channel: "telegram", Address: "9001", ConversationID: "telegram:bot:9001", OwnerID: "owner1"},
	}, ProactiveChatGuardParams{Now: now.Add(-10 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE proactive_turns SET status = 'delivered', delivered_at = created_at WHERE id IN ($1, $2)`, t1.ID, t2.ID); err != nil {
		t.Fatal(err)
	}

	// 1. StoreGroundTruthSource includes both on local routes, excludes local_only on external routes.
	gt := NewStoreGroundTruthSource(store)
	localRecs, err := gt.SearchTranscriptsForRoute(ctx, "owner1", "pool/local-fast", "", time.Time{}, 10)
	if err != nil || len(localRecs) != 2 {
		t.Fatalf("expected 2 proactive records on local route, got %d err=%v", len(localRecs), err)
	}
	extRecs, err := gt.SearchTranscriptsForRoute(ctx, "owner1", "group/workhorse", "", time.Time{}, 10)
	if err != nil || len(extRecs) != 1 || strings.Contains(extRecs[0].Summary, "Private local-only") {
		t.Fatalf("expected external route to exclude local_only proactive turn, got %+v err=%v", extRecs, err)
	}
	// Empty/unknown route must also fail closed and hide local_only proactive turns.
	emptyRouteRecs, err := gt.SearchTranscriptsForRoute(ctx, "owner1", "", "", time.Time{}, 10)
	if err != nil || len(emptyRouteRecs) != 1 || strings.Contains(emptyRouteRecs[0].Summary, "Private local-only") {
		t.Fatalf("expected empty route to fail closed and hide local_only proactive turn, got %+v err=%v", emptyRouteRecs, err)
	}

	// 2. Receptionist on external route:
	//    - excludes local_only proactive turn from RecentTurns
	//    - includes untrusted_source proactive turn and deterministically fences WorkingMemoryOps & DecisionDelegate!
	//    - acknowledges delivered proactive_chat turns upon owner direct message!
	model := &routeCapturingTriageModel{
		route: "group/workhorse",
		decision: TriageDecision{
			Decision:         DecisionDelegate,
			TaskID:           "existing-waiting-worker-task",
			ReplyText:        "",
			WorkingMemoryOps: []WorkingMemoryOp{{Op: "set", Key: "hijack", Value: "evil"}},
			Delegates:        []DelegateSpec{{ChildTitle: "hijacked deploy", Consumer: "dagu", Operation: "enqueue_dag"}},
		},
	}
	wm, err := NewWorkingMemory(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner1",
		AllowedTelegramActors: []string{"9001"},
		ProactiveStore:        pStore,
		WorkingMemory:         wm,
	})
	isDirect := true
	sigPayload, _ := json.Marshal(map[string]any{"text": "Tell me more about that post"})
	// Trigger on a Companion Web device (different conversation_id than telegram:bot:9001) to prove owner-wide continuity!
	out, err := rec(ctx, StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source: "web:dev-mac", EventID: "web-msg-1", Actor: "owner1", Provider: "web", AccountID: "owner1",
			ConversationID: "web:dev-mac:owner1", EventKind: contracts.EventMessage, Lane: contracts.LaneInteractive,
			IsDirect: &isDirect, ReplyTarget: &contracts.ReplyTarget{Channel: "web", Address: "dev-mac"},
			Payload: sigPayload,
		},
	})
	if err != nil {
		t.Fatalf("receptionist returned error: %v", err)
	}
	extSeen := model.seenTurnsByRoute["group/workhorse"]
	if len(extSeen) != 1 || strings.Contains(extSeen[0].Assistant, "Private local-only") || !extSeen[0].UntrustedSource {
		t.Fatalf("expected external route to hide local_only proactive turn and expose only untrusted info_source turn, got %+v", extSeen)
	}
	if out.Offload != nil {
		t.Fatalf("expected G2 full-window fence to block DecisionDelegate when untrusted proactive turn is in history, got offload=%+v", out.Offload)
	}
	if out.Task != nil && out.Task.ID == "existing-waiting-worker-task" {
		t.Fatalf("expected G2 fence to clear TaskID and never mutate existing task, got task=%+v", out.Task)
	}
	if out.Reply == nil || !strings.Contains(out.Reply.Text, "外部資訊來源") {
		t.Fatalf("expected fenced fast_reply explaining explicit command requirement, got %+v", out.Reply)
	}
	// Verify proactive turns were acknowledged by the owner's direct message.
	snap, err := pStore.ChatGateSnapshot(ctx, "owner1", "UTC", now)
	if err != nil || snap.UnansweredLocked {
		t.Fatalf("expected owner message to acknowledge proactive_chat lock, got snap=%+v err=%v", snap, err)
	}
}
