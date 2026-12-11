package assistant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type capturedChatReq struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

func TestContextFreezeMemoryPersonaDiaryNonDestructive(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	store := NewMemoryStore()
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatalf("NewSQLLedger: %v", err)
	}
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "mut-mem-1",
		Actor:             "owner-1",
		Operation:         contracts.MutationCreate,
		MemoryID:          "mem-frozen-test-1",
		RecordType:        contracts.ClaimRecordFact,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Scope:             "core",
		Subject:           "coffee",
		ContentBody:       "Owner drinks oat latte.",
		SourceType:        "companion_explicit",
		Pinned:            true,
	}); err != nil {
		t.Fatalf("seed memory claim: %v", err)
	}

	profiles := NewOwnerProfileStore(db)
	if _, err := profiles.Save(ctx, "owner-1", "OwnerOne", "Profile context note.", 0); err != nil {
		t.Fatalf("save owner profile: %v", err)
	}

	wm, err := NewWorkingMemory(dir, nil)
	if err != nil {
		t.Fatalf("NewWorkingMemory: %v", err)
	}
	baseSig := contracts.Signal{
		Source:         "web:cockpit",
		EventID:        "wm-seed",
		Actor:          "owner-1",
		Kind:           "user.message",
		ConversationID: "web:cockpit",
	}
	if err := wm.apply(baseSig, []WorkingMemoryOp{{Op: "set", Key: "active_topic", Value: "freeze test"}}); err != nil {
		t.Fatalf("seed working memory: %v", err)
	}

	affect := NewAffectStore(db)
	if _, err := affect.SaveSettings(ctx, "owner-1", true, AffectModeCompanion); err != nil {
		t.Fatalf("save affect settings: %v", err)
	}
	if _, err := affect.ApplyTurn(ctx, "owner-1", "", &AffectEvent{Mood: "warm", Focus: "closeness"}); err != nil {
		t.Fatalf("seed affect turn: %v", err)
	}

	seStore, err := NewSelfEvolveStore(db, ledger)
	if err != nil {
		t.Fatalf("NewSelfEvolveStore: %v", err)
	}
	if _, err := seStore.SaveSettings(ctx, SelfEvolveSettings{
		OwnerID:               "owner-1",
		DiaryEnabled:          true,
		SleepEnabled:          true,
		AutoApplyPersonaNotes: true,
		Timezone:              "UTC",
		DiaryReviewEnabled:    true,
		DiaryReviewTime:       "04:00",
	}); err != nil {
		t.Fatalf("save self-evolve settings: %v", err)
	}
	if _, err := seStore.AppendDiary(ctx, "owner-1", "", "Went for a long walk today.", "walk summary", "seed-1"); err != nil {
		t.Fatalf("append diary: %v", err)
	}
	if _, err := seStore.txApplyObsForTest(ctx, "owner-1", "Observing calm tone."); err != nil {
		t.Fatalf("seed observations: %v", err)
	}

	var mu sync.Mutex
	var captured []capturedChatReq
	var nextToolCall bool
	var toolToCall string
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req capturedChatReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		captured = append(captured, req)
		tc := nextToolCall
		tn := toolToCall
		nextToolCall = false
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if tc {
			_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"tool_call\",\"tool_call\":{\"name\":\"` + tn + `\",\"input\":{}}}"}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"reply_text\":\"ok\",\"complete_task\":true,\"working_memory_ops\":[{\"op\":\"set\",\"key\":\"new_slot\",\"value\":\"should_not_write\"}],\"diary_append\":{\"entry\":\"should not append\",\"summary\":\"nope\"},\"affect_event\":{\"mood\":\"annoyed\"},\"memory_proposals\":[{\"scope\":\"core\",\"record_type\":\"fact\",\"subject\":\"blocked\",\"statement\":\"should not stage\"}]}"}}]}`))
	}))
	defer hub.Close()

	var memFrozen, personaFrozen, diaryFrozen bool
	isMemFrozen := func() bool { return memFrozen }
	isPersonaFrozen := func() bool { return personaFrozen }
	isDiaryFrozen := func() bool { return diaryFrozen }

	seEngine := NewSelfEvolveEngine(seStore, nil, nil)
	seEngine.SetFreezeChecks(isDiaryFrozen, isPersonaFrozen)

	client := NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
	client.SetPersonaPrompt("Base Persona Card Voice")

	memSkill := NewMemoryQuerySkill(SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner-1"})
	diarySkill := NewDiaryQuerySkill(seEngine, "owner-1", "")

	rec := DefaultReceptionistWithOptions(store, client, nil, func() time.Time { return time.Now().UTC() }, ReceptionistOptions{
		AuthorizedOwnerID:   "owner-1",
		WorkingMemory:       wm,
		MemoryLedger:        ledger,
		MemoryOwnerID:       "owner-1",
		MemoryQuery:         memSkill,
		OwnerProfileStore:   profiles,
		OwnerProfileOwnerID: "owner-1",
		AffectStore:         affect,
		AffectOwnerID:       "owner-1",
		SelfEvolve:          seEngine,
		SelfEvolveOwnerID:   "owner-1",
		Skills:              NewSkillRegistry(memSkill, diarySkill),
		MemoryDisabled:      isMemFrozen,
		PersonaDisabled:     isPersonaFrozen,
		DiaryDisabled:       isDiaryFrozen,
	})

	direct := true
	sendMsg := func(evID, text string) TriageOutcome {
		p, _ := json.Marshal(map[string]string{"text": text})
		sig := contracts.Signal{
			Source:         "web:cockpit",
			EventID:        evID,
			Actor:          "owner-1",
			Kind:           "user.message",
			ConversationID: "web:cockpit",
			IsDirect:       &direct,
			Payload:        p,
			ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		}
		out, err := rec(ctx, StoredSignal{Signal: sig})
		if err != nil {
			t.Fatalf("rec(%s) failed: %v", evID, err)
		}
		if out.afterCommit != nil {
			out.afterCommit()
		}
		return out
	}

	// Freeze all three layers.
	memFrozen, personaFrozen, diaryFrozen = true, true, true
	client.SetPersonaDisabled(true)

	sendMsg("ev-frozen-1", "hello")
	mu.Lock()
	req1 := captured[len(captured)-1]
	mu.Unlock()
	joined1 := req1.Messages[0].Content
	for _, msg := range req1.Messages[1:] {
		joined1 += "\n" + msg.Content
	}
	for _, forbidden := range []string{
		"Base Persona Card Voice",
		"SHARED MEMORY LEDGER",
		"Owner drinks oat latte.",
		"OWNER PROFILE (USER.md",
		"Profile context note.",
		"VOLATILE WORKING MEMORY",
		"freeze test",
		"SELF-EVOLVE PERSONA NOTES",
		"Went for a long walk today.",
		"Observing calm tone.",
		"EPHEMERAL PERSONA AFFECT STATE",
		"memory_proposals",
		"diary_append",
		"working_memory_ops",
	} {
		if strings.Contains(joined1, forbidden) {
			t.Fatalf("frozen turn leaked %q into prompt", forbidden)
		}
	}

	// Verify frozen turns do not mutate working memory, diary, affect, or memory proposals.
	if note := wm.notes(baseSig); !strings.Contains(note, "freeze test") || strings.Contains(note, "should_not_write") {
		t.Fatalf("working memory unexpectedly modified while frozen: %q", note)
	}
	if entries, err := seStore.SearchDiary(ctx, "owner-1", "", "", "", 10, 0); err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 preserved diary entry, got err=%v len=%d", err, len(entries))
	}
	if candStore := memoryCandidateStoreFor(ledger); candStore != nil {
		if cands, err := candStore.ListPending(ctx, "owner-1"); err != nil || len(cands) != 0 {
			t.Fatalf("expected 0 memory candidates while frozen, got err=%v len=%d", err, len(cands))
		}
	}
	if st, err := affect.GetState(ctx, "owner-1", ""); err != nil || st.Mood != "warm" {
		t.Fatalf("expected affect mood preserved as warm while persona frozen, got err=%v st=%+v", err, st)
	}

	// Verify /memory command still displays preserved memory with frozen note.
	memCmdOut := sendMsg("ev-frozen-cmd", "/memory")
	if memCmdOut.Reply == nil || !strings.Contains(memCmdOut.Reply.Text, "frozen") || !strings.Contains(memCmdOut.Reply.Text, "Owner drinks oat latte.") {
		t.Fatalf("unexpected /memory output while frozen: %+v", memCmdOut.Reply)
	}

	// Verify memory_query and diary_query tool calls are refused cleanly while frozen.
	mu.Lock()
	nextToolCall, toolToCall = true, "memory_query"
	mu.Unlock()
	mqOut := sendMsg("ev-frozen-mq", "check memory")
	if mqOut.Reply == nil || !strings.Contains(mqOut.Reply.Text, "frozen") {
		t.Fatalf("expected frozen notice for memory_query, got %+v", mqOut.Reply)
	}
	mu.Lock()
	nextToolCall, toolToCall = true, "diary_query"
	mu.Unlock()
	dqOut := sendMsg("ev-frozen-dq", "check diary")
	if dqOut.Reply == nil || !strings.Contains(dqOut.Reply.Text, "frozen") {
		t.Fatalf("expected frozen notice for diary_query, got %+v", dqOut.Reply)
	}

	// Verify RunDailyDiaryReview and RunSleep skip cleanly while diary is frozen without clearing settings.
	revRes, err := seEngine.RunDailyDiaryReview(ctx, RunDiaryReviewOptions{OwnerID: "owner-1", Force: true})
	if err != nil || revRes.Status != "skipped_disabled" {
		t.Fatalf("expected skipped_disabled for diary review while frozen, got err=%v res=%+v", err, revRes)
	}
	sleepRes, err := seEngine.RunSleep(ctx, RunSleepOptions{OwnerID: "owner-1", ForceIdle: true})
	if err != nil || sleepRes.Status != "skipped_disabled" {
		t.Fatalf("expected skipped_disabled for sleep while frozen, got err=%v res=%+v", err, sleepRes)
	}
	if st, err := seStore.GetSettings(ctx, "owner-1"); err != nil || !st.DiaryEnabled || !st.SleepEnabled || !st.DiaryReviewEnabled {
		t.Fatalf("expected SelfEvolveSettings preserved during freeze, got err=%v st=%+v", err, st)
	}

	// Unfreeze all layers: all preserved context immediately returns.
	memFrozen, personaFrozen, diaryFrozen = false, false, false
	client.SetPersonaDisabled(false)
	sendMsg("ev-unfrozen-1", "hello again")
	mu.Lock()
	req2 := captured[len(captured)-1]
	mu.Unlock()
	joined2 := req2.Messages[0].Content
	for _, msg := range req2.Messages[1:] {
		joined2 += "\n" + msg.Content
	}
	for _, expected := range []string{
		"Base Persona Card Voice",
		"Owner drinks oat latte.",
		"Profile context note.",
		"freeze test",
		"Went for a long walk today.",
		"Observing calm tone.",
		"EPHEMERAL PERSONA AFFECT STATE",
	} {
		if !strings.Contains(joined2, expected) {
			t.Fatalf("expected %q to return after unfreezing", expected)
		}
	}
}

func (s *SelfEvolveStore) txApplyObsForTest(ctx context.Context, ownerID, obs string) (SelfEvolvePersonaState, error) {
	now := s.nowFn().UTC()
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO self_evolve_persona_state (owner_id, persona_id, version, diary_summary, observations, updated_at)
		 VALUES ($1, $2, 1, 'sum', $3, $4)
		 ON CONFLICT (owner_id, persona_id) DO UPDATE SET version=excluded.version, observations=excluded.observations, updated_at=excluded.updated_at`,
		ownerID, defaultSelfEvolvePersonaID, obs, now,
	); err != nil {
		return SelfEvolvePersonaState{}, err
	}
	return s.GetPersonaState(ctx, ownerID, defaultSelfEvolvePersonaID)
}

func TestLane1FallbackReevaluatesRoutePolicies(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, _, err := OpenDatabase(ctx, filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()

	store := NewMemoryStore()
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatalf("NewSQLLedger: %v", err)
	}
	// Seed one local-only restricted memory claim and one general claim.
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "mut-local-only",
		Actor:             "owner-1",
		Operation:         contracts.MutationCreate,
		MemoryID:          "mem-local-secret",
		RecordType:        contracts.ClaimRecordFact,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassRestricted,
		PermittedRoutes:   []string{"pool/local-*"},
		Scope:             "core",
		Subject:           "local_secret",
		ContentBody:       "SECRET_LOCAL_ONLY_TOKEN_DATA",
		SourceType:        "companion_explicit",
		Pinned:            true,
	}); err != nil {
		t.Fatalf("seed local-only claim: %v", err)
	}
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "dev-1",
		ClientMutationID:  "mut-public-ok",
		Actor:             "owner-1",
		Operation:         contracts.MutationCreate,
		MemoryID:          "mem-public-ok",
		RecordType:        contracts.ClaimRecordFact,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Scope:             "core",
		Subject:           "timezone",
		ContentBody:       "PUBLIC_SAFE_PREF",
		SourceType:        "companion_explicit",
		Pinned:            true,
	}); err != nil {
		t.Fatalf("seed public claim: %v", err)
	}

	seStore, err := NewSelfEvolveStore(db, ledger)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seStore.SaveSettings(ctx, SelfEvolveSettings{
		OwnerID:      "owner-1",
		DiaryEnabled: true,
		Timezone:     "UTC",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := seStore.AppendDiary(ctx, "owner-1", "", "PRIVATE_LOCAL_DIARY_NOTE", "", "seed-d1"); err != nil {
		t.Fatal(err)
	}
	seEngine := NewSelfEvolveEngine(seStore, nil, nil)

	var reqs []capturedChatReq
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req capturedChatReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatal(err)
		}
		reqs = append(reqs, req)
		if req.Model == "pool/local-fast" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"reply_text\":\"fallback ok\",\"complete_task\":true}"}}]}`))
	}))
	defer hub.Close()

	client := NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
	client.SetFallbackModel("group/external-cloud")
	memSkill := NewMemoryQuerySkill(SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner-1"})

	rec := DefaultReceptionistWithOptions(store, client, nil, nil, ReceptionistOptions{
		AuthorizedOwnerID: "owner-1",
		MemoryQuery:       memSkill,
		SelfEvolve:        seEngine,
		SelfEvolveOwnerID: "owner-1",
		DiaryRouteAllowed: func(route string) bool {
			return IsLocalModelRoute(route)
		},
	})

	direct := true
	out, err := rec(ctx, StoredSignal{Signal: contracts.Signal{
		Source:         "web:cockpit",
		EventID:        "route-fb-1",
		Actor:          "owner-1",
		Kind:           "user.message",
		ConversationID: "web:cockpit",
		IsDirect:       &direct,
		Payload:        json.RawMessage(`{"text":"hello"}`),
		ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
	}})
	if err != nil {
		t.Fatalf("expected Lane 1 fallback to succeed, got: %v", err)
	}
	if out.Reply == nil || out.Reply.Text != "fallback ok" {
		t.Fatalf("unexpected reply: %+v", out.Reply)
	}
	if len(reqs) != 2 || reqs[0].Model != "pool/local-fast" || reqs[1].Model != "group/external-cloud" {
		t.Fatalf("unexpected model sequence: %+v", reqs)
	}
	localPayload := reqs[0].Messages[1].Content
	extPayload := reqs[1].Messages[1].Content
	if !strings.Contains(localPayload, "SECRET_LOCAL_ONLY_TOKEN_DATA") || !strings.Contains(localPayload, "PRIVATE_LOCAL_DIARY_NOTE") {
		t.Fatalf("expected primary local request to include local-only memory and diary, got %q", localPayload)
	}
	if strings.Contains(extPayload, "SECRET_LOCAL_ONLY_TOKEN_DATA") || strings.Contains(extPayload, "PRIVATE_LOCAL_DIARY_NOTE") {
		t.Fatalf("external fallback request leaked local-only memory or diary: %q", extPayload)
	}
	if !strings.Contains(extPayload, "PUBLIC_SAFE_PREF") {
		t.Fatalf("expected external fallback request to retain non-restricted memory, got %q", extPayload)
	}
}
