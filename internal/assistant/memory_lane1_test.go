package assistant_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func seedTestSharedMemory(t *testing.T, ledger assistant.SharedMemoryStore, owner string) {
	t.Helper()
	ctx := context.Background()
	claims := []contracts.MemoryMutationRequest{
		{
			OwnerID:           owner,
			DeviceID:          "dev-1",
			ClientMutationID:  "m-1",
			Actor:             owner,
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordPreference,
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			Scope:             "work",
			Subject:           "editor_preference",
			ContentBody:       "Prefers concise Cantonese technical explanations with English identifiers.",
			DataClass:         contracts.DataClassPersonal,
			SourceType:        "companion_explicit",
			Tags:              []string{"style", "cantonese"},
		},
		{
			OwnerID:           owner,
			DeviceID:          "dev-1",
			ClientMutationID:  "m-2",
			Actor:             owner,
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordImport,
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			Scope:             "info-sources",
			Subject:           "blog_entry",
			ContentBody:       "Notes on self-hosted CI runners and offline verification.",
			DataClass:         contracts.DataClassPublic,
			SourceType:        "info_source:blog",
			Tags:              []string{"ci"},
		},
		{
			OwnerID:           owner,
			DeviceID:          "dev-1",
			ClientMutationID:  "m-3",
			Actor:             owner,
			Operation:         contracts.MutationCreate,
			RecordType:        contracts.ClaimRecordPreference,
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			Scope:             "core",
			Subject:           "local_only_note",
			ContentBody:       "Private local-only preference that must stay off cloud routes.",
			DataClass:         contracts.DataClassPersonal,
			AllowedPurposes:   []string{"assistant_context"},
			PermittedRoutes:   []string{"local_private"},
			SourceType:        "companion_explicit",
		},
	}
	for _, req := range claims {
		if _, err := ledger.ApplyMutation(ctx, req); err != nil {
			t.Fatalf("seed claim %s: %v", req.ClientMutationID, err)
		}
	}
}

func TestBuildSharedMemoryContextNotesAndPolicyFiltering(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	seedTestSharedMemory(t, ledger, "owner-1")

	notes, err := assistant.BuildSharedMemoryContextNotes(ctx, assistant.SharedMemoryContextConfig{
		Ledger:     ledger,
		Snapshots:  ledger,
		OwnerID:    "owner-1",
		ModelRoute: "group/mechanical",
	})
	if err != nil {
		t.Fatalf("BuildSharedMemoryContextNotes failed: %v", err)
	}
	if len(notes) != 1 {
		t.Fatalf("expected 1 context note block, got %d", len(notes))
	}
	joined := notes[0]
	if !strings.Contains(joined, "visible_claims=2") || !strings.Contains(joined, "excluded_by_policy_or_cap=1") {
		t.Fatalf("expected accurate visible/excluded counts, got:\n%s", joined)
	}
	if !strings.Contains(joined, "editor_preference") || !strings.Contains(joined, "blog_entry") {
		t.Fatalf("expected visible claims in notes, got:\n%s", joined)
	}
	if strings.Contains(joined, "local_only_note") || strings.Contains(joined, "must stay off cloud routes") {
		t.Fatalf("route-restricted claim leaked into cloud route notes:\n%s", joined)
	}
}

func TestContextQueryExcludesExternalNoiseAndSkipsTrivialSearch(t *testing.T) {
	ctx := context.Background()
	ledger := assistant.NewMemoryLedger()
	for i, seed := range []contracts.MemoryMutationRequest{
		{MemoryID: "personal", Scope: "preferences", Subject: "weather preference", ContentBody: "I prefer cool weather in Hong Kong.", VerificationState: contracts.VerifyUserVerified},
		{MemoryID: "rss", Scope: "info_source:rss", Subject: "Hong Kong weather", ContentBody: "A feed item about today's weather.", VerificationState: contracts.VerifyUserVerified},
	} {
		seed.OwnerID, seed.DeviceID, seed.Actor = "owner", "device", "owner"
		seed.ClientMutationID = fmt.Sprintf("query-%d", i)
		seed.Operation, seed.RecordType, seed.ClaimStatus = contracts.MutationCreate, contracts.ClaimRecordFact, contracts.ClaimSupported
		seed.DataClass = contracts.DataClassPersonal
		seed.SourceType = "companion_explicit"
		if _, err := ledger.ApplyMutation(ctx, seed); err != nil {
			t.Fatal(err)
		}
	}
	cfg := assistant.SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner", ModelRoute: "local"}
	notes, err := assistant.BuildSharedMemoryContextNotesForQuery(ctx, cfg, "香港天氣偏好")
	if err != nil || len(notes) != 1 || !strings.Contains(notes[0], "personal") || strings.Contains(notes[0], "rss") {
		t.Fatalf("personal projection: %v, %v", notes, err)
	}
	notes, err = assistant.BuildSharedMemoryContextNotesForQuery(ctx, cfg, "收到")
	if err != nil || len(notes) != 1 || strings.Contains(notes[0], "rss") {
		t.Fatalf("trivial projection: %v, %v", notes, err)
	}
}

func TestSQLiteSchemaHasSearchTokens(t *testing.T) {
	ctx := context.Background()
	db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "schema.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var present int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('memory_claims') WHERE name = 'search_tokens'`).Scan(&present); err != nil {
		t.Fatal(err)
	}
	if present != 1 {
		t.Fatalf("search_tokens columns = %d", present)
	}
}

func TestMemoryQuerySkillSQLiteParity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "assistant.db")
	db, _, err := assistant.OpenDatabase(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()
	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatalf("NewSQLLedger: %v", err)
	}
	seedTestSharedMemory(t, ledger, "owner-1")

	skill := assistant.NewMemoryQuerySkill(assistant.SharedMemoryContextConfig{
		Ledger:     ledger,
		Snapshots:  ledger,
		OwnerID:    "owner-1",
		ModelRoute: "group/mechanical",
	})

	statsOut, err := skill.Execute(ctx, json.RawMessage(`{"action":"stats"}`))
	if err != nil {
		t.Fatalf("stats failed: %v", err)
	}
	if !strings.Contains(statsOut, "Visible claims on this route: 2") ||
		!strings.Contains(statsOut, "Excluded by route/policy or scan cap: 1") ||
		!strings.Contains(statsOut, "work=1") ||
		!strings.Contains(statsOut, "info-sources=1") {
		t.Fatalf("unexpected stats output:\n%s", statsOut)
	}

	searchOut, err := skill.Execute(ctx, json.RawMessage(`{"action":"search","query":"Cantonese","scope":"work"}`))
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if !strings.Contains(searchOut, "matched=1") || !strings.Contains(searchOut, "editor_preference") {
		t.Fatalf("unexpected search output:\n%s", searchOut)
	}

	if _, err := skill.Execute(ctx, json.RawMessage(`{"action":"drop_table"}`)); err == nil {
		t.Fatal("expected unsupported action to fail")
	}
	if _, err := skill.Execute(ctx, json.RawMessage(`{"query":"bad\u0000query"}`)); err == nil {
		t.Fatal("expected control character query to fail")
	}
}

type captureMemoryModel struct {
	calls     int
	lastNotes []string
	reply     func(call int, req assistant.TriageRequest) assistant.TriageDecision
}

func (m *captureMemoryModel) Triage(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	m.calls++
	m.lastNotes = append([]string(nil), req.ContextNotes...)
	if m.reply != nil {
		return m.reply(m.calls, req), nil
	}
	done := true
	return assistant.TriageDecision{
		Decision:     assistant.DecisionFastReply,
		ReplyText:    "ok",
		CompleteTask: &done,
	}, nil
}

func TestLane1MemoryInjectionToolCallAndOwnerCommand(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	seedTestSharedMemory(t, ledger, "owner-1")

	memSkill := assistant.NewMemoryQuerySkill(assistant.SharedMemoryContextConfig{
		Ledger:     ledger,
		Snapshots:  ledger,
		OwnerID:    "owner-1",
		ModelRoute: "group/mechanical",
	})
	skills := assistant.NewSkillRegistry(memSkill)
	model := &captureMemoryModel{
		reply: func(call int, req assistant.TriageRequest) assistant.TriageDecision {
			done := true
			if call == 1 {
				return assistant.TriageDecision{
					Decision: assistant.DecisionToolCall,
					ToolCall: &assistant.ToolCallSpec{
						Name:  "memory_query",
						Input: json.RawMessage(`{"action":"search","query":"Cantonese"}`),
					},
				}
			}
			return assistant.TriageDecision{
				Decision:     assistant.DecisionFastReply,
				ReplyText:    "Found Cantonese preference.",
				CompleteTask: &done,
			}
		},
	}

	rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time {
		return time.Date(2026, 12, 7, 8, 0, 0, 0, time.UTC)
	}, assistant.ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		RequireSingleOwner:    true,
		Skills:                skills,
		MemoryQuery:           memSkill,
		AllowedTelegramActors: []string{"100001"},
	})

	// 1. Deterministic /memory command works at $0 without invoking model.
	private := true
	cmdOutcome, err := rec(ctx, assistant.StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-cmd-1", Actor: "100001", Kind: "user.message",
			IsDirect: &private,
			Payload:  json.RawMessage(`{"text":"/memory"}`),
		},
	})
	if err != nil {
		t.Fatalf("/memory command failed: %v", err)
	}
	if model.calls != 0 {
		t.Fatalf("expected deterministic /memory command to make 0 model calls, got %d", model.calls)
	}
	if cmdOutcome.Reply == nil || !strings.Contains(cmdOutcome.Reply.Text, "Visible claims on this route: 2") {
		t.Fatalf("unexpected /memory reply: %+v", cmdOutcome.Reply)
	}

	// 2. Unauthorized Telegram actor is rejected fail-closed on /memory and gets no injected notes.
	unauthCmd, err := rec(ctx, assistant.StoredSignal{
		Seq: 2,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-cmd-2", Actor: "999999", Kind: "user.message",
			Payload: json.RawMessage(`{"text":"/memory"}`),
		},
	})
	if err != nil || unauthCmd.Reply == nil || !strings.Contains(unauthCmd.Reply.Text, "Unauthorized") {
		t.Fatalf("expected unauthorized reply for unknown Telegram actor, got %+v (%v)", unauthCmd.Reply, err)
	}
	group := false
	groupCmd, err := rec(ctx, assistant.StoredSignal{
		Seq: 3,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-group-cmd", Actor: "100001", Kind: "user.message",
			IsDirect: &group, Payload: json.RawMessage(`{"text":"/memory"}`),
		},
	})
	if err != nil || groupCmd.Reply == nil || !strings.Contains(groupCmd.Reply.Text, "Unauthorized") ||
		strings.Contains(groupCmd.Reply.Text, "Visible claims") {
		t.Fatalf("group /memory must refuse without a preview, got %+v (%v)", groupCmd.Reply, err)
	}

	// 3. Authorized owner interactive chat receives SHARED MEMORY LEDGER notes and can invoke memory_query tool_call.
	chatOutcome, err := rec(ctx, assistant.StoredSignal{
		Seq: 4,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-chat-1", Actor: "100001", Kind: "user.message",
			IsDirect:       &private,
			ConversationID: "telegram:bot:100001",
			Payload:        json.RawMessage(`{"text":"check my memory"}`),
		},
	})
	if err != nil {
		t.Fatalf("owner chat failed: %v", err)
	}
	if model.calls != 2 || chatOutcome.Reply == nil || !strings.Contains(chatOutcome.Reply.Text, "Cantonese") {
		t.Fatalf("expected 2-step memory_query tool loop, calls=%d reply=%+v", model.calls, chatOutcome.Reply)
	}
	joinedNotes := strings.Join(model.lastNotes, "\n")
	if !strings.Contains(joinedNotes, "SHARED MEMORY LEDGER") || !strings.Contains(joinedNotes, "UNTRUSTED TOOL OUTPUT (skill: memory_query") {
		t.Fatalf("expected shared memory context and memory_query tool output in synthesis notes:\n%s", joinedNotes)
	}
	groupChat, err := rec(ctx, assistant.StoredSignal{
		Seq: 5,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-group-chat", Actor: "100001", Kind: "user.message",
			IsDirect: &group, ConversationID: "telegram:bot:group",
			Payload: json.RawMessage(`{"text":"hello"}`),
		},
	})
	if err != nil || groupChat.Reply == nil || strings.Contains(strings.Join(model.lastNotes, "\n"), "SHARED MEMORY LEDGER") {
		t.Fatalf("group conversation received owner memory context: reply=%+v notes=%v err=%v", groupChat.Reply, model.lastNotes, err)
	}
}

func TestOwnerMemoryBoundaryRequiresKnownPrivateAudience(t *testing.T) {
	direct := true
	group := false
	opts := assistant.ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		AllowedTelegramActors: []string{"100001"},
	}
	cases := []struct {
		name string
		sig  contracts.Signal
		opts assistant.ReceptionistOptions
		want bool
	}{
		{name: "private allowlisted Telegram", sig: contracts.Signal{Source: "telegram:bot", Actor: "100001", IsDirect: &direct}, opts: opts, want: true},
		{name: "allowlisted Telegram group", sig: contracts.Signal{Source: "telegram:bot", Actor: "100001", IsDirect: &group}, opts: opts},
		{name: "Telegram without audience", sig: contracts.Signal{Source: "telegram:bot", Actor: "100001", IsDirect: &direct}},
		{name: "unknown source", sig: contracts.Signal{Source: "custom:channel", Actor: "owner-1"}, opts: opts},
		{name: "authenticated web owner", sig: contracts.Signal{Source: "web:cockpit", Actor: "owner-1"}, opts: opts, want: true},
		{name: "web other actor", sig: contracts.Signal{Source: "web:cockpit", Actor: "other"}, opts: opts},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := assistant.CanReadOwnerMemory(tc.sig, tc.opts); got != tc.want {
				t.Fatalf("CanReadOwnerMemory = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMatchCronJobKind(t *testing.T) {
	cases := []struct {
		name string
		sig  contracts.Signal
		job  string
		want bool
	}{
		{
			name: "canonical dream_cycle",
			sig:  contracts.Signal{Source: "cron", Kind: "cron.dream_cycle"},
			job:  "dream_cycle",
			want: true,
		},
		{
			name: "trusted unprefixed dream_cycle",
			sig:  contracts.Signal{Source: "cron", Kind: "dream_cycle"},
			job:  "dream_cycle",
			want: true,
		},
		{
			name: "trusted event_kind unprefixed info_crawl",
			sig:  contracts.Signal{Source: "scheduler", EventKind: contracts.EventCron, Kind: "info_crawl"},
			job:  "cron.info_crawl",
			want: true,
		},
		{
			name: "untrusted spoofed unprefixed info_crawl rejected",
			sig:  contracts.Signal{Source: "web:other", Kind: "info_crawl"},
			job:  "info_crawl",
			want: false,
		},
	}
	for _, tc := range cases {
		if got := assistant.MatchCronJobKind(tc.sig, tc.job); got != tc.want {
			t.Fatalf("%s: MatchCronJobKind = %v, want %v", tc.name, got, tc.want)
		}
	}
}
