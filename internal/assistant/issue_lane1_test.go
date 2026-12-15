package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubIssueLane1Model struct {
	decision TriageDecision
}

func (m *stubIssueLane1Model) Triage(_ context.Context, _ TriageRequest) (TriageDecision, error) {
	return m.decision, nil
}

func makeOwnerWebSignal(actor, text string) StoredSignal {
	payload, _ := json.Marshal(map[string]any{"text": text})
	return StoredSignal{
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "web:dev-1",
			EventID:        "ev-" + text,
			EmittedAt:      time.Now().UTC(),
			Actor:          actor,
			ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
			Kind:           "message",
			Payload:        payload,
			Lane:           contracts.LaneInteractive,
			Provider:       "web",
			AccountID:      actor,
			ConversationID: "web:dev-1",
			EventKind:      contracts.EventMessage,
		},
	}
}

func TestHandleIssueCommand_TemplatesAndUsage(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	tplStore := NewIssueTemplateStore(nil)
	rec := DefaultReceptionistWithOptions(store, &stubIssueLane1Model{}, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})

	// 1. /issue templates lists enabled seeded templates.
	out, err := rec(ctx, makeOwnerWebSignal("owner-1", "/issue templates"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload != nil || out.Reply == nil {
		t.Fatalf("expected direct reply without offload, got %+v", out)
	}
	for _, slug := range []string{"automation-task", "bug-report", "feature-request"} {
		if !strings.Contains(out.Reply.Text, slug) {
			t.Fatalf("expected %q in /issue templates output: %s", slug, out.Reply.Text)
		}
	}

	// 2. /issue with no args prints usage.
	outEmpty, err := rec(ctx, makeOwnerWebSignal("owner-1", "/issue"))
	if err != nil || outEmpty.Offload != nil || outEmpty.Reply == nil || !strings.Contains(outEmpty.Reply.Text, "/issue") {
		t.Fatalf("unexpected empty /issue outcome: %+v, err=%v", outEmpty, err)
	}

	// 3. /issue example/app with empty description prompts for description.
	outNoDesc, err := rec(ctx, makeOwnerWebSignal("owner-1", "/issue example/app"))
	if err != nil || outNoDesc.Offload != nil || outNoDesc.Reply == nil {
		t.Fatalf("unexpected /issue repo-only outcome: %+v, err=%v", outNoDesc, err)
	}
}

func TestHandleIssueCommand_ProseFirstWordPreserved(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	tplStore := NewIssueTemplateStore(nil)
	rec := DefaultReceptionistWithOptions(store, &stubIssueLane1Model{}, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})

	out, err := rec(ctx, makeOwnerWebSignal("owner-1", "/issue example/app crash when saving config"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload == nil || out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected TaskWaitingWorker + Offload, got %+v", out)
	}
	var p map[string]any
	if err := json.Unmarshal(out.Offload.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p["action"] != "draft_github_issue" || p["pool_hint"] != contracts.PoolCodingStandard {
		t.Fatalf("unexpected action/pool_hint: %+v", p)
	}
	if p["repo"] != "example/app" || p["template"] != "" {
		t.Fatalf("expected repo=example/app template='', got %+v", p)
	}
	if p["text"] != "crash when saving config" {
		t.Fatalf("expected full prose preserved, got %q", p["text"])
	}
}

func TestHandleIssueCommand_ExplicitRepoAndTemplate(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	tplStore := NewIssueTemplateStore(nil)
	rec := DefaultReceptionistWithOptions(store, &stubIssueLane1Model{}, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})

	out, err := rec(ctx, makeOwnerWebSignal("owner-1", "/issue example/app bug-report crash on startup"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload == nil {
		t.Fatal("expected offload signal")
	}
	var p map[string]any
	_ = json.Unmarshal(out.Offload.Payload, &p)
	if p["repo"] != "example/app" || p["template"] != "bug-report" || p["text"] != "crash on startup" {
		t.Fatalf("unexpected offload payload: %+v", p)
	}
}

func TestLane1Delegate_CreateIssuePersonaIsolationAndGuards(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	tplStore := NewIssueTemplateStore(nil)
	model := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision:  DecisionDelegate,
			TaskTitle: "PERSONA_TASK_TITLE",
			Rationale: "PERSONA_RATIONALE_MARKER",
			ReplyText: "PERSONA_REPLY_MARKER",
			Delegate: &DelegateSpec{
				Consumer:  "github",
				Operation: "create_issue",
				Input:     json.RawMessage(`{"repo":"example/app","template":"bug-report","title":"PERSONA_PROSE_LEAK","body":"LEAKED_BODY"}`),
			},
		},
	}

	// 1. Happy path strips all Lane 1 persona fields from offload payload.
	rec := DefaultReceptionistWithOptions(store, model, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})
	out, err := rec(ctx, makeOwnerWebSignal("owner-1", "please file a bug for the login crash in example/app"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload == nil || out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected offload + waiting_worker, got %+v", out)
	}
	rawStr := string(out.Offload.Payload)
	for _, leak := range []string{"PERSONA_PROSE_LEAK", "LEAKED_BODY", "PERSONA_REPLY_MARKER", "PERSONA_RATIONALE_MARKER", "PERSONA_TASK_TITLE"} {
		if strings.Contains(rawStr, leak) {
			t.Fatalf("persona prose leaked into Lane 2 offload: %q in %s", leak, rawStr)
		}
	}
	var p map[string]any
	_ = json.Unmarshal(out.Offload.Payload, &p)
	if p["action"] != "draft_github_issue" || p["repo"] != "example/app" || p["template"] != "bug-report" || p["text"] != "please file a bug for the login crash in example/app" {
		t.Fatalf("unexpected offload payload: %+v", p)
	}

	// 2. Non-owner fails closed without offload.
	outOther, err := rec(ctx, makeOwnerWebSignal("intruder", "please file a bug"))
	if err != nil {
		t.Fatal(err)
	}
	if outOther.Offload != nil {
		t.Fatalf("expected non-owner delegation blocked, got offload %+v", outOther.Offload)
	}

	// 3. Disabled GitHub issue creation fails closed without offload.
	recDisabled := DefaultReceptionistWithOptions(store, model, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		GitHubIssueCreationEnabled: false,
	})
	outDis, err := recDisabled(ctx, makeOwnerWebSignal("owner-1", "please file a bug"))
	if err != nil {
		t.Fatal(err)
	}
	if outDis.Offload != nil {
		t.Fatalf("expected disabled issue creation blocked, got offload %+v", outDis.Offload)
	}
}

func TestTwoLaneClassifier_ApprovedCreateIssueRoutesDeterministic(t *testing.T) {
	payload, _ := json.Marshal(map[string]any{
		"action":   "create_issue",
		"approved": true,
	})
	cls, err := (RuleFirstClassifier{}).Classify(context.Background(), StoredSignal{
		Signal: contracts.Signal{
			Source:  "assistant:approval",
			Kind:    "backend.job",
			Payload: payload,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cls.Pool != contracts.PoolDeterministic {
		t.Fatalf("expected PoolDeterministic for approved create_issue, got %q", cls.Pool)
	}
}

func TestApproveReject_OwnerGuard(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Now().UTC()
	_, _ = store.IngestSignal(ctx, contracts.Signal{Source: "web:dev-1", EventID: "seed-1", Kind: "message", Payload: []byte(`{}`), EmittedAt: now})
	binding := ComputeApprovalBinding("example/app", "", "", "create_issue", []byte(`{"title":"x","body":"y"}`), 2)
	_, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource:  "web:dev-1",
		SignalEventID: "seed-1",
		Task: &contracts.Task{
			ID:              "task-wait-1",
			Title:           "Draft GitHub issue",
			Status:          contracts.TaskWaitingApproval,
			Revision:        2,
			ApprovalBinding: &binding,
			CreatedAt:       now,
			UpdatedAt:       now,
		},
		IsNewTask:   true,
		CommittedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := DefaultReceptionistWithOptions(store, nil, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:     "owner-1",
		RequireSingleOwner:    true,
		AllowedTelegramActors: []string{"100001"},
	})

	isFalse := false
	unauthorized := []contracts.Signal{
		makeOwnerWebSignal("intruder", "/approve task-wait-1").Signal,
		makeOwnerWebSignal("intruder", "/reject task-wait-1").Signal,
		makeOwnerWebSignal("intruder", "/edit task-wait-1 change the title").Signal,
		{
			SchemaVersion: "1", Source: "telegram:bot", EventID: "tg-grp", EmittedAt: now,
			Actor: "100001", IsDirect: &isFalse, Kind: "message", Lane: contracts.LaneInteractive,
			Payload: []byte(`{"text":"/approve task-wait-1"}`),
		},
		{
			SchemaVersion: "1", Source: "github:webhook", EventID: "gh-1", EmittedAt: now,
			Actor: "owner-1", Kind: "message", Lane: contracts.LaneInteractive,
			Payload: []byte(`{"text":"/approve task-wait-1"}`),
		},
	}
	for i, sig := range unauthorized {
		out, err := rec(ctx, StoredSignal{Signal: sig})
		if err != nil {
			t.Fatalf("case %d err: %v", i, err)
		}
		if out.Offload != nil || out.Task != nil {
			t.Fatalf("case %d: unauthorized caller modified task or emitted offload: %+v", i, out)
		}
	}
	got, _ := store.GetTask(ctx, "task-wait-1")
	if got.Status != contracts.TaskWaitingApproval {
		t.Fatalf("expected task to remain waiting_approval, got %s", got.Status)
	}
}

type issueTurnStore struct{ *MemoryStore }

func (issueTurnStore) RecentConversationTurns(context.Context, StoredSignal) ([]ConversationTurn, error) {
	return []ConversationTurn{{User: "private reminder"}, {User: "Report the startup crash in example/app", Assistant: "PERSONA_MARKER"}}, nil
}

func TestIssueConfirmationCarriesOnlyOwnerHistory(t *testing.T) {
	model := &stubIssueLane1Model{decision: TriageDecision{Decision: DecisionDelegate, Delegate: &DelegateSpec{Consumer: "github", Operation: "create_issue", Input: json.RawMessage(`{"request_turns":[2]}`)}}}
	rec := DefaultReceptionistWithOptions(issueTurnStore{NewMemoryStore()}, model, nil, time.Now, ReceptionistOptions{AuthorizedOwnerID: "owner", GitHubIssueCreationEnabled: true})
	out, err := rec(context.Background(), makeOwnerWebSignal("owner", "yes go ahead"))
	if err != nil || out.Offload == nil {
		t.Fatalf("missing offload: %+v, %v", out, err)
	}
	var payload struct{ Text string }
	if err := json.Unmarshal(out.Offload.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Text != "Report the startup crash in example/app\n\nyes go ahead" || strings.Contains(string(out.Offload.Payload), "PERSONA_MARKER") {
		t.Fatalf("unexpected offload: %s", out.Offload.Payload)
	}
	model.decision.Delegate.Input = nil
	out, err = rec(context.Background(), makeOwnerWebSignal("owner", "File a new issue about sorting"))
	if err != nil || out.Offload == nil {
		t.Fatal(out, err)
	}
	if err := json.Unmarshal(out.Offload.Payload, &payload); err != nil || payload.Text != "File a new issue about sorting" {
		t.Fatalf("unexpected standalone request: %s", out.Offload.Payload)
	}
}

func TestAmbiguousIssueClarificationRequiresSelection(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	sig := makeOwnerWebSignal("owner", "issue: use example/app")
	for _, id := range []string{"draft-one", "draft-two"} {
		seed := makeOwnerWebSignal("owner", id).Signal
		if _, err := store.IngestSignal(ctx, seed); err != nil {
			t.Fatal(err)
		}
		task := contracts.Task{ID: id, Status: contracts.TaskWaitingUser, Revision: 1, ConversationID: seed.ConversationID, OriginChannel: seed.ReplyTarget, IssueDraft: &contracts.IssueDraftContext{Text: id}}
		if _, err := store.CommitDecision(ctx, DecisionCommit{SignalSource: seed.Source, SignalEventID: seed.EventID, Task: &task, IsNewTask: true}); err != nil {
			t.Fatal(err)
		}
		if id == "draft-one" {
			rec := DefaultReceptionistWithOptions(store, nil, nil, time.Now, ReceptionistOptions{AuthorizedOwnerID: "owner", GitHubIssueCreationEnabled: true})
			out, err := rec(ctx, makeOwnerWebSignal("owner", "remember my private appointment"))
			if err != nil || out.Offload != nil || out.Task != nil {
				t.Fatalf("private chat captured by waiting draft: %+v, %v", out, err)
			}
		}
	}
	rec := DefaultReceptionistWithOptions(store, nil, nil, time.Now, ReceptionistOptions{AuthorizedOwnerID: "owner", GitHubIssueCreationEnabled: true})
	out, err := rec(ctx, sig)
	if err != nil || out.Task != nil || out.Offload != nil || out.Reply == nil || !strings.Contains(out.Reply.Text, "/edit draft-one") || !strings.Contains(out.Reply.Text, "/edit draft-two") {
		t.Fatalf("ambiguous clarification: %+v, %v", out, err)
	}
	out, err = rec(ctx, makeOwnerWebSignal("owner", "/edit draft-two use example/app"))
	if err != nil || out.Offload == nil || out.Task.ID != "draft-two" || out.Task.IssueDraft.Text != "draft-two\n\nuse example/app" {
		t.Fatalf("selected clarification: %+v, %v", out, err)
	}
}

func TestIssueTelegramReplyTargetsCurrentQuestion(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	agg, err := NewMessageAggregator(store)
	if err != nil {
		t.Fatal(err)
	}
	msg := contracts.ChannelMessage{Provider: "telegram", AccountID: "bot", PrincipalID: "owner", IsDirect: true,
		ConversationID: "telegram:bot:owner", ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "owner"}, Text: "logs from startup"}
	const question = "Which repository, example/lib or example/app?"
	for _, id := range []string{"one", "two"} {
		msg.SourceEventID = id
		sig, err := agg.normalizeMessage(msg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.IngestSignal(ctx, sig); err != nil {
			t.Fatal(err)
		}
		task := contracts.Task{ID: id, Status: contracts.TaskWaitingUser, Revision: 3, ConversationID: sig.ConversationID, OriginChannel: sig.ReplyTarget, IssueDraft: &contracts.IssueDraftContext{Text: id, Question: question}}
		if _, err := store.CommitDecision(ctx, DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, Task: &task, IsNewTask: true}); err != nil {
			t.Fatal(err)
		}
	}
	rec := DefaultReceptionistWithOptions(store, nil, nil, time.Now, ReceptionistOptions{AllowedTelegramActors: []string{"owner"}, GitHubIssueCreationEnabled: true})
	msg.SourceEventID = "reply"
	for _, revision := range []int{1, 3} {
		msg.Metadata = map[string]any{"reply_to": map[string]any{"from_bot": true, "text": IssueClarificationPrompt("two", revision, question)}}
		sig, err := agg.normalizeMessage(msg)
		if err != nil {
			t.Fatal(err)
		}
		out, err := rec(ctx, StoredSignal{Signal: sig})
		if err != nil || revision == 1 && (out.Task != nil || out.Offload != nil) {
			t.Fatalf("unexpected continuation: %+v, %v", out, err)
		}
		if revision == 3 && (out.Offload == nil || out.Task.ID != "two" || !strings.Contains(out.Task.IssueDraft.Text, question+"\nOwner answer: logs from startup")) {
			t.Fatalf("missing targeted answer: %+v", out)
		}
	}
	msg.Text = "/help"
	sig, err := agg.normalizeMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	out, err := rec(ctx, StoredSignal{Signal: sig})
	if err != nil || out.Task != nil || out.Offload != nil || out.Reply == nil || !strings.Contains(out.Reply.Text, "/status") {
		t.Fatalf("quoted slash command: %+v, %v", out, err)
	}
}

func TestIssueDraftMigration019BackfillsClarificationQuestion(t *testing.T) {
	ctx := context.Background()
	const question = "Which repository, example/lib or example/app?"

	pgRaw, err := os.ReadFile(filepath.Join("..", "..", "migrations", "019_issue_draft_context.sql"))
	if err != nil {
		t.Fatalf("read 019 migration: %v", err)
	}
	pgSQL := string(pgRaw)
	normPG := strings.Join(strings.Fields(strings.ToLower(pgSQL)), " ")
	for _, want := range []string{
		"alter table tasks add column if not exists issue_draft text",
		"json_build_object(",
		"'question'",
		"from outbox_actions oa",
		"oa.action_id like 'act-issue-draft-reply-%'",
		"oa.payload->'input'->>'text'",
		"::text",
	} {
		if !strings.Contains(normPG, want) {
			t.Fatalf("migrations/019_issue_draft_context.sql missing %q:\n%s", want, pgSQL)
		}
	}

	pre019Schema := strings.Replace(sqliteSchema, "    issue_draft TEXT,\n", "", 1)
	if pre019Schema == sqliteSchema {
		t.Fatal("failed to remove issue_draft column from sqliteSchema for pre-019 fixture")
	}

	seedPre019DB := func(t *testing.T) *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "pre019.db"))
		if err != nil {
			t.Fatalf("sql.Open sqlite: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if _, err := db.ExecContext(ctx, pre019Schema); err != nil {
			t.Fatalf("init pre-019 schema: %v", err)
		}
		originJSON, _ := json.Marshal(contracts.ReplyTarget{Channel: "web", Address: "dev-1"})
		offloadPayload, _ := json.Marshal(map[string]any{
			"action":   "draft_github_issue",
			"task_id":  "task-upgrade-1",
			"text":     "fix dark mode contrast",
			"repo":     "",
			"template": "bug-report",
		})
		ackInput, _ := json.Marshal(ReplyPayload{Channel: "web", Address: "dev-1", Text: "Drafting started."})
		ackIntent, _ := json.Marshal(contracts.WorkIntent{SchemaVersion: "1", ActionID: "act-reply-ack-1", TaskID: "task-upgrade-1", Consumer: "reply.web", Operation: "send", Input: ackInput})
		clarifyInput, _ := json.Marshal(ReplyPayload{Channel: "web", Address: "dev-1", Text: question})
		clarifyIntent, _ := json.Marshal(contracts.WorkIntent{SchemaVersion: "1", ActionID: "act-issue-draft-reply-0123456789abcdef", TaskID: "task-upgrade-1", Consumer: "reply.web", Operation: "send", Input: clarifyInput})

		if _, err := db.ExecContext(ctx, `INSERT INTO tasks (id, title, status, origin_channel, summary, conversation_id, revision) VALUES ('task-upgrade-1', 'Draft GitHub issue', 'waiting_user', ?, 'Awaiting clarification', 'web:dev-1', 2)`, string(originJSON)); err != nil {
			t.Fatalf("seed task: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO signals (source, event_id, emitted_at, actor, kind, payload, decision_task_id, conversation_id) VALUES ('assistant:offload', 'ev-offload-1', '2026-12-12T00:00:00Z', 'owner-1', 'backend.job', ?, 'task-upgrade-1', 'web:dev-1')`, string(offloadPayload)); err != nil {
			t.Fatalf("seed signal: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, created_at) VALUES ('act-reply-ack-1', 'task-upgrade-1', 'reply.web', 'send', ?, 'delivered', '2026-12-12T00:00:02Z')`, string(ackIntent)); err != nil {
			t.Fatalf("seed unrelated ack outbox: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, created_at) VALUES ('act-issue-draft-reply-0123456789abcdef', 'task-upgrade-1', 'reply.web', 'send', ?, 'delivered', '2026-12-12T00:00:01Z')`, string(clarifyIntent)); err != nil {
			t.Fatalf("seed clarification outbox: %v", err)
		}
		return db
	}

	verifyContinuation := func(t *testing.T, db *sql.DB) {
		t.Helper()
		store, err := NewSQLStore(db)
		if err != nil {
			t.Fatalf("NewSQLStore: %v", err)
		}
		task, err := store.GetTask(ctx, "task-upgrade-1")
		if err != nil {
			t.Fatalf("GetTask: %v", err)
		}
		if task.IssueDraft == nil {
			t.Fatal("expected backfilled IssueDraft, got nil")
		}
		if task.IssueDraft.Text != "fix dark mode contrast" || task.IssueDraft.Template != "bug-report" || task.IssueDraft.Question != question {
			t.Fatalf("unexpected backfilled IssueDraft: %+v", task.IssueDraft)
		}
		rec := DefaultReceptionistWithOptions(store, nil, nil, time.Now, ReceptionistOptions{
			AuthorizedOwnerID:          "owner-1",
			RequireSingleOwner:         true,
			GitHubIssueCreationEnabled: true,
		})
		out, err := rec(ctx, makeOwnerWebSignal("owner-1", "issue: the second one"))
		if err != nil || out.Offload == nil || out.Task == nil || out.Task.ID != "task-upgrade-1" {
			t.Fatalf("expected resumed draft offload, got out=%+v err=%v", out, err)
		}
		var payload struct {
			Text     string `json:"text"`
			Template string `json:"template"`
		}
		if err := json.Unmarshal(out.Offload.Payload, &payload); err != nil {
			t.Fatalf("unmarshal offload payload: %v", err)
		}
		if !strings.Contains(payload.Text, "fix dark mode contrast") ||
			!strings.Contains(payload.Text, "Draft clarification: "+question+"\nOwner answer: the second one") ||
			payload.Template != "bug-report" {
			t.Fatalf("resumed offload lost upgraded context: %+v", payload)
		}
	}

	t.Run("sqlite", func(t *testing.T) {
		db := seedPre019DB(t)
		if err := EnsureSQLiteSchema(ctx, db); err != nil {
			t.Fatalf("EnsureSQLiteSchema upgrade: %v", err)
		}
		verifyContinuation(t, db)
	})

	t.Run("postgres_migration_sql", func(t *testing.T) {
		db := seedPre019DB(t)
		// Execute the exact SQL from migrations/019_issue_draft_context.sql, adapting only PG-only tokens.
		adapted := strings.Replace(pgSQL, "ADD COLUMN IF NOT EXISTS issue_draft TEXT", "ADD COLUMN issue_draft TEXT", 1)
		adapted = strings.Replace(adapted, "json_build_object(", "json_object(", 1)
		adapted = strings.Replace(adapted, ")::text", ")", 1)
		if _, err := db.ExecContext(ctx, adapted); err != nil {
			t.Fatalf("execute adapted 019_issue_draft_context.sql: %v", err)
		}
		verifyContinuation(t, db)
	})
}

func TestIssueReviewRejectsStaleSameStatusWriteWithoutEvents(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	newSQLiteStore := func(t *testing.T) Store {
		t.Helper()
		db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "race.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		st, err := NewSQLStore(db)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}

	for name, makeStore := range map[string]func(*testing.T) Store{
		"memory": func(t *testing.T) Store { return NewMemoryStore() },
		"sqlite": newSQLiteStore,
	} {
		t.Run(name, func(t *testing.T) {
			store := makeStore(t)
			seedSig := contracts.Signal{Source: "web:dev-1", EventID: "seed", Kind: "message", Payload: []byte(`{}`), EmittedAt: now}
			if _, err := store.IngestSignal(ctx, seedSig); err != nil {
				t.Fatal(err)
			}
			bindingR2 := ComputeApprovalBinding("example/app", "", "", "create_issue", []byte(`{"title":"old r2","body":"old"}`), 2)
			bindingR4 := ComputeApprovalBinding("example/app", "", "", "create_issue", []byte(`{"title":"new r4","body":"new"}`), 4)
			current := &contracts.Task{
				ID:              "task-race-1",
				Title:           "Draft GitHub issue",
				Status:          contracts.TaskWaitingApproval,
				ConversationID:  "web:dev-1",
				Revision:        4,
				ApprovalBinding: &bindingR4,
				IssueDraft:      &contracts.IssueDraftContext{Repo: "example/app", Template: "bug-report"},
				CreatedAt:       now,
				UpdatedAt:       now,
			}
			if _, err := store.CommitDecision(ctx, DecisionCommit{
				SignalSource:  seedSig.Source,
				SignalEventID: seedSig.EventID,
				Task:          current,
				IsNewTask:     true,
				CommittedAt:   now,
			}); err != nil {
				t.Fatal(err)
			}

			// Simulate a delayed same-status write that read the pending draft at r2 and commits
			// with no transition events after an edit has already moved the draft to r4.
			staleSig := contracts.Signal{Source: "assistant:offload", EventID: "stale-r2", Kind: "backend.job", Payload: []byte(`{}`), EmittedAt: now}
			if _, err := store.IngestSignal(ctx, staleSig); err != nil {
				t.Fatal(err)
			}
			staleTask := *current
			staleTask.Revision = 3
			staleTask.ApprovalBinding = &bindingR2
			if ok, err := store.CommitDecision(ctx, DecisionCommit{
				SignalSource:  staleSig.Source,
				SignalEventID: staleSig.EventID,
				Task:          &staleTask,
				Events:        nil,
				CommittedAt:   now,
			}); ok || !errors.Is(err, errIssueRevisionChanged) {
				t.Fatalf("expected stale same-status write rejection, got ok=%v err=%v", ok, err)
			}
			got, err := store.GetTask(ctx, "task-race-1")
			if err != nil {
				t.Fatal(err)
			}
			if got.Revision != 4 || got.ApprovalBinding == nil || got.ApprovalBinding.PayloadSHA256 != bindingR4.PayloadSHA256 {
				t.Fatalf("stale same-status write overwrote r4 draft: %+v", got)
			}
		})
	}
}

func TestLane1Delegate_PluralDelegatesCreateIssueAndValidation(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	tplStore := NewIssueTemplateStore(nil)
	caps := NewCapabilityRegistry([]CapabilitySpec{
		{
			Name:       "github-actions",
			Kind:       "consumer",
			Consumer:   "consumer.github",
			Operations: []string{"create_issue", "post_comment"},
		},
		{
			Name:       "dagu-workflows",
			Kind:       "consumer",
			Consumer:   "consumer.dagu",
			Operations: []string{"enqueue_dag"},
			Workflows:  []string{"github-issue-fix"},
		},
	})
	if !strings.Contains(caps.SupportedSummary(), "/issue") {
		t.Fatalf("expected /issue in SupportedSummary, got %q", caps.SupportedSummary())
	}

	// 1. Plural Delegates array (Delegate == nil) for multi-issue request must NOT be rejected
	// as "no registered consumer or workflow was specified", and must preserve persona isolation.
	pluralModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision:  DecisionDelegate,
			TaskTitle: "PERSONA_BATCH_TITLE",
			ReplyText: "收到，幫你草擬兩個 issues。",
			Delegates: []DelegateSpec{
				{
					Consumer:  "github",
					Operation: "create_issue",
					Input:     json.RawMessage(`{"repo":"example/app","template":"feature-request","title":"LEAK_1"}`),
				},
				{
					Consumer:  "consumer.github",
					Operation: "create_issue",
					Input:     json.RawMessage(`{"repo":"example/app","template":"bug-report","title":"LEAK_2"}`),
				},
			},
		},
	}
	rec := DefaultReceptionistWithOptions(store, pluralModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		Capabilities:               caps,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})
	rawMsg := "+issues to example/app\n- shelf tags\n- debug feedback list"
	out, err := rec(ctx, makeOwnerWebSignal("owner-1", rawMsg))
	if err != nil {
		t.Fatal(err)
	}
	if out.Offload == nil || out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected plural create_issue delegates to offload cleanly, got %+v", out)
	}
	rawOffload := string(out.Offload.Payload)
	for _, leak := range []string{"LEAK_1", "LEAK_2", "PERSONA_BATCH_TITLE"} {
		if strings.Contains(rawOffload, leak) {
			t.Fatalf("persona prose leaked from plural delegates into offload: %q in %s", leak, rawOffload)
		}
	}
	var p map[string]any
	if err := json.Unmarshal(out.Offload.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p["action"] != "draft_github_issue" || p["repo"] != "example/app" || p["template"] != "" || p["text"] != rawMsg {
		t.Fatalf("unexpected merged offload payload: %+v", p)
	}

	// 2. Plural Delegates with an unregistered consumer fails closed.
	badPluralModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: "github", Operation: "create_issue"},
				{Consumer: "unknown", Operation: "magic"},
			},
		},
	}
	recBad := DefaultReceptionistWithOptions(store, badPluralModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		Capabilities:               caps,
		GitHubIssueCreationEnabled: true,
	})
	outBad, err := recBad(ctx, makeOwnerWebSignal("owner-1", "create issue and run magic"))
	if err != nil {
		t.Fatal(err)
	}
	if outBad.Offload != nil || outBad.Reply == nil || !strings.Contains(outBad.Reply.Text, "目前未支援") {
		t.Fatalf("expected invalid plural delegate rejected, got %+v", outBad)
	}

	// 3. Mixed create_issue + dagu delegates are declined cleanly rather than silently dropping half.
	mixedModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: "github", Operation: "create_issue"},
				{Consumer: "dagu", Operation: "enqueue_dag", Input: json.RawMessage(`{"dag":"github-issue-fix"}`)},
			},
		},
	}
	recMixed := DefaultReceptionistWithOptions(store, mixedModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		Capabilities:               caps,
		GitHubIssueCreationEnabled: true,
	})
	outMixed, err := recMixed(ctx, makeOwnerWebSignal("owner-1", "create issue and run workflow"))
	if err != nil {
		t.Fatal(err)
	}
	if outMixed.Offload != nil || outMixed.Reply == nil || !strings.Contains(outMixed.Reply.Text, "分開提交") {
		t.Fatalf("expected mixed create_issue delegate declined cleanly, got %+v", outMixed)
	}

	// 4. Non-issue plural Delegates (Delegate == nil) are validated and offloaded instead of rejected.
	daguPluralModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: "dagu", Operation: "enqueue_dag", Input: json.RawMessage(`{"dag":"github-issue-fix"}`)},
			},
		},
	}
	recDagu := DefaultReceptionistWithOptions(store, daguPluralModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:  "owner-1",
		RequireSingleOwner: true,
		Capabilities:       caps,
	})
	outDagu, err := recDagu(ctx, makeOwnerWebSignal("owner-1", "run github-issue-fix"))
	if err != nil {
		t.Fatal(err)
	}
	if outDagu.Offload == nil || outDagu.Task == nil || outDagu.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected plural dagu delegate accepted and offloaded, got %+v", outDagu)
	}

	// 5. Partial repo hint (only one delegate specifies repo) must NOT override the whole batch.
	partialRepoModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: "github", Operation: "create_issue", Input: json.RawMessage(`{"repo":"example/app","template":"bug-report"}`)},
				{Consumer: "github", Operation: "create_issue", Input: json.RawMessage(`{}`)},
			},
		},
	}
	recPartial := DefaultReceptionistWithOptions(store, partialRepoModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:          "owner-1",
		RequireSingleOwner:         true,
		Capabilities:               caps,
		IssueTemplates:             tplStore,
		IssueTemplateOwnerID:       "owner-1",
		GitHubIssueCreationEnabled: true,
	})
	outPartial, err := recPartial(ctx, makeOwnerWebSignal("owner-1", "+issues two repos"))
	if err != nil || outPartial.Offload == nil {
		t.Fatalf("expected partial-hint plural create_issue offload, got %+v err=%v", outPartial, err)
	}
	var pPartial map[string]any
	_ = json.Unmarshal(outPartial.Offload.Payload, &pPartial)
	if pPartial["repo"] != "" || pPartial["template"] != "" {
		t.Fatalf("partial hint should not override batch, got repo=%q template=%q", pPartial["repo"], pPartial["template"])
	}

	// 6. Multiple image_gen delegates are declined cleanly instead of silently dropping item #2.
	capsWithImg := NewCapabilityRegistry([]CapabilitySpec{
		{Name: "image-gen", Kind: "consumer", Consumer: ImageGenConsumerName, Operations: []string{"generate_image"}},
	})
	multiImgModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: ImageGenConsumerName, Operation: "generate_image", Input: json.RawMessage(`{"prompt":"cat"}`)},
				{Consumer: ImageGenConsumerName, Operation: "generate_image", Input: json.RawMessage(`{"prompt":"dog"}`)},
			},
		},
	}
	recImg := DefaultReceptionistWithOptions(store, multiImgModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:  "owner-1",
		RequireSingleOwner: true,
		Capabilities:       capsWithImg,
	})
	outImg, err := recImg(ctx, makeOwnerWebSignal("owner-1", "draw a cat and a dog separately"))
	if err != nil {
		t.Fatal(err)
	}
	if outImg.Offload != nil || outImg.Reply == nil || !strings.Contains(outImg.Reply.Text, "分開提交") {
		t.Fatalf("expected multi-image batch declined cleanly, got %+v", outImg)
	}

	// 7. Multiple non-issue Dagu delegates are also declined cleanly because Lane 2 consumes a single delegate.
	multiDaguModel := &stubIssueLane1Model{
		decision: TriageDecision{
			Decision: DecisionDelegate,
			Delegates: []DelegateSpec{
				{Consumer: "dagu", Operation: "enqueue_dag", Input: json.RawMessage(`{"dag":"github-issue-fix"}`)},
				{Consumer: "dagu", Operation: "enqueue_dag", Input: json.RawMessage(`{"dag":"github-issue-fix"}`)},
			},
		},
	}
	recMultiDagu := DefaultReceptionistWithOptions(store, multiDaguModel, nil, time.Now, ReceptionistOptions{
		AuthorizedOwnerID:  "owner-1",
		RequireSingleOwner: true,
		Capabilities:       caps,
	})
	outMultiDagu, err := recMultiDagu(ctx, makeOwnerWebSignal("owner-1", "run two workflows"))
	if err != nil {
		t.Fatal(err)
	}
	if outMultiDagu.Offload != nil || outMultiDagu.Reply == nil || !strings.Contains(outMultiDagu.Reply.Text, "分開提交") {
		t.Fatalf("expected multi-dagu batch declined cleanly, got %+v", outMultiDagu)
	}
}
