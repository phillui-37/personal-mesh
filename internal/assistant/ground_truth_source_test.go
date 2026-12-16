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

func TestStoreGroundTruthSourceTranscriptsTaskEventsAndSecretScrub(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)

	dbPath := filepath.Join(t.TempDir(), "gt.db")
	db, _, err := OpenDatabase(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer db.Close()
	sqlStore, err := NewSQLStore(db)
	if err != nil {
		t.Fatalf("NewSQLStore: %v", err)
	}

	stores := []struct {
		name  string
		store Store
	}{
		{name: "memory", store: NewMemoryStore()},
		{name: "sqlite", store: sqlStore},
	}

	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.store

			// 1. Seed a normal conversation turn + a secret-bearing conversation turn.
			seedTurn := func(eventID, taskID, userText, replyText string, ts time.Time) {
				t.Helper()
				sig := contracts.Signal{
					SchemaVersion:  "1",
					Source:         "telegram",
					EventID:        eventID,
					EmittedAt:      ts,
					Actor:          "owner-1",
					Provider:       "telegram",
					AccountID:      "bot-1",
					ConversationID: "tg:chat-1",
					EventKind:      contracts.EventMessage,
					ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "chat-1"},
					Kind:           "user_message",
					Payload:        json.RawMessage(`{"text":` + mustJSONString(userText) + `}`),
				}
				if _, err := st.IngestSignal(ctx, sig); err != nil {
					t.Fatalf("IngestSignal %s: %v", eventID, err)
				}
				actPayload, _ := json.Marshal(map[string]any{
					"input": ReplyPayload{Text: replyText},
				})
				task := contracts.Task{
					ID:        taskID,
					Title:     "Chat " + eventID,
					Status:    contracts.TaskCompleted,
					CreatedAt: ts,
					UpdatedAt: ts,
				}
				ev1 := contracts.TaskEvent{
					ID:            "ev-open-" + eventID,
					TaskID:        taskID,
					SignalSource:  "telegram",
					SignalEventID: eventID,
					FromStatus:    "",
					ToStatus:      contracts.TaskActive,
					Rationale:     "Started " + eventID,
					CreatedAt:     ts,
				}
				ev2 := contracts.TaskEvent{
					ID:            "ev-" + eventID,
					TaskID:        taskID,
					SignalSource:  "telegram",
					SignalEventID: eventID,
					FromStatus:    contracts.TaskActive,
					ToStatus:      contracts.TaskCompleted,
					Rationale:     "Verified " + userText,
					CreatedAt:     ts,
				}
				outbox := contracts.OutboxAction{
					ActionID:  replyActionID(taskID, "telegram", "telegram", eventID),
					TaskID:    taskID,
					Consumer:  "reply.telegram",
					Operation: "send",
					Payload:   actPayload,
					Status:    contracts.OutboxPending,
					CreatedAt: ts,
				}
				if _, err := st.CommitDecision(ctx, DecisionCommit{
					SignalSource:  "telegram",
					SignalEventID: eventID,
					Task:          &task,
					IsNewTask:     true,
					Events:        []contracts.TaskEvent{ev1, ev2},
					OutboxActions: []contracts.OutboxAction{outbox},
					CommittedAt:   ts,
				}); err != nil {
					t.Fatalf("CommitDecision %s: %v", eventID, err)
				}
			}

			fakeSecret := "gh" + "p_" + strings.Repeat("9", 36)
			seedTurn("e1", "task-podman", "Switched container runtime to Podman rootless", "Confirmed Podman rootless.", now.Add(-10*time.Minute))
			seedTurn("e2", "task-secret", "Here is token "+fakeSecret, "Ignored.", now.Add(-5*time.Minute))

			gt := NewStoreGroundTruthSource(st)

			// Transcript search matches Podman and NEVER surfaces the secret-bearing turn.
			turns, err := gt.SearchTranscripts(ctx, "Podman", time.Time{}, 6)
			if err != nil {
				t.Fatalf("SearchTranscripts: %v", err)
			}
			if len(turns) != 1 || !strings.Contains(turns[0].Summary, "Podman rootless") {
				t.Fatalf("unexpected transcript hits: %+v", turns)
			}
			allTurns, err := gt.SearchTranscripts(ctx, "", time.Time{}, 10)
			if err != nil {
				t.Fatalf("SearchTranscripts all: %v", err)
			}
			for _, tr := range allTurns {
				if strings.Contains(tr.Summary, "ghp_") {
					t.Fatalf("secret leaked into ground truth transcript: %+v", tr)
				}
			}

			// Task event search matches rationale and scrubs secrets.
			events, err := gt.SearchTaskEvents(ctx, "rootless", time.Time{}, 6)
			if err != nil {
				t.Fatalf("SearchTaskEvents: %v", err)
			}
			if len(events) != 1 || events[0].Ref != "task_event:ev-e1" {
				t.Fatalf("unexpected task_event hits: %+v", events)
			}

			// Dual-track MemoryQuerySkill: 0 curated hits automatically falls back to raw ground truth,
			// and `/memory raw Podman` queries raw transcripts/task events directly.
			ledger := NewMemoryLedger()
			skill := NewMemoryQuerySkill(SharedMemoryContextConfig{
				Ledger:      ledger,
				OwnerID:     "owner-1",
				ModelRoute:  "pool/local-fast",
				GroundTruth: gt,
			})
			out, err := skill.Execute(ctx, json.RawMessage(`{"action":"search","query":"Podman"}`))
			if err != nil {
				t.Fatalf("MemoryQuerySkill dual-track execute: %v", err)
			}
			if !strings.Contains(out, "Raw ground-truth matches") || !strings.Contains(out, "Podman rootless") {
				t.Fatalf("expected dual-track raw fallback in output, got:\n%s", out)
			}
			rawOut, err := skill.FormatOwnerCommand(ctx, "raw Podman")
			if err != nil {
				t.Fatalf("FormatOwnerCommand raw: %v", err)
			}
			if !strings.Contains(rawOut, "task_event:ev-e1") || !strings.Contains(rawOut, "turn:seq-") {
				t.Fatalf("expected transcript + task_event refs in /memory raw, got:\n%s", rawOut)
			}
		})
	}
}

func mustJSONString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
