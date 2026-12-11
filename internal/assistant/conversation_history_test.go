package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type historyModel struct {
	request          TriageRequest
	decision         TriageDecision
	personaUpdatedAt time.Time
}

func (m *historyModel) Triage(_ context.Context, req TriageRequest) (TriageDecision, error) {
	m.request = req
	return m.decision, nil
}

func (m *historyModel) PersonaUpdatedAt() time.Time { return m.personaUpdatedAt }

func TestConversationHistoryAtReceptionist(t *testing.T) {
	ctx := context.Background()
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			var store PriorityQueueStore = NewMemoryStore()
			if backend == "sqlite" {
				db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "test.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				store, err = NewSQLStore(db)
				if err != nil {
					t.Fatal(err)
				}
			}
			model := &historyModel{}
			rec := DefaultReceptionist(store, model, nil, nil)
			var sharedTask string
			for i := 0; i <= 14; i++ {
				user := fmt.Sprintf("u%02d%s", i, strings.Repeat("界", 800))
				reply := fmt.Sprintf("r%02d%s", i, strings.Repeat("界", 800))
				body, _ := json.Marshal(map[string]string{"text": user, "metadata": "omitted"})
				sig := contracts.Signal{Source: "chat", Provider: "chat", ConversationID: "conversation", EventID: fmt.Sprint(i), Kind: "message", Lane: contracts.LaneInteractive, Payload: body}
				switch i {
				case 10:
					sig.ConversationID = "other"
				case 11:
					sig.Actor = "other"
				case 12:
					sig.ConversationID = ""
				case 13:
					sig.Lane = contracts.LaneBackend
				}
				seq, _, err := store.IngestPrioritySignal(ctx, sig)
				if err != nil {
					t.Fatal(err)
				}
				model.decision = TriageDecision{Decision: DecisionFastReply, ReplyText: reply}
				if i > 0 && i < 10 {
					model.decision.TaskID = sharedTask
				}
				outcome, err := rec(ctx, StoredSignal{Seq: seq, Signal: sig})
				if err != nil {
					t.Fatal(err)
				}
				history := model.request.RecentTurns
				if i >= 10 && i <= 13 && len(history) != 0 {
					t.Fatalf("unexpected history on turn %d: %+v", i, history)
				}
				if i == 14 {
					if len(history) != 8 {
						t.Fatalf("got %d turns", len(history))
					}
					for j, turn := range history {
						limit := historyOlderMaxBytes
						if j >= len(history)-historyRecentTurns {
							limit = historyRecentMaxBytes
						}
						for prefix, value := range map[string]string{"u": turn.User, "r": turn.Assistant} {
							if !strings.HasPrefix(value, fmt.Sprintf("%s%02d", prefix, j+2)) || len(value) > limit || !utf8.ValidString(value) || !strings.HasSuffix(value, historyTruncatedSuffix) {
								t.Fatalf("turn %d (limit %d): len=%d value=%q", j, limit, len(value), value)
							}
						}
					}
					break
				}
				if i == 0 {
					sharedTask = outcome.Task.ID
				}
				action, err := buildReplyOutboxAction(outcome.Task.ID, sig, *outcome.Reply, outcome.Task.CreatedAt)
				if err != nil {
					t.Fatal(err)
				}
				_, err = store.CommitDecision(ctx, DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, Task: outcome.Task, IsNewTask: outcome.IsNewTask, Events: outcome.Events, OutboxActions: []contracts.OutboxAction{action}})
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestConversationHistoryPromptGuidance(t *testing.T) {
	manifest := NewCapabilityRegistry(nil).FormatForPromptContext(context.Background())
	for _, prompt := range []string{triageSystemPrompt, manifest} {
		if !strings.Contains(prompt, "deferrals") || !strings.Contains(prompt, "explicitly asks this assistant") {
			t.Fatal(prompt)
		}
	}
	if !strings.Contains(triageSystemPrompt, "Avoid repeating active_tasks or waiting_approval reminders") {
		t.Fatal(triageSystemPrompt)
	}
	if !strings.Contains(triageSystemPrompt, "reply_to") || !strings.Contains(triageSystemPrompt, historyTruncatedSuffix) {
		t.Fatal(triageSystemPrompt)
	}
	if !strings.Contains(triageSystemPrompt, "working contexts") || !strings.Contains(triageSystemPrompt, "NEVER offer to directly execute") {
		t.Fatal(triageSystemPrompt)
	}
}

func TestConversationHistoryPreservesFullRecentCantoneseOptions(t *testing.T) {
	ctx := context.Background()
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			var store PriorityQueueStore = NewMemoryStore()
			if backend == "sqlite" {
				db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "test.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				store, err = NewSQLStore(db)
				if err != nil {
					t.Fatal(err)
				}
			}
			model := &historyModel{}
			rec := DefaultReceptionist(store, model, nil, nil)

			// Turn 1: long Cantonese reply (>185 bytes before options) listing 1/2/3 choices.
			assistantMenu := "「去馬」指邊樣？先講清現況：active task 係 0，三個舊 waiting_approval (task-bg-1409 / 1390 / 1354) 已經唔喺 active list，即係冇現成對象可以直接批。\n\n要我做邊個：\n1) 你講邊個 task_id，我用 /approve 重推；\n2) 你有具體 GitHub issue 要修，講 issue number 同 repo，我行 github-issue-fix；\n3) 只係想我確認舊 task 最終狀態，我就逐個查。\n\n講清楚一個，我先郁手。"
			p1, _ := json.Marshal(map[string]string{"text": "去馬"})
			sig1 := contracts.Signal{
				Source:         "telegram:bot",
				Provider:       "telegram",
				AccountID:      "bot",
				Actor:          "100001",
				ConversationID: "telegram:bot:100001",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
				EventID:        "tg-1",
				Kind:           "user.message",
				Lane:           contracts.LaneInteractive,
				Payload:        p1,
			}
			seq1, _, err := store.IngestPrioritySignal(ctx, sig1)
			if err != nil {
				t.Fatal(err)
			}
			model.decision = TriageDecision{
				Decision:    DecisionClarify,
				TaskTitle:   "Clarify next action",
				TaskSummary: "Waiting for user to pick option",
				ReplyText:   assistantMenu,
			}
			out1, err := rec(ctx, StoredSignal{Seq: seq1, Signal: sig1})
			if err != nil {
				t.Fatal(err)
			}
			if out1.Task == nil || out1.Task.Status != contracts.TaskWaitingUser {
				t.Fatalf("expected waiting_user task, got %+v", out1.Task)
			}
			act1, err := buildReplyOutboxAction(out1.Task.ID, sig1, *out1.Reply, out1.Task.CreatedAt)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.CommitDecision(ctx, DecisionCommit{
				SignalSource:  sig1.Source,
				SignalEventID: sig1.EventID,
				Task:          out1.Task,
				IsNewTask:     out1.IsNewTask,
				Events:        out1.Events,
				OutboxActions: []contracts.OutboxAction{act1},
			}); err != nil {
				t.Fatal(err)
			}

			// Turn 2: user picks "3" — model must receive full numbered list intact,
			// and if it replies with fast_reply + complete_task=false on the existing
			// waiting_user task, the task must stay waiting_user.
			p2, _ := json.Marshal(map[string]string{"text": "3"})
			sig2 := sig1
			sig2.EventID = "tg-2"
			sig2.Payload = p2
			seq2, _, err := store.IngestPrioritySignal(ctx, sig2)
			if err != nil {
				t.Fatal(err)
			}
			falseVal := false
			model.decision = TriageDecision{
				Decision:     DecisionFastReply,
				TaskID:       out1.Task.ID,
				ReplyText:    "選項 3 要你提供更多細節。",
				CompleteTask: &falseVal,
			}
			out2, err := rec(ctx, StoredSignal{Seq: seq2, Signal: sig2})
			if err != nil {
				t.Fatal(err)
			}
			if len(model.request.RecentTurns) != 1 {
				t.Fatalf("expected 1 recent turn, got %d", len(model.request.RecentTurns))
			}
			gotAssistant := model.request.RecentTurns[0].Assistant
			if !strings.Contains(gotAssistant, "3) 只係想我確認舊 task 最終狀態") {
				t.Fatalf("expected full numbered options in recent turn, got %q", gotAssistant)
			}
			if strings.Contains(gotAssistant, historyTruncatedSuffix) {
				t.Fatalf("expected short Cantonese menu not to be truncated, got %q", gotAssistant)
			}
			if out2.Task == nil || out2.Task.Status != contracts.TaskWaitingUser {
				t.Fatalf("expected existing waiting_user task to remain waiting_user when complete_task=false, got %+v", out2.Task)
			}
		})
	}
}

func TestConversationHistoryDropsTurnsBeforePersonaUpdate(t *testing.T) {
	ctx := context.Background()
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			var store PriorityQueueStore = NewMemoryStore()
			if backend == "sqlite" {
				db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "test.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				store, err = NewSQLStore(db)
				if err != nil {
					t.Fatal(err)
				}
			}
			model := &historyModel{}
			rec := DefaultReceptionist(store, model, nil, nil)

			baseSig := contracts.Signal{
				Source:         "telegram:bot",
				Provider:       "telegram",
				AccountID:      "bot",
				Actor:          "100001",
				ConversationID: "telegram:bot:100001",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
				Kind:           "user.message",
				Lane:           contracts.LaneInteractive,
			}

			t1 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
			commitTurn := func(eventID, userText, replyText string, committedAt time.Time) {
				t.Helper()
				payload, _ := json.Marshal(map[string]string{"text": userText})
				sig := baseSig
				sig.EventID = eventID
				sig.Payload = payload
				seq, _, err := store.IngestPrioritySignal(ctx, sig)
				if err != nil {
					t.Fatal(err)
				}
				model.decision = TriageDecision{
					Decision:  DecisionFastReply,
					TaskTitle: "Chat",
					ReplyText: replyText,
				}
				out, err := rec(ctx, StoredSignal{Seq: seq, Signal: sig})
				if err != nil {
					t.Fatal(err)
				}
				act, err := buildReplyOutboxAction(out.Task.ID, sig, *out.Reply, committedAt)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.CommitDecision(ctx, DecisionCommit{
					SignalSource:  sig.Source,
					SignalEventID: sig.EventID,
					Task:          out.Task,
					IsNewTask:     out.IsNewTask,
					Events:        out.Events,
					OutboxActions: []contracts.OutboxAction{act},
					CommittedAt:   committedAt,
				}); err != nil {
					t.Fatal(err)
				}
			}

			// Turn 1 committed before persona switch.
			commitTurn("tg-old-1", "hi", "本喵在線😼", t1)

			// Persona updated after Turn 1.
			model.personaUpdatedAt = t1.Add(time.Minute)

			// Turn 2 runs after persona switch: Turn 1 must be excluded from recent_turns.
			commitTurn("tg-new-2", "test", "無意揣測動機，只是維持紀錄準確。", t1.Add(2*time.Minute))
			if len(model.request.RecentTurns) != 0 {
				t.Fatalf("expected pre-switch turns to be filtered out, got %+v", model.request.RecentTurns)
			}

			// Turn 3 runs after Turn 2: Turn 2 (post-switch) must be retained.
			p3, _ := json.Marshal(map[string]string{"text": "follow-up"})
			sig3 := baseSig
			sig3.EventID = "tg-new-3"
			sig3.Payload = p3
			seq3, _, err := store.IngestPrioritySignal(ctx, sig3)
			if err != nil {
				t.Fatal(err)
			}
			model.decision = TriageDecision{Decision: DecisionFastReply, TaskTitle: "Chat", ReplyText: "收到。"}
			if _, err := rec(ctx, StoredSignal{Seq: seq3, Signal: sig3}); err != nil {
				t.Fatal(err)
			}
			if len(model.request.RecentTurns) != 1 || model.request.RecentTurns[0].Assistant != "無意揣測動機，只是維持紀錄準確。" {
				t.Fatalf("expected only post-switch turn in recent_turns, got %+v", model.request.RecentTurns)
			}
		})
	}
}
