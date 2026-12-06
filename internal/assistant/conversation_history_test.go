package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type historyModel struct {
	request  TriageRequest
	decision TriageDecision
}

func (m *historyModel) Triage(_ context.Context, req TriageRequest) (TriageDecision, error) {
	m.request = req
	return m.decision, nil
}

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
				user := fmt.Sprintf("u%02d%s", i, strings.Repeat("界", 100))
				reply := fmt.Sprintf("r%02d%s", i, strings.Repeat("界", 100))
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
						for prefix, value := range map[string]string{"u": turn.User, "r": turn.Assistant} {
							if !strings.HasPrefix(value, fmt.Sprintf("%s%02d", prefix, j+2)) || len(value) > 160 || !utf8.ValidString(value) {
								t.Fatalf("turn %d: %q", j, value)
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
}
