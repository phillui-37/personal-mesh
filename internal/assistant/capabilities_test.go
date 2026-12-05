package assistant_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubTriageModel struct {
	lastReq  assistant.TriageRequest
	decision assistant.TriageDecision
}

func (s *stubTriageModel) Triage(_ context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	s.lastReq = req
	return s.decision, nil
}

func TestCapabilityAwareLane1DirectFinishAndGuards(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 8, 10, 0, 0, time.UTC)

	reg := assistant.NewCapabilityRegistry([]assistant.CapabilitySpec{
		{
			Name:        "dagu-workflows",
			Kind:        "consumer",
			Consumer:    "consumer.dagu",
			Operations:  []string{"enqueue_dag"},
			Workflows:   []string{"github-issue-fix", "github-pr-review"},
			Description: "Registered coding workflows",
		},
	})

	fleetProvider := func(context.Context) (assistant.DeviceFleetSnapshot, error) {
		return assistant.DeviceFleetSnapshot{
			Devices: []assistant.DeviceInfo{
				{ID: "xps-worker", Role: "worker", Status: assistant.DeviceIdle, Health: "healthy"},
			},
		}, nil
	}

	t.Run("fleet status question injects live fleet note and blocks bogus offload", func(t *testing.T) {
		store := assistant.NewMemoryStore()
		// Even if the LLM mistakenly returns DecisionDelegate with a hallucinated probe DAG,
		// Lane 1 must answer directly from live fleet status and finish as TaskCompleted without offloading.
		model := &stubTriageModel{
			decision: assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Query workers",
				Delegate: &assistant.DelegateSpec{
					Consumer:  "consumer.dagu",
					Operation: "enqueue_dag",
					Input:     json.RawMessage(`{"dag":"probe-workers"}`),
				},
			},
		}
		rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			DeviceStatus:      fleetProvider,
			AuthorizedOwnerID: "owner-1",
			Capabilities:      reg,
		})
		out, err := rec(ctx, assistant.StoredSignal{
			Signal: contracts.Signal{
				Source:         "telegram:bot",
				EventID:        "tg-status-1",
				Actor:          "12345",
				ConversationID: "telegram:bot:12345",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
				Payload:        json.RawMessage(`{"text":"成個 pipeline 有邊個 worker 做緊嘢"}`),
			},
		})
		if err != nil {
			t.Fatalf("receptionist error: %v", err)
		}
		if out.Offload != nil {
			t.Fatalf("expected no Lane 2 offload for fleet status query, got %+v", out.Offload)
		}
		if out.Task == nil || out.Task.Status != contracts.TaskCompleted {
			t.Fatalf("expected TaskCompleted, got %+v", out.Task)
		}
		if out.Reply == nil || !strings.Contains(out.Reply.Text, "xps-worker") {
			t.Fatalf("expected live fleet reply mentioning xps-worker, got %+v", out.Reply)
		}
		joinedNotes := strings.Join(model.lastReq.ContextNotes, "\n")
		if !strings.Contains(joinedNotes, "CAPABILITY MANIFEST") || !strings.Contains(joinedNotes, "LIVE FLEET STATUS") {
			t.Fatalf("expected manifest and live fleet status in triage ContextNotes, got %q", joinedNotes)
		}
	})

	t.Run("unsupported delegate workflow is declined cleanly in Lane 1", func(t *testing.T) {
		store := assistant.NewMemoryStore()
		model := &stubTriageModel{
			decision: assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Run nonexistent DAG",
				Delegate: &assistant.DelegateSpec{
					Consumer:  "consumer.dagu",
					Operation: "enqueue_dag",
					Input:     json.RawMessage(`{"dag":"invented-probe-dag"}`),
				},
			},
		}
		rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			Capabilities: reg,
		})
		out, err := rec(ctx, assistant.StoredSignal{
			Signal: contracts.Signal{
				Source:         "telegram:bot",
				EventID:        "tg-unsup-1",
				Actor:          "12345",
				ConversationID: "telegram:bot:12345",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
				Payload:        json.RawMessage(`{"text":"幫我落一個 backup-nas DAG"}`),
			},
		})
		if err != nil {
			t.Fatalf("receptionist error: %v", err)
		}
		if out.Offload != nil {
			t.Fatalf("expected unsupported DAG not to offload, got %+v", out.Offload)
		}
		if out.Task == nil || out.Task.Status != contracts.TaskCompleted {
			t.Fatalf("expected TaskCompleted, got %+v", out.Task)
		}
		if out.Reply == nil || !strings.Contains(out.Reply.Text, "invented-probe-dag") {
			t.Fatalf("expected unsupported notice naming invalid workflow, got %+v", out.Reply)
		}
	})

	t.Run("casual fast_reply finishes as TaskCompleted even if model sets complete_task=false", func(t *testing.T) {
		store := assistant.NewMemoryStore()
		falseVal := false
		model := &stubTriageModel{
			decision: assistant.TriageDecision{
				Decision:     assistant.DecisionFastReply,
				TaskTitle:    "Channel ping",
				ReplyText:    "收到，channel 通。",
				CompleteTask: &falseVal,
			},
		}
		rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			Capabilities: reg,
		})
		out, err := rec(ctx, assistant.StoredSignal{
			Signal: contracts.Signal{
				Source:         "telegram:bot",
				EventID:        "tg-ping-1",
				Actor:          "12345",
				ConversationID: "telegram:bot:12345",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
				Payload:        json.RawMessage(`{"text":"ping"}`),
			},
		})
		if err != nil {
			t.Fatalf("receptionist error: %v", err)
		}
		if out.Task == nil || out.Task.Status != contracts.TaskCompleted {
			t.Fatalf("expected fast_reply to complete cleanly, got %+v", out.Task)
		}
	})

	t.Run("registered workflow delegate still offloads to Lane 2", func(t *testing.T) {
		store := assistant.NewMemoryStore()
		model := &stubTriageModel{
			decision: assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Fix GitHub issue",
				Delegate: &assistant.DelegateSpec{
					Consumer:  "consumer.dagu",
					Operation: "enqueue_dag",
					Input:     json.RawMessage(`{"dag":"github-issue-fix","params":{"ISSUE_NUMBER":"42"}}`),
				},
			},
		}
		rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			Capabilities: reg,
		})
		out, err := rec(ctx, assistant.StoredSignal{
			Signal: contracts.Signal{
				Source:         "telegram:bot",
				EventID:        "tg-valid-1",
				Actor:          "12345",
				ConversationID: "telegram:bot:12345",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
				Payload:        json.RawMessage(`{"text":"run github-issue-fix for #42"}`),
			},
		})
		if err != nil {
			t.Fatalf("receptionist error: %v", err)
		}
		if out.Offload == nil {
			t.Fatal("expected registered workflow to offload to Lane 2")
		}
		if out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker {
			t.Fatalf("expected TaskWaitingWorker for valid delegate, got %+v", out.Task)
		}
	})

	t.Run("explicit registered workflow is not swallowed by fleet status check", func(t *testing.T) {
		store := assistant.NewMemoryStore()
		model := &stubTriageModel{
			decision: assistant.TriageDecision{
				Decision:  assistant.DecisionDelegate,
				TaskTitle: "Review PR 42",
				Delegate: &assistant.DelegateSpec{
					Consumer:  "consumer.dagu",
					Operation: "enqueue_dag",
					Input:     json.RawMessage(`{"dag":"github-pr-review","params":{"PR_NUMBER":"42"}}`),
				},
			},
		}
		rec := assistant.DefaultReceptionistWithOptions(store, model, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			DeviceStatus:      fleetProvider,
			AuthorizedOwnerID: "owner-1",
			Capabilities:      reg,
		})
		out, err := rec(ctx, assistant.StoredSignal{
			Signal: contracts.Signal{
				Source:         "telegram:bot",
				EventID:        "tg-pr-check-1",
				Actor:          "12345",
				ConversationID: "telegram:bot:12345",
				ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
				Payload:        json.RawMessage(`{"text":"Run github-pr-review on the worker to check PR 42"}`),
			},
		})
		if err != nil {
			t.Fatalf("receptionist error: %v", err)
		}
		if out.Offload == nil || out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker {
			t.Fatalf("expected registered workflow delegate to proceed, got offload=%+v task=%+v", out.Offload, out.Task)
		}
	})

	t.Run("blank operation and empty dagu allowlist fail closed", func(t *testing.T) {
		if ok, _ := reg.ValidateDelegate(&assistant.DelegateSpec{
			Consumer: "consumer.dagu",
			Input:    json.RawMessage(`{"dag":"github-issue-fix"}`),
		}); ok {
			t.Fatal("expected blank operation to fail validation")
		}
		emptyDagu := assistant.NewCapabilityRegistry([]assistant.CapabilitySpec{{
			Name:       "dagu-empty",
			Kind:       "consumer",
			Consumer:   "consumer.dagu",
			Operations: []string{"enqueue_dag"},
		}})
		if ok, _ := emptyDagu.ValidateDelegate(&assistant.DelegateSpec{
			Consumer:  "consumer.dagu",
			Operation: "enqueue_dag",
			Input:     json.RawMessage(`{"dag":"anything"}`),
		}); ok {
			t.Fatal("expected consumer.dagu with empty workflow allowlist to fail closed")
		}
	})
}
