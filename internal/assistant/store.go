package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	// ErrNotFound indicates a requested task, signal, or outbox action does not exist.
	ErrNotFound = errors.New("assistant: not found")
	// ErrInvalidTransition indicates a task status change violates contracts.ValidTaskTransition.
	ErrInvalidTransition = errors.New("assistant: invalid task state transition")
)

// StoredSignal wraps a normalized Signal with store-assigned commit sequence and processing metadata.
type StoredSignal struct {
	Seq            int64            `json:"seq"`
	Signal         contracts.Signal `json:"signal"`
	ReceivedAt     time.Time        `json:"received_at"`
	ProcessedAt    *time.Time       `json:"processed_at,omitempty"`
	DecisionTaskID string           `json:"decision_task_id,omitempty"`
	Priority       int              `json:"priority"`
	Lane           string           `json:"lane,omitempty"`
	AvailableAt    time.Time        `json:"available_at,omitempty"`
	LeaseOwner     string           `json:"lease_owner,omitempty"`
	LeaseExpiresAt *time.Time       `json:"lease_expires_at,omitempty"`
	Attempts       int              `json:"attempts,omitempty"`
	MaxAttempts    int              `json:"max_attempts,omitempty"`
	LastError      string           `json:"last_error,omitempty"`
	DeadLetteredAt *time.Time       `json:"dead_lettered_at,omitempty"`
}

// DecisionCommit captures the atomic state mutation for a single processed signal.
// CommitDecision applies all fields in one transaction: marking the signal processed,
// creating or updating the task (validating each transition in Events), appending TaskEvents,
// and inserting OutboxActions.
type TaskCommitUpdate struct {
	Task      *contracts.Task
	IsNewTask bool
}

type DecisionCommit struct {
	consumeStaleIssueReview bool
	AdditionalTasks         []TaskCommitUpdate
	SignalSource            string
	SignalEventID           string
	Task                    *contracts.Task
	IsNewTask               bool
	Events                  []contracts.TaskEvent
	OutboxActions           []contracts.OutboxAction
	CommittedAt             time.Time
}

func (c DecisionCommit) updates() ([]TaskCommitUpdate, error) {
	updates := []TaskCommitUpdate{}
	if c.Task != nil {
		updates = append(updates, TaskCommitUpdate{c.Task, c.IsNewTask})
	}
	updates = append(updates, c.AdditionalTasks...)
	seen := map[string]bool{}
	for _, u := range updates {
		if u.Task == nil || u.Task.ID == "" || seen[u.Task.ID] {
			return nil, errors.New("missing or duplicate task in decision")
		}
		seen[u.Task.ID] = true
	}
	for _, ev := range c.Events {
		if !seen[ev.TaskID] {
			return nil, errors.New("event references task outside decision")
		}
	}
	return updates, nil
}

func (c DecisionCommit) eventsFor(id string) []contracts.TaskEvent {
	var events []contracts.TaskEvent
	for _, ev := range c.Events {
		if ev.TaskID == id {
			events = append(events, ev)
		}
	}
	return events
}

// TaskFilter constrains ListTasks queries.
type TaskFilter struct {
	ConversationID  string
	ParentTaskID    string
	ExcludeTerminal bool
	Status          contracts.TaskStatus
	Limit           int
}

// TaskDetail bundles a task with its audit events and outbox actions.
type TaskDetail struct {
	Task   contracts.Task           `json:"task"`
	Events []contracts.TaskEvent    `json:"events"`
	Outbox []contracts.OutboxAction `json:"outbox"`
}

// Store defines the transactional persistence boundary for the assistant decision loop and outbox.
type Store interface {
	// IngestSignal durably records an inbound signal, enforcing UNIQUE(source, event_id).
	// Returns inserted=false and err=nil on duplicate replay.
	IngestSignal(ctx context.Context, sig contracts.Signal) (inserted bool, err error)

	// ListUnprocessedSignals returns unprocessed signals in commit order.
	ListUnprocessedSignals(ctx context.Context, limit int) ([]StoredSignal, error)

	// CommitDecision atomically marks the signal processed, creates/updates the task,
	// appends task_events, and inserts outbox_actions. If the signal was already processed,
	// it returns committed=false, err=nil without creating duplicate tasks or outbox actions.
	CommitDecision(ctx context.Context, commit DecisionCommit) (committed bool, err error)

	// GetTask fetches a single task by ID or returns ErrNotFound.
	GetTask(ctx context.Context, taskID string) (*contracts.Task, error)

	// ListTaskAckCandidateIDs returns up to limit completed or cancelled IDs strictly after the cursor.
	ListTaskAckCandidateIDs(ctx context.Context, after string, limit int) ([]string, error)

	// ListTasks lists tasks matching filter, ordered newest-updated first.
	ListTasks(ctx context.Context, filter TaskFilter) ([]contracts.Task, error)

	// ListTaskEvents returns the audit trail of events for taskID in chronological order.
	ListTaskEvents(ctx context.Context, taskID string) ([]contracts.TaskEvent, error)

	// ListOutboxByTask returns all outbox actions associated with taskID in creation order.
	ListOutboxByTask(ctx context.Context, taskID string) ([]contracts.OutboxAction, error)

	// GetOutboxAction fetches an outbox action by its stable action_id.
	GetOutboxAction(ctx context.Context, actionID string) (*contracts.OutboxAction, error)

	// ClaimPendingOutbox returns pending outbox actions ready for delivery in creation order.
	ClaimPendingOutbox(ctx context.Context, limit int) ([]contracts.OutboxAction, error)

	// AckOutbox marks an outbox action as delivered.
	AckOutbox(ctx context.Context, actionID string, deliveredAt time.Time) error

	// AckOutboxWithResult atomically marks an action delivered and ingests an optional result signal.
	// It reports whether the action transitioned from pending to delivered.
	AckOutboxWithResult(ctx context.Context, actionID string, deliveredAt time.Time, resultSignal *contracts.Signal) (acked bool, err error)

	// FailOutbox increments attempts, records last_error, and marks failed once attempts >= maxAttempts.
	FailOutbox(ctx context.Context, actionID string, errMsg string, maxAttempts int) error
}

// PersonalOutboxStore atomically acknowledges a Personal-domain outbox action and persists
// its terminal task status without emitting any signal into the Ops signal inbox or copying
// private consumer output into Ops-visible fields.
type PersonalOutboxStore interface {
	AckPersonalOutbox(ctx context.Context, actionID, taskID, resultStatus string, deliveredAt time.Time) (acked bool, err error)
}

func personalTerminalTaskStatus(resultStatus string) (contracts.TaskStatus, string) {
	switch resultStatus {
	case "succeeded":
		return contracts.TaskCompleted, "personal capability completed"
	case "failed":
		return contracts.TaskFailed, "personal capability failed"
	case "cancelled":
		return contracts.TaskCancelled, "personal capability cancelled"
	default:
		return "", ""
	}
}

func normalizeSignal(sig *contracts.Signal) error {
	if sig.Source == "" || sig.EventID == "" {
		return errors.New("signal source and event_id are required")
	}
	if sig.SchemaVersion == "" {
		sig.SchemaVersion = "1"
	}
	if sig.EmittedAt.IsZero() {
		sig.EmittedAt = time.Now().UTC()
	}
	if len(sig.Payload) == 0 {
		sig.Payload = []byte(`{}`)
	}
	return nil
}

func normalizeResultSignal(sig *contracts.Signal) error {
	if sig.Kind == "" {
		return errors.New("signal kind is required")
	}
	if err := normalizeSignal(sig); err != nil {
		return err
	}
	if !json.Valid(sig.Payload) {
		return errors.New("result signal payload must be valid JSON")
	}
	return nil
}

var errIssueRevisionChanged = errors.New("issue review revision changed")

// A draft can return to or remain in the same status with a new question or approval
// payload while another reply or draft is in flight. Check under the transition lock
// for every issue-draft update, including same-status writes with no transition events.
func checkIssueReviewRevision(task *contracts.Task, currentStatus contracts.TaskStatus, currentHasIssueDraft bool, currentBindingAction string, events []contracts.TaskEvent, currentRevision int) error {
	issueReview := task.IssueDraft != nil ||
		currentHasIssueDraft ||
		(task.ApprovalBinding != nil && task.ApprovalBinding.Action == "create_issue") ||
		currentBindingAction == "create_issue"
	if !issueReview {
		return nil
	}
	inReview := currentStatus == contracts.TaskWaitingApproval ||
		currentStatus == contracts.TaskWaitingUser ||
		task.Status == contracts.TaskWaitingApproval ||
		task.Status == contracts.TaskWaitingUser ||
		(len(events) > 0 && (events[0].FromStatus == contracts.TaskWaitingApproval || events[0].FromStatus == contracts.TaskWaitingUser))
	if inReview && task.Revision != currentRevision+1 {
		return fmt.Errorf("%w for task %s", errIssueRevisionChanged, task.ID)
	}
	return nil
}

// validateTransitionChain verifies every event transition in a commit against contracts.ValidTaskTransition.
func validateTransitionChain(initial contracts.TaskStatus, isNew bool, events []contracts.TaskEvent, finalStatus contracts.TaskStatus) error {
	if len(events) == 0 {
		if !isNew && initial != "" && finalStatus != "" && initial != finalStatus {
			// Prevent a stale no-op commit (empty events) from silently regressing a
			// waiting_worker task back to waiting_consumer; legitimate transitions emit events.
			if initial == contracts.TaskWaitingWorker && finalStatus == contracts.TaskWaitingConsumer {
				return ErrInvalidTransition
			}
			if !contracts.ValidTaskTransition(initial, finalStatus) {
				return ErrInvalidTransition
			}
		}
		return nil
	}
	cur := initial
	if isNew && cur == "" {
		cur = contracts.TaskNew
	}
	for _, ev := range events {
		from := ev.FromStatus
		if from == "" {
			from = cur
		}
		if cur != "" && from != cur {
			return ErrInvalidTransition
		}
		if from != ev.ToStatus {
			if !contracts.ValidTaskTransition(from, ev.ToStatus) {
				return ErrInvalidTransition
			}
		}
		cur = ev.ToStatus
	}
	if finalStatus != "" && cur != finalStatus {
		return ErrInvalidTransition
	}
	return nil
}

// UncertainOutboxStore reserves an irreversible send before contacting the reply channel.
type UncertainOutboxStore interface {
	MarkOutboxUncertain(ctx context.Context, actionID string, attemptTime time.Time) (bool, error)
	RevertOutboxPending(ctx context.Context, actionID string) error
}

// DropOutboxStore atomically marks an outbox action dropped (e.g. quiet-hours drop policy)
// alongside any linked proactive_turns record.
type DropOutboxStore interface {
	AckOutboxDropped(ctx context.Context, actionID string, droppedAt time.Time) (bool, error)
}
