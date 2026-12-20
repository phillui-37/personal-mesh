package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type signalKey struct {
	source  string
	eventID string
}

// MemoryStore is a thread-safe in-memory transactional Store for offline tests and embedded mode.
type MemoryStore struct {
	mu              sync.Mutex
	nextSeq         int64
	signals         []*StoredSignal
	signalByKey     map[signalKey]*StoredSignal
	tasks           map[string]*contracts.Task
	ackCandidateIDs []string // Sorted snapshot; nil when membership changes.
	taskEvents      map[string][]contracts.TaskEvent
	outbox          map[string]*contracts.OutboxAction
	outboxOrder     []string
	outboxByTask    map[string][]string
	capabilities    map[capabilityKey]CapabilityStatus
	reminders         map[string]Reminder
	reminderProposals map[string]ReminderProposal
}

// NewMemoryStore creates an initialized empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		signalByKey:  make(map[signalKey]*StoredSignal),
		tasks:        make(map[string]*contracts.Task),
		taskEvents:   make(map[string][]contracts.TaskEvent),
		outbox:       make(map[string]*contracts.OutboxAction),
		outboxByTask: make(map[string][]string),
		capabilities: make(map[capabilityKey]CapabilityStatus),
		reminders: make(map[string]Reminder),
		reminderProposals: make(map[string]ReminderProposal),
	}
}

func (m *MemoryStore) IngestSignal(_ context.Context, sig contracts.Signal) (bool, error) {
	if err := normalizeSignal(&sig); err != nil {
		return false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.insertSignalLocked(sig), nil
}

func (m *MemoryStore) insertSignalLocked(sig contracts.Signal) bool {
	key := signalKey{source: sig.Source, eventID: sig.EventID}
	if _, exists := m.signalByKey[key]; exists {
		return false
	}

	m.nextSeq++
	priority, lane := effectiveSignalPriorityAndLane(sig)
	sig.Priority = &priority
	sig.Lane = lane
	now := time.Now().UTC()
	stored := &StoredSignal{
		Seq:         m.nextSeq,
		Signal:      cloneSignal(sig),
		ReceivedAt:  now,
		Priority:    priority,
		Lane:        lane,
		AvailableAt: now,
		MaxAttempts: defaultMaxSignalAttempts,
	}
	m.signals = append(m.signals, stored)
	m.signalByKey[key] = stored
	return true
}

func (m *MemoryStore) ListUnprocessedSignals(_ context.Context, limit int) ([]StoredSignal, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]StoredSignal, 0)
	for _, s := range m.signals {
		if s.ProcessedAt != nil {
			continue
		}
		out = append(out, cloneStoredSignal(*s))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemoryStore) CommitDecision(_ context.Context, commit DecisionCommit) (bool, error) {
	if commit.SignalSource == "" || commit.SignalEventID == "" {
		return false, fmt.Errorf("commit requires signal_source and signal_event_id")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	sig, ok := m.signalByKey[signalKey{source: commit.SignalSource, eventID: commit.SignalEventID}]
	if !ok {
		return false, fmt.Errorf("%w: signal (%s, %s)", ErrNotFound, commit.SignalSource, commit.SignalEventID)
	}
	if sig.ProcessedAt != nil {
		// Idempotent redelivery: signal already committed.
		return false, nil
	}

	now := commit.CommittedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	// Phase 1: Validate all invariants before mutating any state.
	updates, err := commit.updates()
	if err != nil {
		return false, err
	}
	for _, u := range updates {
		if u.Task.ID == "" {
			return false, fmt.Errorf("task id is required")
		}
		existing, exists := m.tasks[u.Task.ID]
		if u.IsNewTask {
			if exists {
				return false, fmt.Errorf("task %q already exists", u.Task.ID)
			}
			if err := validateTransitionChain(contracts.TaskNew, true, commit.eventsFor(u.Task.ID), u.Task.Status); err != nil {
				return false, err
			}
		} else {
			if !exists {
				return false, fmt.Errorf("%w: task %q", ErrNotFound, u.Task.ID)
			}
			events := commit.eventsFor(u.Task.ID)
			var currentAction string
			if existing.ApprovalBinding != nil {
				currentAction = existing.ApprovalBinding.Action
			}
			if err := checkIssueReviewRevision(u.Task, existing.Status, existing.IssueDraft != nil, currentAction, events, existing.Revision); err != nil {
				if commit.consumeStaleIssueReview && len(updates) == 1 {
					sig.ProcessedAt = &now
					sig.DecisionTaskID = u.Task.ID
					sig.LeaseOwner = ""
					sig.LeaseExpiresAt = nil
					return false, nil
				}
				return false, err
			}
			if err := validateTransitionChain(existing.Status, false, events, u.Task.Status); err != nil {
				return false, err
			}
		}
	}

	for _, act := range commit.OutboxActions {
		if act.ActionID == "" || act.TaskID == "" || act.Consumer == "" {
			return false, fmt.Errorf("outbox action requires action_id, task_id, and consumer")
		}
	}

	// Phase 2: Commit atomically under lock.
	for _, u := range updates {
		tCopy := cloneTask(*u.Task)
		if tCopy.CreatedAt.IsZero() {
			if prev, exists := m.tasks[tCopy.ID]; exists {
				tCopy.CreatedAt = prev.CreatedAt
			} else {
				tCopy.CreatedAt = now
			}
		}
		tCopy.UpdatedAt = now
		previous := m.tasks[tCopy.ID]
		if previous != nil && tCopy.Domain == "" {
			tCopy.Domain = previous.Domain
		}
		wasCandidate := previous != nil && isAckCandidate(previous.Status)
		if wasCandidate != isAckCandidate(tCopy.Status) {
			m.ackCandidateIDs = nil
		}
		m.tasks[tCopy.ID] = &tCopy
		if commit.Task == u.Task {
			sig.DecisionTaskID = tCopy.ID
		}
	}

	for _, ev := range commit.Events {
		evCopy := ev
		if evCopy.CreatedAt.IsZero() {
			evCopy.CreatedAt = now
		}
		m.taskEvents[evCopy.TaskID] = append(m.taskEvents[evCopy.TaskID], evCopy)
	}

	for _, act := range commit.OutboxActions {
		if _, dup := m.outbox[act.ActionID]; dup {
			continue
		}
		aCopy := cloneOutboxAction(act)
		if aCopy.Status == "" {
			aCopy.Status = contracts.OutboxPending
		}
		if aCopy.CreatedAt.IsZero() {
			aCopy.CreatedAt = now
		}
		m.outbox[aCopy.ActionID] = &aCopy
		m.outboxOrder = append(m.outboxOrder, aCopy.ActionID)
		m.outboxByTask[aCopy.TaskID] = append(m.outboxByTask[aCopy.TaskID], aCopy.ActionID)
	}

	ts := now
	sig.ProcessedAt = &ts
	return true, nil
}

func (m *MemoryStore) GetTask(_ context.Context, taskID string) (*contracts.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[taskID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneTask(*t)
	return &cp, nil
}

func isAckCandidate(status contracts.TaskStatus) bool {
	return status == contracts.TaskCompleted || status == contracts.TaskCancelled
}

func (m *MemoryStore) ListTaskAckCandidateIDs(_ context.Context, after string, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ackCandidateIDs == nil {
		ids := make([]string, 0)
		for id, task := range m.tasks {
			if isAckCandidate(task.Status) {
				ids = append(ids, id)
			}
		}
		slices.Sort(ids)
		m.ackCandidateIDs = ids
	}
	start := sort.Search(len(m.ackCandidateIDs), func(i int) bool { return m.ackCandidateIDs[i] > after })
	page := m.ackCandidateIDs[start:]
	return slices.Clone(page[:min(limit, len(page))]), nil
}

func (m *MemoryStore) ListTasks(_ context.Context, filter TaskFilter) ([]contracts.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]contracts.Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		if filter.ConversationID != "" && t.ConversationID != filter.ConversationID {
			continue
		}
		if filter.ParentTaskID != "" && t.ParentTaskID != filter.ParentTaskID {
			continue
		}
		if filter.ExcludeTerminal && isTerminalStatus(t.Status) {
			continue
		}
		if filter.Status != "" && t.Status != filter.Status {
			continue
		}
		out = append(out, cloneTask(*t))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

func (m *MemoryStore) ListTaskEvents(_ context.Context, taskID string) ([]contracts.TaskEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	events := m.taskEvents[taskID]
	out := make([]contracts.TaskEvent, len(events))
	copy(out, events)
	return out, nil
}

func (m *MemoryStore) ListOutboxByTask(_ context.Context, taskID string) ([]contracts.OutboxAction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ids := m.outboxByTask[taskID]
	out := make([]contracts.OutboxAction, 0, len(ids))
	for _, id := range ids {
		if act, ok := m.outbox[id]; ok {
			out = append(out, cloneOutboxAction(*act))
		}
	}
	return out, nil
}

func (m *MemoryStore) GetOutboxAction(_ context.Context, actionID string) (*contracts.OutboxAction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	act, ok := m.outbox[actionID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneOutboxAction(*act)
	return &cp, nil
}

func (m *MemoryStore) ClaimPendingOutbox(_ context.Context, limit int) ([]contracts.OutboxAction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]contracts.OutboxAction, 0)
	for _, id := range m.outboxOrder {
		act := m.outbox[id]
		if act.Status != contracts.OutboxPending {
			continue
		}
		out = append(out, cloneOutboxAction(*act))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemoryStore) AckOutbox(ctx context.Context, actionID string, deliveredAt time.Time) error {
	_, err := m.AckOutboxWithResult(ctx, actionID, deliveredAt, nil)
	return err
}

func (m *MemoryStore) AckOutboxWithResult(_ context.Context, actionID string, deliveredAt time.Time, resultSignal *contracts.Signal) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	act, ok := m.outbox[actionID]
	if !ok {
		return false, ErrNotFound
	}
	if act.Status != contracts.OutboxPending && act.Status != contracts.OutboxUncertain {
		return false, nil
	}
	var sig contracts.Signal
	if resultSignal != nil {
		sig = *resultSignal
		if err := normalizeResultSignal(&sig); err != nil {
			return false, err
		}
	}
	if deliveredAt.IsZero() {
		deliveredAt = time.Now().UTC()
	}
	ts := deliveredAt
	if act.Status == contracts.OutboxPending {
		act.Attempts++
	}
	act.Status = contracts.OutboxDelivered
	act.LastError = ""
	act.DeliveredAt = &ts
	if resultSignal != nil {
		m.insertSignalLocked(sig)
	}
	return true, nil
}

func (m *MemoryStore) AckPersonalOutbox(_ context.Context, actionID, taskID, resultStatus string, deliveredAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	act, ok := m.outbox[actionID]
	if !ok {
		return false, ErrNotFound
	}
	if act.Status != contracts.OutboxPending && act.Status != contracts.OutboxUncertain {
		return false, nil
	}
	if deliveredAt.IsZero() {
		deliveredAt = time.Now().UTC()
	}
	ts := deliveredAt.UTC()
	if act.Status == contracts.OutboxPending {
		act.Attempts++
	}
	act.Status = contracts.OutboxDelivered
	act.LastError = ""
	act.DeliveredAt = &ts

	target, rationale := personalTerminalTaskStatus(resultStatus)
	if target == "" || taskID == "" {
		return true, nil
	}
	task := m.tasks[taskID]
	if task == nil || (task.Status != contracts.TaskWaitingConsumer && task.Status != contracts.TaskActive && task.Status != contracts.TaskWaitingWorker) {
		return true, nil
	}
	for _, otherID := range m.outboxByTask[taskID] {
		if otherID == actionID {
			continue
		}
		other := m.outbox[otherID]
		if other == nil || strings.HasPrefix(other.Consumer, "reply.") {
			continue
		}
		if other.Status == contracts.OutboxPending || other.Status == contracts.OutboxUncertain {
			return true, nil
		}
	}
	cur := task.Status
	if target == contracts.TaskCompleted && cur != contracts.TaskActive {
		if !contracts.ValidTaskTransition(cur, contracts.TaskActive) {
			return true, nil
		}
		m.taskEvents[taskID] = append(m.taskEvents[taskID], contracts.TaskEvent{
			ID:            "ev-personal-" + actionID + "-active",
			TaskID:        taskID,
			SignalSource:  "personal:dispatcher",
			SignalEventID: actionID,
			FromStatus:    cur,
			ToStatus:      contracts.TaskActive,
			Rationale:     rationale,
			CreatedAt:     ts,
		})
		cur = contracts.TaskActive
	}
	if !contracts.ValidTaskTransition(cur, target) {
		return true, nil
	}
	m.taskEvents[taskID] = append(m.taskEvents[taskID], contracts.TaskEvent{
		ID:            "ev-personal-" + actionID + "-terminal",
		TaskID:        taskID,
		SignalSource:  "personal:dispatcher",
		SignalEventID: actionID,
		FromStatus:    cur,
		ToStatus:      target,
		Rationale:     rationale,
		CreatedAt:     ts,
	})
	wasCandidate := isAckCandidate(task.Status)
	task.Status = target
	task.Domain = contracts.DomainPersonal
	task.Revision++
	task.UpdatedAt = ts
	if wasCandidate != isAckCandidate(task.Status) {
		m.ackCandidateIDs = nil
	}
	return true, nil
}

func (m *MemoryStore) FailOutbox(_ context.Context, actionID string, errMsg string, maxAttempts int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	act, ok := m.outbox[actionID]
	if !ok {
		return ErrNotFound
	}
	if act.Status != contracts.OutboxPending && act.Status != contracts.OutboxUncertain {
		return nil
	}
	if act.Status == contracts.OutboxPending {
		act.Attempts++
	}
	act.Status = contracts.OutboxPending
	act.LastError = errMsg
	if maxAttempts > 0 && act.Attempts >= maxAttempts {
		act.Status = contracts.OutboxFailed
	}
	return nil
}

func (m *MemoryStore) MarkOutboxUncertain(_ context.Context, actionID string, _ time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	act := m.outbox[actionID]
	if act == nil || act.Status != contracts.OutboxPending {
		return false, nil
	}
	act.Status = contracts.OutboxUncertain
	act.Attempts++
	return true, nil
}

func (m *MemoryStore) RevertOutboxPending(_ context.Context, actionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if act := m.outbox[actionID]; act != nil && act.Status == contracts.OutboxUncertain {
		act.Status = contracts.OutboxPending
		if act.Attempts > 0 {
			act.Attempts--
		}
		if now := time.Now().UTC(); act.CreatedAt.Before(now) {
			act.CreatedAt = now
		}
	}
	return nil
}

func (m *MemoryStore) AckOutboxDropped(_ context.Context, actionID string, droppedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	act, ok := m.outbox[actionID]
	if !ok {
		return false, ErrNotFound
	}
	if act.Status != contracts.OutboxPending && act.Status != contracts.OutboxUncertain {
		return false, nil
	}
	if droppedAt.IsZero() {
		droppedAt = time.Now().UTC()
	}
	ts := droppedAt.UTC()
	if act.Status == contracts.OutboxPending {
		act.Attempts++
	}
	act.Status = contracts.OutboxDropped
	act.LastError = ""
	act.DeliveredAt = &ts
	return true, nil
}

func cloneRawJSON(in json.RawMessage) json.RawMessage {
	if in == nil {
		return nil
	}
	cp := make(json.RawMessage, len(in))
	copy(cp, in)
	return cp
}

func cloneReplyTarget(rt *contracts.ReplyTarget) *contracts.ReplyTarget {
	if rt == nil {
		return nil
	}
	cp := *rt
	return &cp
}

func cloneSignal(s contracts.Signal) contracts.Signal {
	s.ReplyTarget = cloneReplyTarget(s.ReplyTarget)
	s.Payload = cloneRawJSON(s.Payload)
	if s.Priority != nil {
		p := *s.Priority
		s.Priority = &p
	}
	return s
}

func cloneStoredSignal(s StoredSignal) StoredSignal {
	s.Signal = cloneSignal(s.Signal)
	if s.ProcessedAt != nil {
		ts := *s.ProcessedAt
		s.ProcessedAt = &ts
	}
	if s.LeaseExpiresAt != nil {
		ts := *s.LeaseExpiresAt
		s.LeaseExpiresAt = &ts
	}
	if s.DeadLetteredAt != nil {
		ts := *s.DeadLetteredAt
		s.DeadLetteredAt = &ts
	}
	return s
}

func cloneTask(t contracts.Task) contracts.Task {
	t.OriginChannel = cloneReplyTarget(t.OriginChannel)
	if t.IssueDraft != nil {
		draft := *t.IssueDraft
		t.IssueDraft = &draft
	}
	if t.CancelRequestedAt != nil {
		ts := *t.CancelRequestedAt
		t.CancelRequestedAt = &ts
	}
	if t.ApprovalBinding != nil {
		ab := *t.ApprovalBinding
		t.ApprovalBinding = &ab
	}
	return t
}

func cloneOutboxAction(a contracts.OutboxAction) contracts.OutboxAction {
	a.Payload = cloneRawJSON(a.Payload)
	if a.DeliveredAt != nil {
		ts := *a.DeliveredAt
		a.DeliveredAt = &ts
	}
	return a
}
