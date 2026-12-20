package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// ReplyButton defines one interactive button attached to a reply.<channel> action.
type ReplyButton struct {
	Label string `json:"label"`
	Data  string `json:"data"`
}

// ReplyPayload is the normalized input payload emitted for reply.<channel> outbox actions.
type ReplyPayload struct {
	Channel           string          `json:"channel"`
	Address           string          `json:"address"`
	Text              string          `json:"text"`
	Urgency           string          `json:"urgency,omitempty"`
	QuietPolicy       string          `json:"quiet_policy,omitempty"` // "" | "defer" | "drop" | "bypass"
	OwnerID           string          `json:"owner_id,omitempty"`
	Kind              string          `json:"kind,omitempty"`
	PhotoPath         string          `json:"photo_path,omitempty"`
	PhotoBase64       string          `json:"photo_base64,omitempty"`
	PhotoFilename     string          `json:"photo_filename,omitempty"`
	PhotoURL          string          `json:"photo_url,omitempty"`
	StickerID         string          `json:"sticker_id,omitempty"`
	StickerPath       string          `json:"sticker_path,omitempty"`
	ReactionEmoji     string          `json:"reaction_emoji,omitempty"`
	ReactionMessageID int64           `json:"reaction_message_id,omitempty"`
	ReactionIsBig     bool            `json:"reaction_is_big,omitempty"`
	Buttons           [][]ReplyButton `json:"buttons,omitempty"`
}

// NodeReadyPayload is expected for signals with kind == "node.ready".
type NodeReadyPayload struct {
	NodeID     string `json:"node_id"`
	GuardState string `json:"guard_state,omitempty"`
}

// ContextNotesProvider returns curated memory statements for triage.
type ContextNotesProvider func(context.Context, contracts.Signal) ([]string, error)
type DreamOutcome struct {
	RunID          string
	Status         string
	Summary        string
	TierCProposals []contracts.ImprovementProposal
}
type DreamHandler func(context.Context, contracts.Signal) (*DreamOutcome, error)

// BackendOutcome runs dreaming and prepares the existing human-approval task.
func (handler DreamHandler) BackendOutcome(ctx context.Context, sig contracts.Signal, now time.Time) (BackendOutcome, error) {
	outcome, err := handler(ctx, sig)
	if err != nil {
		return BackendOutcome{}, err
	}
	if outcome == nil {
		return BackendOutcome{}, errors.New("dream handler returned no outcome")
	}
	var result BackendOutcome
	if len(outcome.TierCProposals) > 0 {
		var lines []string
		for _, p := range outcome.TierCProposals {
			lines = append(lines, fmt.Sprintf("%s (%s): %s", p.ID, p.Target, p.Diff))
		}
		task := &contracts.Task{ID: deterministicID("task", sig.Source, sig.EventID), Title: "Approve Tier C dreaming proposals", OriginChannel: cloneReplyTarget(sig.ReplyTarget), Summary: strings.Join(lines, "\n"), Status: contracts.TaskNew, CreatedAt: now, UpdatedAt: now}
		result.Task = task
		result.IsNewTask = true
		result.Events = append(result.Events, taskStep(sig, task, contracts.TaskActive, "dream cycle "+outcome.RunID, 0, now), taskStep(sig, task, contracts.TaskWaitingApproval, task.Title, 1, now))
		if sig.ReplyTarget != nil && sig.ReplyTarget.Channel != "" {
			reply, err := buildReplyAction(sig.Source, sig.EventID, task.ID, 0, sig.ReplyTarget, task.Title+"\n"+task.Summary, "normal", now)
			if err != nil {
				return BackendOutcome{}, err
			}
			result.Outbox = append(result.Outbox, reply)
		}
	}
	return result, nil
}

func (e *Engine) SetContextNotesProvider(provider ContextNotesProvider) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.contextNotes = provider
}
func (e *Engine) SetDreamHandler(handler DreamHandler) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.dream = handler
}

func (e *Engine) SetWorkingMemory(working *WorkingMemory) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.workingMemory = working
}

// SetMemoryDisabledFn configures an optional predicate that freezes memory context and writes without clearing data.
func (e *Engine) SetMemoryDisabledFn(fn func() bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.memoryDisabledFn = fn
}

func (e *Engine) isMemoryDisabled() bool {
	return e.memoryDisabledFn != nil && e.memoryDisabledFn()
}

// Engine implements the Single Logical Decision Loop for assistant-core.
type Engine struct {
	workingMemory    *WorkingMemory
	memoryDisabledFn func() bool
	contextNotes     ContextNotesProvider
	dream            DreamHandler
	store            Store
	model            ModelClient
	logger           *slog.Logger
	nowFn            func() time.Time
	mu               sync.Mutex
}

// NewEngine constructs an Engine wired to store and model.
func NewEngine(store Store, model ModelClient, logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		store:  store,
		model:  model,
		logger: logger,
		nowFn:  func() time.Time { return time.Now().UTC() },
	}
}

// SetClock overrides the clock used for timestamps (useful in deterministic tests).
func (e *Engine) SetClock(fn func() time.Time) {
	if fn != nil {
		e.nowFn = fn
	}
}

// ProcessBatch consumes up to limit unprocessed signals in commit order.
// Returns the number of signals committed.
func (e *Engine) ProcessBatch(ctx context.Context, limit int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	pending, err := e.store.ListUnprocessedSignals(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("list unprocessed signals: %w", err)
	}
	processed := 0
	for _, stored := range pending {
		if ctx.Err() != nil {
			return processed, ctx.Err()
		}
		committed, err := e.processOne(ctx, stored.Signal)
		if err != nil {
			if stored.Signal.Kind == "consumer_result" || stored.Signal.Kind == "node.ready" {
				return processed, fmt.Errorf("process control signal (%s, %s): %w", stored.Signal.Source, deterministicID("sig", stored.Signal.Source, stored.Signal.EventID), err)
			}
			return processed, fmt.Errorf("process signal (%s, %s): %w", stored.Signal.Source, stored.Signal.EventID, err)
		}
		if committed {
			processed++
		}
	}
	return processed, nil
}

// Run polls and processes signals until ctx is cancelled.
func (e *Engine) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := e.ProcessBatch(ctx, 32); err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Error("decision loop batch failed", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// TransitionTask applies a validated manual or programmatic transition directly via CommitDecision semantics.
func (e *Engine) ValidateTransition(from, to contracts.TaskStatus) error {
	if !contracts.ValidTaskTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}

func (e *Engine) processOne(ctx context.Context, sig contracts.Signal) (bool, error) {
	if MatchCronJobKind(sig, "dream_cycle") && e.dream != nil {
		now := e.nowFn()
		if e.isMemoryDisabled() {
			return e.store.CommitDecision(ctx, DecisionCommit{
				SignalSource:  sig.Source,
				SignalEventID: sig.EventID,
				CommittedAt:   now,
			})
		}
		outcome, err := e.dream.BackendOutcome(ctx, sig, now)
		if err != nil {
			return false, err
		}
		return e.store.CommitDecision(ctx, DecisionCommit{
			SignalSource: sig.Source, SignalEventID: sig.EventID, CommittedAt: now,
			Task: outcome.Task, IsNewTask: outcome.IsNewTask, Events: outcome.Events, OutboxActions: outcome.Outbox,
		})
	}
	switch sig.Kind {
	case "consumer_result":
		return e.handleConsumerResult(ctx, sig)
	case "node.ready":
		return e.handleNodeReady(ctx, sig)
	default:
		return e.handleTriageSignal(ctx, sig)
	}
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func decodeConsumerResult(payload json.RawMessage) (contracts.ConsumerResult, error) {
	trimmed := strings.TrimSpace(string(payload))
	if !strings.HasPrefix(trimmed, "{") {
		return contracts.ConsumerResult{}, errors.New("invalid consumer_result payload")
	}
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &rawFields); err != nil {
		return contracts.ConsumerResult{}, errors.New("invalid consumer_result payload")
	}
	for k, v := range rawFields {
		val := strings.TrimSpace(string(v))
		switch {
		case strings.EqualFold(k, "artifacts"):
			if !strings.HasPrefix(val, "[") {
				return contracts.ConsumerResult{}, errors.New("invalid consumer_result artifact")
			}
		case strings.EqualFold(k, "error"):
			if val != "null" && !strings.HasPrefix(val, `"`) {
				return contracts.ConsumerResult{}, errors.New("invalid consumer_result payload")
			}
		case strings.EqualFold(k, "action_id"),
			strings.EqualFold(k, "task_id"),
			strings.EqualFold(k, "status"),
			strings.EqualFold(k, "external_run_id"),
			strings.EqualFold(k, "worker_id"),
			strings.EqualFold(k, "failed_step"),
			strings.EqualFold(k, "summary"):
			if !strings.HasPrefix(val, `"`) {
				return contracts.ConsumerResult{}, errors.New("invalid consumer_result payload")
			}
		}
	}
	var res contracts.ConsumerResult
	if err := json.Unmarshal(payload, &res); err != nil {
		return res, errors.New("invalid consumer_result payload")
	}
	if strings.TrimSpace(res.ActionID) == "" || strings.TrimSpace(res.TaskID) == "" {
		return res, errors.New("consumer_result requires action_id and task_id")
	}
	for _, art := range res.Artifacts {
		if strings.TrimSpace(art.Path) == "" || !isHexSHA256(art.SHA256) {
			return res, errors.New("invalid consumer_result artifact")
		}
	}
	switch res.Status {
	case "succeeded", "failed", "deferred", "cancelled":
		return res, nil
	default:
		return res, errors.New("unsupported consumer_result status")
	}
}

func decodeNodeReady(payload json.RawMessage) (NodeReadyPayload, error) {
	trimmed := strings.TrimSpace(string(payload))
	if !strings.HasPrefix(trimmed, "{") {
		return NodeReadyPayload{}, errors.New("invalid node.ready payload")
	}
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &rawFields); err != nil {
		return NodeReadyPayload{}, errors.New("invalid node.ready payload")
	}
	var ready NodeReadyPayload
	if err := json.Unmarshal(payload, &ready); err != nil {
		return ready, errors.New("invalid node.ready payload")
	}
	if strings.TrimSpace(ready.NodeID) == "" {
		return ready, errors.New("node.ready requires node_id")
	}
	hasGuardState := false
	for k, v := range rawFields {
		if !strings.EqualFold(k, "guard_state") {
			continue
		}
		hasGuardState = true
		if strings.TrimSpace(string(v)) == "null" {
			return ready, errors.New("unsupported node.ready guard_state")
		}
		var gs string
		if err := json.Unmarshal(v, &gs); err != nil || strings.TrimSpace(gs) != "ready" {
			return ready, errors.New("unsupported node.ready guard_state")
		}
		ready.GuardState = "ready"
	}
	if !hasGuardState {
		ready.GuardState = ""
	}
	return ready, nil
}

func (e *Engine) discardControlSignal(ctx context.Context, sig contracts.Signal, reason string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	e.logger.Error(
		"invalid control signal",
		"source", sig.Source,
		"event_id_hash", deterministicID("sig", sig.Source, sig.EventID),
		"kind", sig.Kind,
		"reason", reason,
	)
	return e.store.CommitDecision(ctx, DecisionCommit{
		SignalSource:  sig.Source,
		SignalEventID: sig.EventID,
		CommittedAt:   e.nowFn(),
	})
}

func (e *Engine) handleConsumerResult(ctx context.Context, sig contracts.Signal) (bool, error) {
	res, err := decodeConsumerResult(sig.Payload)
	if err != nil {
		return e.discardControlSignal(ctx, sig, err.Error())
	}
	if res.TaskID == "" {
		return e.store.CommitDecision(ctx, DecisionCommit{
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			CommittedAt:   e.nowFn(),
		})
	}

	task, err := e.store.GetTask(ctx, res.TaskID)
	if errors.Is(err, ErrNotFound) {
		return e.store.CommitDecision(ctx, DecisionCommit{
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			CommittedAt:   e.nowFn(),
		})
	}
	if err != nil {
		return false, err
	}

	now := e.nowFn()
	// Terminal tasks ignore late results, and a repeated deferral is idempotent.
	if isTerminalStatus(task.Status) || (res.Status == "deferred" && task.Status == contracts.TaskWaitingWorker) {
		return e.store.CommitDecision(ctx, DecisionCommit{
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			CommittedAt:   now,
		})
	}

	var additional []TaskCommitUpdate
	var (
		events  []contracts.TaskEvent
		actions []contracts.OutboxAction
		cur     = task.Status
	)

	addStep := func(to contracts.TaskStatus, rationale string) bool {
		if !contracts.ValidTaskTransition(cur, to) {
			return false
		}
		events = append(events, contracts.TaskEvent{
			ID:            deterministicID("evt", sig.Source, sig.EventID, task.ID, fmt.Sprintf("%d", len(events))),
			TaskID:        task.ID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    cur,
			ToStatus:      to,
			Rationale:     rationale,
			CreatedAt:     now,
		})
		cur = to
		return true
	}

	switch res.Status {
	case "deferred":
		rationale := "consumer deferred; waiting for worker readiness"
		if res.Summary != "" {
			rationale = fmt.Sprintf("consumer deferred (%s)", res.Summary)
		}
		if !addStep(contracts.TaskWaitingWorker, rationale) {
			return e.discardControlSignal(ctx, sig, "invalid task transition")
		}
		task.Status = cur
		task.Summary = mergeSummary(task.Summary, rationale)
		events[0].ID = deterministicID("deferred", res.ActionID)

	case "succeeded", "failed", "cancelled":
		report := formatConsumerSuccess(res)
		if res.Error != "" {
			report = mergeSummary(report, res.Error)
		}
		task.Summary = mergeSummary(task.Summary, report)
		target := contracts.TaskCompleted
		if res.Status == "failed" {
			target = contracts.TaskFailed
		}
		if res.Status == "cancelled" {
			target = contracts.TaskCancelled
		}
		// Include the action identity in the audit trail even when transport
		// acknowledgement precedes processing of several result signals.
		record := taskStep(sig, task, cur, "consumer "+res.Status+": "+report, 0, now)
		record.ID = deterministicID("result", res.ActionID)
		history, err := e.store.ListTaskEvents(ctx, task.ID)
		if err != nil {
			return false, err
		}
		for _, ev := range history {
			if ev.ID == record.ID {
				return e.store.CommitDecision(ctx, DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, CommittedAt: now})
			}
		}
		events = append(events, record)
		wait, failed, err := e.joinStatus(ctx, task.ID, res.ActionID, nil)
		if err != nil {
			return false, err
		}
		if !wait {
			if failed {
				target = contracts.TaskFailed
			}
			if target == contracts.TaskCompleted && cur != contracts.TaskActive && !addStep(contracts.TaskActive, "consumer succeeded: "+report) {
				return e.discardControlSignal(ctx, sig, "invalid task transition")
			}
			if !addStep(target, "all consumer work completed") {
				return e.discardControlSignal(ctx, sig, "invalid task transition")
			}
			task.Status = cur
		}
		if !wait && task.ParentTaskID != "" {
			parent, err := e.store.GetTask(ctx, task.ParentTaskID)
			if err != nil {
				return false, err
			}
			if !isTerminalStatus(parent.Status) {
				childReport := fmt.Sprintf("child=%s status=%s worker=%s run=%s artifacts=%d %s", task.ID, task.Status, res.WorkerID, res.ExternalRunID, len(res.Artifacts), task.Summary)
				parent.Summary = mergeSummary(parent.Summary, childReport)
				events = append(events, taskStep(sig, parent, parent.Status, childReport, 0, now))
				wait, failed, err = e.joinStatus(ctx, parent.ID, "", task)
				if err != nil {
					return false, err
				}
				if !wait {
					target = contracts.TaskCompleted
					if failed {
						target = contracts.TaskFailed
					}
					stepIdx := 1
					if parent.Status != contracts.TaskActive {
						events = append(events, taskStep(sig, parent, contracts.TaskActive, "all children reported", stepIdx, now))
						stepIdx++
					}
					events = append(events, taskStep(sig, parent, target, "all consumer work completed", stepIdx, now))
				}
				additional = append(additional, TaskCommitUpdate{Task: parent})
				if !wait && parent.OriginChannel != nil && parent.OriginChannel.Channel != "" {
					reply, err := buildReplyAction(sig.Source, sig.EventID, parent.ID, 0, parent.OriginChannel, parent.Summary, "normal", now)
					if err != nil {
						return false, err
					}
					actions = append(actions, reply)
				}
			}
		} else if !wait && task.OriginChannel != nil && task.OriginChannel.Channel != "" {
			reply, err := buildReplyAction(sig.Source, sig.EventID, task.ID, 0, task.OriginChannel, task.Summary, "normal", now)
			if err != nil {
				return false, err
			}
			actions = append(actions, reply)
		}
	}

	task.UpdatedAt = now
	return e.store.CommitDecision(ctx, DecisionCommit{
		SignalSource:    sig.Source,
		SignalEventID:   sig.EventID,
		Task:            task,
		AdditionalTasks: additional,
		Events:          events,
		OutboxActions:   actions,
		CommittedAt:     now,
	})
}

func (e *Engine) handleNodeReady(ctx context.Context, sig contracts.Signal) (bool, error) {
	payload, err := decodeNodeReady(sig.Payload)
	if err != nil {
		return e.discardControlSignal(ctx, sig, err.Error())
	}

	waiting, err := e.store.ListTasks(ctx, TaskFilter{Status: contracts.TaskWaitingWorker})
	if err != nil {
		return false, err
	}

	now := e.nowFn()
	commit := DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, CommittedAt: now}
	for i := len(waiting) - 1; i >= 0; i-- {
		cand := waiting[i]
		outboxList, err := e.store.ListOutboxByTask(ctx, cand.ID)
		if err != nil {
			return false, err
		}
		intent, ok, err := findLatestConsumerIntent(outboxList, payload.NodeID)
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		matchedTask := &cand
		retryIntent := &intent
		newActionID := deterministicID("act", sig.Source, sig.EventID, matchedTask.ID, retryIntent.Consumer)
		retryIntent.ActionID = newActionID
		intentBytes, err := json.Marshal(retryIntent)
		if err != nil {
			return false, fmt.Errorf("marshal retry work intent: %w", err)
		}

		rationale := fmt.Sprintf("worker %q became ready; re-dispatching %s", payload.NodeID, retryIntent.Consumer)
		ev := contracts.TaskEvent{
			ID:            deterministicID("evt", sig.Source, sig.EventID, matchedTask.ID, "0"),
			TaskID:        matchedTask.ID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    matchedTask.Status,
			ToStatus:      contracts.TaskWaitingConsumer,
			Rationale:     rationale,
			CreatedAt:     now,
		}

		matchedTask.Status = contracts.TaskWaitingConsumer
		matchedTask.Summary = mergeSummary(matchedTask.Summary, rationale)
		matchedTask.UpdatedAt = now

		action := contracts.OutboxAction{
			ActionID:  newActionID,
			TaskID:    matchedTask.ID,
			Consumer:  retryIntent.Consumer,
			Operation: retryIntent.Operation,
			Payload:   intentBytes,
			Status:    contracts.OutboxPending,
			CreatedAt: now,
		}

		if commit.Task == nil {
			commit.Task = matchedTask
		} else {
			commit.AdditionalTasks = append(commit.AdditionalTasks, TaskCommitUpdate{Task: matchedTask})
		}
		commit.Events = append(commit.Events, ev)
		commit.OutboxActions = append(commit.OutboxActions, action)
	}
	return e.store.CommitDecision(ctx, commit)
}

func (e *Engine) handleTriageSignal(ctx context.Context, sig contracts.Signal) (bool, error) {
	if e.model == nil {
		return false, errors.New("model client is not configured")
	}

	activeTasks, err := e.store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true, Limit: 50})
	if err != nil {
		return false, fmt.Errorf("load active tasks: %w", err)
	}
	activeTasks = FilterTasksForDomain(ctx, e.store, activeTasks)
	memoryDisabled := e.isMemoryDisabled()
	var notes []string
	if !memoryDisabled && e.contextNotes != nil {
		notes, err = e.contextNotes(ctx, sig)
		if err != nil {
			return false, fmt.Errorf("load context notes: %w", err)
		}
	}
	var turnWM *WorkingMemory
	if !memoryDisabled {
		turnWM = e.workingMemory
	}
	decision, err := triageWithWorkingMemory(ctx, e.model, turnWM, TriageRequest{
		Signal:      sig,
		ActiveTasks: activeTasks, ContextNotes: notes,
	})
	if err != nil {
		return false, fmt.Errorf("triage model call: %w", err)
	}
	if !decision.Decision.Valid() || decision.Decision == DecisionToolCall {
		return false, fmt.Errorf("invalid triage decision %q", decision.Decision)
	}

	commitTriage := func(commit DecisionCommit) (bool, error) {
		committed, err := e.store.CommitDecision(ctx, commit)
		if err == nil && committed && !memoryDisabled && turnWM != nil && len(decision.WorkingMemoryOps) != 0 {
			_ = turnWM.apply(sig, decision.WorkingMemoryOps)
		}
		return committed, err
	}

	now := e.nowFn()
	if decision.Decision == DecisionIgnore {
		return commitTriage(DecisionCommit{
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			CommittedAt:   now,
		})
	}

	var (
		task      *contracts.Task
		isNewTask bool
		cur       contracts.TaskStatus
	)

	if decision.TaskID != "" {
		existing, err := e.store.GetTask(ctx, decision.TaskID)
		if err != nil {
			return false, fmt.Errorf("load referenced task %q: %w", decision.TaskID, err)
		}
		task = existing
		cur = existing.Status
		if decision.TaskTitle != "" {
			task.Title = decision.TaskTitle
		}
		if decision.TaskSummary != "" {
			task.Summary = mergeSummary(task.Summary, decision.TaskSummary)
		}
		if task.OriginChannel == nil && sig.ReplyTarget != nil {
			task.OriginChannel = cloneReplyTarget(sig.ReplyTarget)
		}
	} else {
		isNewTask = true
		cur = contracts.TaskNew
		title := decision.TaskTitle
		if title == "" {
			title = fmt.Sprintf("Signal from %s", sig.Source)
		}
		task = &contracts.Task{
			ID:            deterministicID("task", sig.Source, sig.EventID),
			Title:         title,
			Status:        contracts.TaskNew,
			OriginChannel: cloneReplyTarget(sig.ReplyTarget),
			Summary:       decision.TaskSummary,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
	}

	var (
		events  []contracts.TaskEvent
		actions []contracts.OutboxAction
	)

	addStep := func(to contracts.TaskStatus, rationale string) error {
		if !contracts.ValidTaskTransition(cur, to) {
			return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, cur, to)
		}
		events = append(events, contracts.TaskEvent{
			ID:            deterministicID("evt", sig.Source, sig.EventID, task.ID, fmt.Sprintf("%d", len(events))),
			TaskID:        task.ID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    cur,
			ToStatus:      to,
			Rationale:     rationale,
			CreatedAt:     now,
		})
		cur = to
		return nil
	}

	rationale := decision.Rationale
	if rationale == "" {
		rationale = string(decision.Decision)
	}

	// Ensure task enters active state before branching.
	if cur != contracts.TaskActive {
		if err := addStep(contracts.TaskActive, "activated by signal: "+rationale); err != nil {
			return false, err
		}
	}

	var additional []TaskCommitUpdate
	replyTarget := task.OriginChannel
	// A direct response to an attachment follows its incoming channel.
	// Background completions continue to use the task origin.
	if sig.ReplyTarget != nil && sig.ReplyTarget.Channel != "" && (replyTarget == nil || sig.ReplyTarget.Channel != replyTarget.Channel) {
		replyTarget = sig.ReplyTarget
	}

	switch decision.Decision {
	case DecisionClarify:
		if err := addStep(contracts.TaskWaitingUser, rationale); err != nil {
			return false, err
		}
		if replyTarget != nil && replyTarget.Channel != "" && decision.ReplyText != "" {
			act, err := buildReplyAction(
				sig.Source, sig.EventID, task.ID, len(actions),
				replyTarget, decision.ReplyText, decision.Urgency, now,
			)
			if err != nil {
				return false, err
			}
			actions = append(actions, act)
		}

	case DecisionFastReply:
		complete := true
		if decision.CompleteTask != nil {
			complete = *decision.CompleteTask
		}
		if complete {
			if err := addStep(contracts.TaskCompleted, rationale); err != nil {
				return false, err
			}
		}
		if replyTarget != nil && replyTarget.Channel != "" && decision.ReplyText != "" {
			act, err := buildReplyAction(
				sig.Source, sig.EventID, task.ID, len(actions),
				replyTarget, decision.ReplyText, decision.Urgency, now,
			)
			if err != nil {
				return false, err
			}
			actions = append(actions, act)
		}

	case DecisionDelegate:
		specs := decision.Delegates
		if decision.Delegate != nil {
			specs = append([]DelegateSpec{*decision.Delegate}, specs...)
		}
		if len(specs) == 0 {
			return false, errors.New("delegate decision requires delegate.consumer")
		}
		if err := addStep(contracts.TaskWaitingConsumer, rationale); err != nil {
			return false, err
		}

		for idx, spec := range specs {
			if spec.Consumer == "" {
				return false, errors.New("delegate decision requires delegate.consumer")
			}
			parts := []string{sig.Source, sig.EventID, task.ID, spec.Consumer}
			if len(specs) > 1 {
				parts = append(parts, fmt.Sprint(idx))
			}
			actionID := deterministicID("act", parts...)
			targetID := task.ID
			if spec.ChildTitle != "" {
				targetID = task.ID + childIDSeparator + deterministicID("task", sig.Source, sig.EventID, fmt.Sprint(idx))
				child := &contracts.Task{ID: targetID, ParentTaskID: task.ID, Title: spec.ChildTitle, Status: contracts.TaskNew, CreatedAt: now, UpdatedAt: now}
				events = append(events, taskStep(sig, child, contracts.TaskActive, rationale, 0, now), taskStep(sig, child, contracts.TaskWaitingConsumer, rationale, 1, now))
				additional = append(additional, TaskCommitUpdate{child, true})
			} else if len(specs) > 1 {
				events = append(events, contracts.TaskEvent{ID: deterministicID("await", actionID), TaskID: task.ID, SignalSource: sig.Source, SignalEventID: sig.EventID, FromStatus: cur, ToStatus: cur, Rationale: "await consumer result", CreatedAt: now})
			}
			operation := spec.Operation
			if operation == "" {
				operation = "execute"
			}
			constraints := spec.Constraints
			if constraints.DataPolicy == "" {
				constraints.DataPolicy = "local_only"
			}
			input := spec.Input
			if len(input) == 0 {
				input = json.RawMessage(`{}`)
			}

			intent := contracts.WorkIntent{
				SchemaVersion:  "1",
				ActionID:       actionID,
				TaskID:         targetID,
				Consumer:       spec.Consumer,
				Operation:      operation,
				Constraints:    constraints,
				Input:          input,
				ExpectedOutput: spec.ExpectedOutput,
			}
			payload, err := json.Marshal(intent)
			if err != nil {
				return false, fmt.Errorf("marshal work intent: %w", err)
			}
			actions = append(actions, contracts.OutboxAction{
				ActionID:  actionID,
				TaskID:    targetID,
				Consumer:  spec.Consumer,
				Operation: operation,
				Payload:   payload,
				Status:    contracts.OutboxPending,
				CreatedAt: now,
			})
		}
	}

	task.Status = cur
	task.UpdatedAt = now

	return commitTriage(DecisionCommit{
		SignalSource:  sig.Source,
		SignalEventID: sig.EventID,
		Task:          task,
		IsNewTask:     isNewTask, AdditionalTasks: additional,
		Events:        events,
		OutboxActions: actions,
		CommittedAt:   now,
	})
}

func (e *Engine) joinStatus(ctx context.Context, taskID, currentAction string, child *contracts.Task) (waiting, failed bool, err error) {
	tasks, err := e.store.ListTasks(ctx, TaskFilter{ParentTaskID: taskID})
	if err != nil {
		return false, false, err
	}
	for _, t := range tasks {
		if child != nil && t.ID == child.ID {
			t = *child
		}
		waiting = waiting || !isTerminalStatus(t.Status)
		failed = failed || t.Status == contracts.TaskFailed || t.Status == contracts.TaskCancelled
	}
	actions, err := e.store.ListOutboxByTask(ctx, taskID)
	if err != nil {
		return false, false, err
	}
	events, err := e.store.ListTaskEvents(ctx, taskID)
	if err != nil {
		return false, false, err
	}
	byID := make(map[string]contracts.TaskEvent, len(events))
	for _, ev := range events {
		byID[ev.ID] = ev
	}
	for _, a := range actions {
		if a.ActionID == currentAction || strings.HasPrefix(a.Consumer, "reply.") {
			continue
		}
		if ev, ok := byID[deterministicID("result", a.ActionID)]; ok {
			failed = failed || strings.HasPrefix(ev.Rationale, "consumer failed:") || strings.HasPrefix(ev.Rationale, "consumer cancelled:")
			continue
		}
		if _, ok := byID[deterministicID("deferred", a.ActionID)]; ok {
			continue
		}
		_, await := byID[deterministicID("await", a.ActionID)]
		waiting = waiting || a.Status == contracts.OutboxPending || await
	}
	return waiting, failed, nil
}

func findLatestConsumerIntent(actions []contracts.OutboxAction, nodeID string) (contracts.WorkIntent, bool, error) {
	for i := len(actions) - 1; i >= 0; i-- {
		act := actions[i]
		if strings.HasPrefix(act.Consumer, "reply.") {
			continue
		}
		trimmed := strings.TrimSpace(string(act.Payload))
		if !strings.HasPrefix(trimmed, "{") {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		var intent contracts.WorkIntent
		if err := json.Unmarshal(act.Payload, &intent); err != nil || reflect.ValueOf(intent).IsZero() {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		trimmedInput := strings.TrimSpace(string(intent.Input))
		if !strings.HasPrefix(trimmedInput, "{") {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		var inputObj map[string]json.RawMessage
		if err := json.Unmarshal(intent.Input, &inputObj); err != nil || inputObj == nil {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		if intent.Consumer == "" {
			intent.Consumer = act.Consumer
		}
		if intent.Operation == "" {
			intent.Operation = act.Operation
		}
		if intent.TaskID == "" {
			intent.TaskID = act.TaskID
		}
		if intent.SchemaVersion == "" {
			intent.SchemaVersion = "1"
		}
		if strings.TrimSpace(intent.Consumer) == "" ||
			strings.TrimSpace(intent.Operation) == "" ||
			strings.TrimSpace(intent.TaskID) == "" {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		if (act.TaskID != "" && intent.TaskID != act.TaskID) ||
			(act.Consumer != "" && intent.Consumer != act.Consumer) ||
			(act.Operation != "" && intent.Operation != act.Operation) {
			return contracts.WorkIntent{}, false, errors.New("corrupt outbox work intent payload")
		}
		if nodeID != "" && len(intent.Constraints.WorkerSelector) > 0 {
			if targetNode, ok := intent.Constraints.WorkerSelector["node"]; ok && targetNode != "" && targetNode != nodeID {
				return contracts.WorkIntent{}, false, nil
			}
		}
		return intent, true, nil
	}
	return contracts.WorkIntent{}, false, nil
}

func buildReplyAction(
	sigSource, sigEventID, taskID string,
	idx int,
	target *contracts.ReplyTarget,
	text, urgency string,
	now time.Time,
) (contracts.OutboxAction, error) {
	consumer := "reply." + target.Channel
	actionID := deterministicID("act", sigSource, sigEventID, taskID, consumer, fmt.Sprintf("%d", idx))
	if urgency == "" {
		urgency = "normal"
	}
	inputBytes, err := json.Marshal(ReplyPayload{
		Channel: target.Channel,
		Address: target.Address,
		Text:    text,
		Urgency: urgency,
	})
	if err != nil {
		return contracts.OutboxAction{}, fmt.Errorf("marshal reply payload: %w", err)
	}
	intent := contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      consumer,
		Operation:     "send_reply",
		Constraints:   contracts.ConsumerConstraints{DataPolicy: "local_only"},
		Input:         inputBytes,
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		return contracts.OutboxAction{}, fmt.Errorf("marshal reply work intent: %w", err)
	}
	return contracts.OutboxAction{
		ActionID:  actionID,
		TaskID:    taskID,
		Consumer:  consumer,
		Operation: "send_reply",
		Payload:   payload,
		Status:    contracts.OutboxPending,
		CreatedAt: now,
	}, nil
}

func formatConsumerSuccess(res contracts.ConsumerResult) string {
	parts := make([]string, 0, 3)
	if res.Summary != "" {
		parts = append(parts, res.Summary)
	} else {
		parts = append(parts, "Work completed")
	}
	if res.ExternalRunID != "" {
		parts = append(parts, "run="+res.ExternalRunID)
	}
	if len(res.Artifacts) > 0 {
		parts = append(parts, fmt.Sprintf("artifacts=%d", len(res.Artifacts)))
	}
	return strings.Join(parts, " | ")
}

func mergeSummary(existing, addition string) string {
	addition = strings.TrimSpace(addition)
	if addition == "" {
		return existing
	}
	existing = strings.TrimSpace(existing)
	if existing == "" {
		return addition
	}
	return existing + "; " + addition
}

func isTerminalStatus(s contracts.TaskStatus) bool {
	return s == contracts.TaskCompleted || s == contracts.TaskFailed || s == contracts.TaskCancelled
}

// Keep child IDs usable as URL path segments and recoverable under schema 001.
const childIDSeparator = ".child."

func taskStep(sig contracts.Signal, task *contracts.Task, to contracts.TaskStatus, reason string, index int, now time.Time) contracts.TaskEvent {
	ev := contracts.TaskEvent{ID: deterministicID("evt", sig.Source, sig.EventID, task.ID, fmt.Sprint(index)), TaskID: task.ID, SignalSource: sig.Source, SignalEventID: sig.EventID, FromStatus: task.Status, ToStatus: to, Rationale: reason, CreatedAt: now}
	task.Status = to
	return ev
}

// DeterministicEventID returns the stable prefixed event ID used by the engine for action records.
func DeterministicEventID(prefix string, parts ...string) string {
	return deterministicID(prefix, parts...)
}

func deterministicID(prefix string, parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	sum := hex.EncodeToString(h.Sum(nil))
	return prefix + "-" + sum[:16]
}
