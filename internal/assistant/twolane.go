package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// TriageOutcome is returned by the Lane 1 Receptionist for an interactive user signal.
// Every user-facing reply/ACK is persisted directly into outbox_actions inside the same
// transaction as the signal completion, and optional heavy work is atomically enqueued
// onto Lane 2 so Lane 1 frees its slot immediately.
type TriageOutcome struct {
	Task         *contracts.Task
	IsNewTask    bool
	Events       []contracts.TaskEvent
	Reply        *ReplyPayload
	ExtraOutbox  []contracts.OutboxAction
	Offload      *contracts.Signal // Optional Lane 2 backend job enqueued atomically
	CancelTaskID string            // Optional active task to cooperatively mark cancel_requested_at
	FollowUpKind string            // independent | clarification | refinement | cancel

	afterCommit func() // Optional volatile effects gated by the signal commit.
}

// ReceptionistFunc handles a single Lane 1 interactive user signal under a short deadline.
type ReceptionistFunc func(ctx context.Context, stored StoredSignal) (TriageOutcome, error)

// ClassificationResult picks the specialist backend pool for a Lane 2 signal.
type ClassificationResult struct {
	Pool      string
	Reason    string
	UsedModel bool
}

// BackendClassifier decides which specialist worker pool handles a Lane 2 job.
type BackendClassifier interface {
	Classify(ctx context.Context, stored StoredSignal) (ClassificationResult, error)
}

// BackendOutcome is returned by a specialist worker pool handler in Lane 2.
type BackendOutcome struct {
	Task            *contracts.Task
	IsNewTask       bool
	AdditionalTasks []TaskCommitUpdate
	Events          []contracts.TaskEvent
	Outbox          []contracts.OutboxAction
	FollowUp        *contracts.Signal
	AfterCommit     func() // Optional volatile/telemetry side effects gated on signal commit.
}

// PoolHandler executes a classified Lane 2 job inside its specialist pool.
type PoolHandler func(ctx context.Context, stored StoredSignal, cls ClassificationResult) (BackendOutcome, error)

// RuleFirstClassifier implements Jev-style tiered classification:
// 1. Deterministic zero-cost rules run first (no LLM call for trivial/routine/approved ops).
// 2. Optional cheap fallback classifier runs only when deterministic rules do not match.
type RuleFirstClassifier struct {
	Fallback func(ctx context.Context, stored StoredSignal) (ClassificationResult, error)
}

// Classify routes a Lane 2 signal to deterministic, mechanical, coding_standard, or deep_planner.
func (c RuleFirstClassifier) Classify(ctx context.Context, stored StoredSignal) (ClassificationResult, error) {
	sig := stored.Signal
	kind := strings.ToLower(strings.TrimSpace(sig.Kind))

	var body struct {
		PoolHint string         `json:"pool_hint"`
		Action   string         `json:"action"`
		Approved bool           `json:"approved"`
		Text     string         `json:"text"`
		Metadata map[string]any `json:"metadata"`
	}
	_ = json.Unmarshal(sig.Payload, &body)

	// Explicit pool hint (e.g. from Lane 1 offload or trusted internal producer).
	switch strings.ToLower(strings.TrimSpace(body.PoolHint)) {
	case contracts.PoolDeterministic, contracts.PoolMechanical, contracts.PoolCodingStandard, contracts.PoolDeepPlanner:
		return ClassificationResult{Pool: strings.ToLower(strings.TrimSpace(body.PoolHint)), Reason: "explicit pool hint"}, nil
	}

	// Zero-cost deterministic pool: approved clean PR merges, label/close actions, routine health acks.
	action := strings.ToLower(strings.TrimSpace(body.Action))
	if body.Approved && (action == "merge_pr" || action == "close_issue" || action == "apply_label" || action == "post_comment" || action == "dispatch_github_issue" || action == "create_issue") {
		return ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "approved deterministic github action"}, nil
	}
	if sig.Source == "assistant:dispatch" || action == "manual_dispatch_issue" {
		return ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "owner manual issue dispatch"}, nil
	}
	if kind == "consumer_result" || kind == "node.ready" || strings.HasPrefix(kind, "dagu.health") {
		return ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "deterministic operational status event"}, nil
	}
	if strings.HasPrefix(kind, "cron.") {
		return ClassificationResult{Pool: contracts.PoolMechanical, Reason: "scheduled cron job"}, nil
	}

	// GitHub webhooks: merged PR -> deterministic zero-cost notification; actionable PR/issue -> coding_standard.
	if sig.Provider == "github" || strings.HasPrefix(kind, "github.") {
		metaEvent := strings.ToLower(fmt.Sprint(body.Metadata["github_event"]))
		metaAction := strings.ToLower(strings.TrimSpace(fmt.Sprint(body.Metadata["action"])))
		if metaEvent == "pull_request" && metaAction == "closed" {
			if merged, ok := body.Metadata["merged"].(bool); ok && merged {
				return ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "github pr merged notification"}, nil
			}
		}
		if metaEvent == "release" && metaAction == "published" {
			return ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "github release published"}, nil
		}
		if metaEvent == "pull_request" || metaEvent == "pull_request_review" || metaEvent == "check_suite" || metaEvent == "issues" {
			return ClassificationResult{Pool: contracts.PoolCodingStandard, Reason: "github code/issue event"}, nil
		}
		return ClassificationResult{Pool: contracts.PoolMechanical, Reason: "github lightweight event"}, nil
	}

	// Text heuristics before paying for a classifier model call.
	lower := strings.ToLower(body.Text)
	if containsAny(lower, "architecture", "design", "refactor", "multi-repo", "trade-off", "roadmap", "root cause") {
		return ClassificationResult{Pool: contracts.PoolDeepPlanner, Reason: "complex planning/architecture heuristic"}, nil
	}
	if containsAny(lower, "fix bug", "open pr", "review pr", "run tests", "implement", "patch", "compile", "build") {
		return ClassificationResult{Pool: contracts.PoolCodingStandard, Reason: "coding/testing heuristic"}, nil
	}
	if containsAny(lower, "summarize", "summary", "digest", "translate", "format", "status") {
		return ClassificationResult{Pool: contracts.PoolMechanical, Reason: "lightweight summary heuristic"}, nil
	}

	if c.Fallback != nil {
		return c.Fallback(ctx, stored)
	}
	return ClassificationResult{Pool: contracts.PoolMechanical, Reason: "default low-cost pool"}, nil
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(s, n) {
			return true
		}
	}
	return false
}

// TwoLaneConfig tunes worker concurrency, deadlines, and backoff for independent Lane 1 & Lane 2 execution.
type TwoLaneConfig struct {
	InteractiveWorkers int
	BackendWorkers     int
	InteractiveTimeout time.Duration
	BackendTimeout     time.Duration
	LeaseTTL           time.Duration
	PollInterval       time.Duration
	BaseRetryDelay     time.Duration
	PoolLimits         map[string]int
}

func (c *TwoLaneConfig) applyDefaults() {
	if c.InteractiveWorkers <= 0 {
		c.InteractiveWorkers = 2
	}
	if c.BackendWorkers <= 0 {
		c.BackendWorkers = 2
	}
	if c.InteractiveTimeout <= 0 {
		c.InteractiveTimeout = 15 * time.Second
	}
	if c.BackendTimeout <= 0 {
		c.BackendTimeout = 5 * time.Minute
	}
	if c.LeaseTTL <= 0 {
		maxRun := c.InteractiveTimeout
		if c.BackendTimeout > maxRun {
			maxRun = c.BackendTimeout
		}
		c.LeaseTTL = maxRun + 30*time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 50 * time.Millisecond
	}
	if c.BaseRetryDelay <= 0 {
		c.BaseRetryDelay = 2 * time.Second
	}
}

// TwoLaneOrchestrator executes Lane 1 (fast interactive user receptionist) and Lane 2
// (async backend classifier -> specialist agent/worker pool) on independent goroutine pools
// backed by the PostgreSQL/SQLite priority queue.
type TwoLaneOrchestrator struct {
	store        PriorityQueueStore
	cfg          TwoLaneConfig
	receptionist ReceptionistFunc
	classifier   BackendClassifier
	pools        map[string]PoolHandler
	poolSems     map[string]chan struct{}
	logger       *slog.Logger
	nowFn        func() time.Time
	claimCounter atomic.Uint64
}

// NewTwoLaneOrchestrator wires independent interactive and backend lanes onto store.
func NewTwoLaneOrchestrator(
	store PriorityQueueStore,
	cfg TwoLaneConfig,
	receptionist ReceptionistFunc,
	classifier BackendClassifier,
	pools map[string]PoolHandler,
	logger *slog.Logger,
) (*TwoLaneOrchestrator, error) {
	if store == nil {
		return nil, errors.New("priority queue store is required")
	}
	cfg.applyDefaults()
	if classifier == nil {
		classifier = RuleFirstClassifier{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	poolCopy := make(map[string]PoolHandler, len(pools))
	for k, v := range pools {
		poolCopy[k] = v
	}
	sems := make(map[string]chan struct{}, len(cfg.PoolLimits))
	for pool, limit := range cfg.PoolLimits {
		if limit > 0 {
			sems[pool] = make(chan struct{}, limit)
		}
	}
	return &TwoLaneOrchestrator{
		store:        store,
		cfg:          cfg,
		receptionist: receptionist,
		classifier:   classifier,
		pools:        poolCopy,
		poolSems:     sems,
		logger:       logger,
		nowFn:        func() time.Time { return time.Now().UTC() },
	}, nil
}

// SetClock overrides the clock used for lease claims and timestamps.
func (o *TwoLaneOrchestrator) SetClock(fn func() time.Time) {
	if fn != nil {
		o.nowFn = fn
	}
}

// Run starts both Lane 1 and Lane 2 worker pools concurrently until ctx is cancelled.
func (o *TwoLaneOrchestrator) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < o.cfg.InteractiveWorkers; i++ {
		workerID := fmt.Sprintf("lane1-interactive-%d", i+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.runLaneLoop(ctx, contracts.LaneInteractive, workerID)
		}()
	}
	for i := 0; i < o.cfg.BackendWorkers; i++ {
		workerID := fmt.Sprintf("lane2-backend-%d", i+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.runLaneLoop(ctx, contracts.LaneBackend, workerID)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (o *TwoLaneOrchestrator) runLaneLoop(ctx context.Context, lane, workerID string) {
	ticker := time.NewTicker(o.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		claimed, err := o.StepLane(ctx, lane, workerID)
		if err != nil && ctx.Err() == nil {
			o.logger.Error("two-lane worker step failed", "lane", lane, "worker", workerID, "error", err.Error())
		}
		if claimed {
			// Immediately try the next ready signal before sleeping.
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// StepLane claims and processes at most one ready signal for lane.
// Returns claimed=true if a signal was claimed (whether it committed or scheduled a retry).
func (o *TwoLaneOrchestrator) StepLane(ctx context.Context, lane, workerID string) (bool, error) {
	now := o.nowFn()
	leaseToken := fmt.Sprintf("%s#%d", workerID, o.claimCounter.Add(1))
	stored, err := o.store.ClaimNextSignal(ctx, lane, leaseToken, o.cfg.LeaseTTL, now)
	if err != nil {
		return false, err
	}
	if stored == nil {
		return false, nil
	}

	if lane == contracts.LaneInteractive {
		return true, o.executeInteractive(ctx, leaseToken, *stored)
	}
	return true, o.executeBackend(ctx, leaseToken, *stored)
}

func (o *TwoLaneOrchestrator) executeInteractive(ctx context.Context, workerID string, stored StoredSignal) error {
	if o.receptionist == nil {
		return o.releaseWithBackoff(ctx, stored, workerID, errors.New("interactive receptionist is not configured"))
	}
	timeout := o.cfg.InteractiveTimeout
	if o.cfg.LeaseTTL > 0 && timeout > o.cfg.LeaseTTL {
		timeout = o.cfg.LeaseTTL
	}
	stepCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	outcome, err := o.receptionist(stepCtx, stored)
	if err != nil {
		return o.releaseWithBackoff(ctx, stored, workerID, err)
	}

	now := o.nowFn()
	if outcome.CancelTaskID != "" {
		if cerr := o.store.RequestTaskCancel(ctx, outcome.CancelTaskID, now); cerr != nil && !errors.Is(cerr, ErrNotFound) {
			return o.releaseWithBackoff(ctx, stored, workerID, cerr)
		}
	}

	task := outcome.Task
	isNew := outcome.IsNewTask
	events := outcome.Events
	outbox := append([]contracts.OutboxAction(nil), outcome.ExtraOutbox...)

	// Ensure every Lane 1 reply has a valid owning task and lands durably in outbox_actions.
	if outcome.Reply != nil {
		if task == nil {
			taskID := deterministicID("task", stored.Signal.Source, stored.Signal.EventID)
			task = &contracts.Task{
				ID:             taskID,
				Title:          "Interactive reply",
				Status:         contracts.TaskCompleted,
				OriginChannel:  cloneReplyTarget(stored.Signal.ReplyTarget),
				Summary:        outcome.Reply.Text,
				ConversationID: stored.Signal.ConversationID,
				Revision:       1,
				CreatedAt:      now,
				UpdatedAt:      now,
			}
			isNew = true
			events = []contracts.TaskEvent{
				{
					ID:            deterministicID("ev", taskID, "active"),
					TaskID:        taskID,
					SignalSource:  stored.Signal.Source,
					SignalEventID: stored.Signal.EventID,
					FromStatus:    contracts.TaskNew,
					ToStatus:      contracts.TaskActive,
					Rationale:     "lane1 interactive triage started",
					CreatedAt:     now,
				},
				{
					ID:            deterministicID("ev", taskID, "completed"),
					TaskID:        taskID,
					SignalSource:  stored.Signal.Source,
					SignalEventID: stored.Signal.EventID,
					FromStatus:    contracts.TaskActive,
					ToStatus:      contracts.TaskCompleted,
					Rationale:     "lane1 interactive reply emitted to outbox",
					CreatedAt:     now,
				},
			}
		}
		replyAction, err := buildReplyOutboxAction(task.ID, stored.Signal, *outcome.Reply, now)
		if err != nil {
			return o.releaseWithBackoff(ctx, stored, workerID, err)
		}
		outbox = append(outbox, replyAction)
	}

	if outcome.Offload != nil {
		outcome.Offload.Lane = contracts.LaneBackend
		if outcome.Offload.Priority == nil {
			p := contracts.PriorityEvent
			outcome.Offload.Priority = &p
		}
	}

	commit := DecisionCommit{
		consumeStaleIssueReview: true,
		SignalSource:            stored.Signal.Source,
		SignalEventID:           stored.Signal.EventID,
		Task:                    task,
		IsNewTask:               isNew,
		Events:                  events,
		OutboxActions:           outbox,
		CommittedAt:             now,
	}
	committed, err := o.store.CompleteLeasedSignal(ctx, stored.Seq, workerID, commit, outcome.Offload)
	// Completion is idempotent by signal identity. Only the winning lease
	// may apply its volatile effects.
	if err == nil && committed && outcome.afterCommit != nil {
		outcome.afterCommit()
	}
	return err
}

func (o *TwoLaneOrchestrator) executeBackend(ctx context.Context, workerID string, stored StoredSignal) error {
	timeout := o.cfg.BackendTimeout
	if o.cfg.LeaseTTL > 0 && timeout > o.cfg.LeaseTTL {
		timeout = o.cfg.LeaseTTL
	}
	stepCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cls, err := o.classifier.Classify(stepCtx, stored)
	if err != nil {
		return o.releaseWithBackoff(ctx, stored, workerID, fmt.Errorf("classify backend signal: %w", err))
	}
	handler, ok := o.pools[cls.Pool]
	if !ok {
		return o.releaseWithBackoff(ctx, stored, workerID, fmt.Errorf("no specialist handler registered for pool %q", cls.Pool))
	}

	if sem, bounded := o.poolSems[cls.Pool]; bounded {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-stepCtx.Done():
			return o.releaseWithBackoff(ctx, stored, workerID, stepCtx.Err())
		}
	}

	outcome, err := handler(stepCtx, stored, cls)
	if err != nil {
		return o.releaseWithBackoff(ctx, stored, workerID, err)
	}
	if outcome.Task != nil && outcome.Task.Pool == "" {
		outcome.Task.Pool = cls.Pool
	}
	commit := DecisionCommit{
		SignalSource:    stored.Signal.Source,
		SignalEventID:   stored.Signal.EventID,
		Task:            outcome.Task,
		IsNewTask:       outcome.IsNewTask,
		AdditionalTasks: outcome.AdditionalTasks,
		Events:          outcome.Events,
		OutboxActions:   outcome.Outbox,
		CommittedAt:     o.nowFn(),
	}
	committed, err := o.store.CompleteLeasedSignal(ctx, stored.Seq, workerID, commit, outcome.FollowUp)
	if err == nil && committed && outcome.AfterCommit != nil {
		outcome.AfterCommit()
	}
	return err
}

func (o *TwoLaneOrchestrator) releaseWithBackoff(ctx context.Context, stored StoredSignal, workerID string, cause error) error {
	shift := stored.Attempts - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 6 {
		shift = 6
	}
	delay := o.cfg.BaseRetryDelay * (1 << shift)
	retryAt := o.nowFn().Add(delay)
	dead, relErr := o.store.ReleaseSignalRetry(ctx, stored.Seq, workerID, retryAt, cause.Error())
	if relErr != nil {
		return fmt.Errorf("release signal %d after error (%v): %w", stored.Seq, cause, relErr)
	}
	if dead {
		o.logger.Warn("signal moved to dead-letter queue", "seq", stored.Seq, "source", stored.Signal.Source, "event_id", stored.Signal.EventID, "error", cause.Error())
	}
	return cause
}

func replyActionID(taskID, channel, source, eventID string) string {
	return deterministicID("act", taskID, "reply", channel, source, eventID)
}

func buildReplyOutboxAction(taskID string, sig contracts.Signal, reply ReplyPayload, now time.Time) (contracts.OutboxAction, error) {
	channel := strings.TrimSpace(reply.Channel)
	if channel == "" && sig.ReplyTarget != nil {
		channel = strings.TrimSpace(sig.ReplyTarget.Channel)
	}
	if channel == "" {
		channel = strings.TrimSpace(sig.Provider)
	}
	if channel == "" {
		return contracts.OutboxAction{}, errors.New("reply channel is required")
	}
	reply.Channel = channel
	if strings.TrimSpace(reply.Address) == "" && sig.ReplyTarget != nil {
		reply.Address = strings.TrimSpace(sig.ReplyTarget.Address)
	}
	if strings.TrimSpace(reply.Urgency) == "" {
		reply.Urgency = "normal"
	}
	inputBytes, err := json.Marshal(reply)
	if err != nil {
		return contracts.OutboxAction{}, err
	}
	actionID := replyActionID(taskID, channel, sig.Source, sig.EventID)
	consumer := "reply." + channel
	intentBytes, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      consumer,
		Operation:     "send",
		Input:         inputBytes,
	})
	if err != nil {
		return contracts.OutboxAction{}, err
	}
	return contracts.OutboxAction{
		ActionID:  actionID,
		TaskID:    taskID,
		Consumer:  consumer,
		Operation: "send",
		Payload:   intentBytes,
		Status:    contracts.OutboxPending,
		CreatedAt: now,
	}, nil
}
