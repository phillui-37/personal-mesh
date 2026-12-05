package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

const (
	defaultBreakerFailureThreshold = 3
	defaultBreakerCooldown         = 5 * time.Minute
)

// CircuitBreakerConfig configures per-worker health and meltdown circuit-breaking.
type CircuitBreakerConfig struct {
	FailureThreshold int
	Cooldown         time.Duration
}

// WorkerHealthState summarizes a worker's live health and circuit-breaker state.
type WorkerHealthState struct {
	WorkerID            string     `json:"worker_id"`
	Health              string     `json:"health"` // healthy | degraded | unhealthy
	ConsecutiveFailures int        `json:"consecutive_failures"`
	CircuitOpen         bool       `json:"circuit_open"`
	Reason              string     `json:"reason,omitempty"`
	CooldownUntil       *time.Time `json:"cooldown_until,omitempty"`
}

type workerBreakerEntry struct {
	consecutiveFailures int
	execFailures        int
	openedAt            *time.Time
	cooldownUntil       *time.Time
	reason              string
}

// WorkerCircuitBreaker prevents dispatching work to failing, hung, or overheating workers.
type WorkerCircuitBreaker struct {
	mu               sync.RWMutex
	failureThreshold int
	cooldown         time.Duration
	entries          map[string]*workerBreakerEntry
}

// NewWorkerCircuitBreaker creates a thread-safe per-worker circuit breaker.
func NewWorkerCircuitBreaker(cfg CircuitBreakerConfig) *WorkerCircuitBreaker {
	threshold := cfg.FailureThreshold
	if threshold <= 0 {
		threshold = defaultBreakerFailureThreshold
	}
	cooldown := cfg.Cooldown
	if cooldown <= 0 {
		cooldown = defaultBreakerCooldown
	}
	return &WorkerCircuitBreaker{
		failureThreshold: threshold,
		cooldown:         cooldown,
		entries:          make(map[string]*workerBreakerEntry),
	}
}

func breakerKey(workerID string) string {
	return strings.ToLower(strings.TrimSpace(workerID))
}

// RecordSuccess resets consecutive failures and closes any open/half-open circuit for workerID.
func (b *WorkerCircuitBreaker) RecordSuccess(workerID string, _ time.Time) {
	if b == nil {
		return
	}
	key := breakerKey(workerID)
	if key == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.entries[key] = &workerBreakerEntry{}
}

// RecordFailure increments consecutive failures for workerID and opens the circuit once FailureThreshold is reached.
func (b *WorkerCircuitBreaker) RecordFailure(workerID, reason string, now time.Time) WorkerHealthState {
	if b == nil {
		return WorkerHealthState{WorkerID: workerID, Health: "healthy"}
	}
	key := breakerKey(workerID)
	if key == "" {
		return WorkerHealthState{Health: "healthy"}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok {
		e = &workerBreakerEntry{}
		b.entries[key] = e
	}
	e.consecutiveFailures++
	e.execFailures++
	if strings.TrimSpace(reason) != "" {
		e.reason = strings.TrimSpace(reason)
	}
	if e.consecutiveFailures >= b.failureThreshold {
		opened := now
		until := now.Add(b.cooldown)
		e.openedAt = &opened
		e.cooldownUntil = &until
	}
	return b.stateLocked(workerID, e, now)
}

// TripMeltdown immediately opens the circuit breaker for a worker experiencing thermal, load, or guard meltdown.
func (b *WorkerCircuitBreaker) TripMeltdown(workerID, reason string, now time.Time) WorkerHealthState {
	if b == nil {
		return WorkerHealthState{WorkerID: workerID, Health: "healthy"}
	}
	key := breakerKey(workerID)
	if key == "" {
		return WorkerHealthState{Health: "healthy"}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	if strings.TrimSpace(reason) == "" {
		reason = "meltdown guard tripped"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok {
		e = &workerBreakerEntry{}
		b.entries[key] = e
	}
	if e.consecutiveFailures < b.failureThreshold {
		e.consecutiveFailures = b.failureThreshold
	}
	if e.execFailures < b.failureThreshold {
		e.execFailures = b.failureThreshold
	}
	e.reason = strings.TrimSpace(reason)
	opened := now
	until := now.Add(b.cooldown)
	e.openedAt = &opened
	e.cooldownUntil = &until
	return b.stateLocked(workerID, e, now)
}

// RecordProbeFailure increments probe-caused failures for an unreachable health probe.
func (b *WorkerCircuitBreaker) RecordProbeFailure(workerID, reason string, now time.Time) WorkerHealthState {
	if b == nil {
		return WorkerHealthState{WorkerID: workerID, Health: "healthy"}
	}
	key := breakerKey(workerID)
	if key == "" {
		return WorkerHealthState{Health: "healthy"}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok {
		e = &workerBreakerEntry{}
		b.entries[key] = e
	}
	e.consecutiveFailures++
	if strings.TrimSpace(reason) != "" {
		e.reason = strings.TrimSpace(reason)
	}
	if e.consecutiveFailures >= b.failureThreshold {
		opened := now
		until := now.Add(b.cooldown)
		e.openedAt = &opened
		e.cooldownUntil = &until
	}
	return b.stateLocked(workerID, e, now)
}

// RecordProbeSuccess clears probe-only degradation once the worker's health endpoint responds 2xx again,
// while intentionally preserving any execution-failure or meltdown circuit breaker state.
func (b *WorkerCircuitBreaker) RecordProbeSuccess(workerID string) {
	if b == nil {
		return
	}
	key := breakerKey(workerID)
	if key == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok || e.execFailures > 0 {
		return
	}
	b.entries[key] = &workerBreakerEntry{}
}

// OpenWorkers returns a sorted list of worker IDs whose circuit breaker is currently open.
func (b *WorkerCircuitBreaker) OpenWorkers(now time.Time) []string {
	if b == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0)
	for id, e := range b.entries {
		if e.cooldownUntil != nil && now.Before(*e.cooldownUntil) {
			out = append(out, id)
		}
	}
	// Deterministic ordering for Dagu params and audit logs.
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// Allow reports whether workerID is currently eligible for dispatch (closed or past cooldown half-open).
func (b *WorkerCircuitBreaker) Allow(workerID string, now time.Time) bool {
	if b == nil {
		return true
	}
	key := breakerKey(workerID)
	if key == "" {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	b.mu.RLock()
	defer b.mu.RUnlock()
	e, ok := b.entries[key]
	if !ok || e.cooldownUntil == nil {
		return true
	}
	return !now.Before(*e.cooldownUntil)
}

// State returns the current health snapshot for workerID.
func (b *WorkerCircuitBreaker) State(workerID string, now time.Time) WorkerHealthState {
	if b == nil {
		return WorkerHealthState{WorkerID: workerID, Health: "healthy"}
	}
	key := breakerKey(workerID)
	if key == "" {
		return WorkerHealthState{Health: "healthy"}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	b.mu.RLock()
	defer b.mu.RUnlock()
	e, ok := b.entries[key]
	if !ok {
		return WorkerHealthState{WorkerID: workerID, Health: "healthy"}
	}
	return b.stateLocked(workerID, e, now)
}

func (b *WorkerCircuitBreaker) stateLocked(workerID string, e *workerBreakerEntry, now time.Time) WorkerHealthState {
	st := WorkerHealthState{
		WorkerID:            workerID,
		Health:              "healthy",
		ConsecutiveFailures: e.consecutiveFailures,
		Reason:              e.reason,
	}
	if e.cooldownUntil != nil {
		cp := *e.cooldownUntil
		st.CooldownUntil = &cp
		if now.Before(*e.cooldownUntil) {
			st.Health = "unhealthy"
			st.CircuitOpen = true
			return st
		}
		// Cooldown elapsed -> half-open probe state.
		st.Health = "degraded"
		return st
	}
	if e.consecutiveFailures > 0 {
		st.Health = "degraded"
	}
	return st
}

// StalledTaskReport describes a task detected as stalled past MaxAge.
type StalledTaskReport struct {
	TaskID   string        `json:"task_id"`
	Title    string        `json:"title"`
	Status   string        `json:"status"`
	WorkerID string        `json:"worker_id,omitempty"`
	Stalled  time.Duration `json:"stalled_for"`
}

// StallWatchdog detects hung waiting_consumer/active tasks and trips worker circuit breakers.
type StallWatchdog struct {
	Breaker *WorkerCircuitBreaker
}

// CheckStalledTasks scans non-terminal tasks for runs exceeding maxAge without updates.
func (w *StallWatchdog) CheckStalledTasks(ctx context.Context, store PriorityQueueStore, maxAge time.Duration, now time.Time) ([]StalledTaskReport, error) {
	if store == nil || maxAge <= 0 {
		return nil, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	// Query waiting_consumer and active tasks explicitly so waiting_approval/waiting_user tasks
	// cannot crowd out overdue executing tasks, and sort oldest-updated first.
	waitingTasks, err := store.ListTasks(ctx, TaskFilter{Status: contracts.TaskWaitingConsumer, Limit: 500})
	if err != nil {
		return nil, fmt.Errorf("stall watchdog list waiting_consumer tasks: %w", err)
	}
	activeTasks, err := store.ListTasks(ctx, TaskFilter{Status: contracts.TaskActive, Limit: 500})
	if err != nil {
		return nil, fmt.Errorf("stall watchdog list active tasks: %w", err)
	}
	candidates := make([]contracts.Task, 0, len(waitingTasks)+len(activeTasks))
	candidates = append(candidates, waitingTasks...)
	candidates = append(candidates, activeTasks...)
	// Order oldest-updated first so chronic stalls are always surfaced first.
	for i := 0; i < len(candidates); i++ {
		for j := i + 1; j < len(candidates); j++ {
			if candidates[j].UpdatedAt.Before(candidates[i].UpdatedAt) {
				candidates[i], candidates[j] = candidates[j], candidates[i]
			}
		}
	}
	reports := make([]StalledTaskReport, 0)
	for _, t := range candidates {
		if t.Status != contracts.TaskWaitingConsumer && t.Status != contracts.TaskActive {
			continue
		}
		age := now.Sub(t.UpdatedAt)
		if age < maxAge {
			continue
		}
		workerID := ""
		if actions, aerr := store.ListOutboxByTask(ctx, t.ID); aerr == nil {
			for i := len(actions) - 1; i >= 0; i-- {
				var intent contracts.WorkIntent
				if json.Unmarshal(actions[i].Payload, &intent) == nil {
					if node := strings.TrimSpace(intent.Constraints.WorkerSelector["node"]); node != "" {
						workerID = node
						break
					}
				}
			}
		}
		if workerID == "" {
			workerID = extractWorkerIDFromSummary(t.Summary)
		}
		if workerID != "" && w.Breaker != nil {
			w.Breaker.RecordFailure(workerID, fmt.Sprintf("task %s stalled for %s", t.ID, age.Round(time.Second)), now)
		}
		reports = append(reports, StalledTaskReport{
			TaskID:   t.ID,
			Title:    t.Title,
			Status:   string(t.Status),
			WorkerID: workerID,
			Stalled:  age,
		})
	}
	return reports, nil
}

func extractWorkerIDFromSummary(summary string) string {
	for _, tok := range strings.Fields(summary) {
		if strings.HasPrefix(tok, "worker=") {
			val := strings.Trim(strings.TrimPrefix(tok, "worker="), ",;|")
			if val != "" {
				return val
			}
		}
	}
	return ""
}
