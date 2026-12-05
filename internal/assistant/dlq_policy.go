package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// DLQClass categorizes dead-lettered signals for automated vs manual triage.
type DLQClass string

const (
	DLQTransient DLQClass = "transient"
	DLQPoison    DLQClass = "poison"
)

// DLQItemReport summarizes one reviewed dead-letter signal.
type DLQItemReport struct {
	Seq          int64    `json:"seq"`
	Source       string   `json:"source"`
	EventID      string   `json:"event_id"`
	Class        DLQClass `json:"class"`
	ActionTaken  string   `json:"action_taken"` // auto_replayed | escalated
	LastError    string   `json:"last_error,omitempty"`
	AutoReplays  int      `json:"auto_replays"`
}

// DLQSweepReport captures one periodic DLQ policy sweep.
type DLQSweepReport struct {
	CheckedAt     time.Time       `json:"checked_at"`
	TotalInspected int            `json:"total_inspected"`
	AutoReplayed  []DLQItemReport `json:"auto_replayed"`
	Unresolved    []DLQItemReport `json:"unresolved"`
}

// ClassifyDLQSignal classifies a dead-lettered signal into transient (retryable) vs poison (operator review required).
func ClassifyDLQSignal(sig StoredSignal, priorAutoReplays, maxAutoReplays int) DLQClass {
	if maxAutoReplays <= 0 {
		maxAutoReplays = 1
	}
	if priorAutoReplays >= maxAutoReplays {
		return DLQPoison
	}
	errLower := strings.ToLower(strings.TrimSpace(sig.LastError))
	if errLower == "" {
		return DLQPoison
	}
	poisonMarkers := []string{
		"invalid", "malformed", "unauthorized", "forbidden", "missing",
		"not allowlisted", "mismatch", "reply channel is required", "schema",
	}
	for _, m := range poisonMarkers {
		if strings.Contains(errLower, m) {
			return DLQPoison
		}
	}
	transientMarkers := []string{
		"timeout", "deadline exceeded", "connection refused", "connection reset",
		"temporary", "eof", "502", "503", "504", "500", "rate limit", "429", "unavailable",
	}
	for _, m := range transientMarkers {
		if strings.Contains(errLower, m) {
			return DLQTransient
		}
	}
	return DLQPoison
}

// DLQReviewer enforces bounded automatic replay for transient DLQ items and surfaces unresolved poison items.
type DLQReviewer struct {
	mu             sync.Mutex
	path           string
	maxAutoReplays int
	autoReplayed   map[int64]int
}

// NewDLQReviewer creates a DLQ review policy runner with bounded auto-replay per signal sequence.
func NewDLQReviewer(maxAutoReplays int) *DLQReviewer {
	return NewPersistentDLQReviewer("", maxAutoReplays)
}

// NewPersistentDLQReviewer persists auto-replay counts under stateDir so restarts never reset replay caps.
func NewPersistentDLQReviewer(stateDir string, maxAutoReplays int) *DLQReviewer {
	if maxAutoReplays <= 0 {
		maxAutoReplays = 1
	}
	r := &DLQReviewer{
		maxAutoReplays: maxAutoReplays,
		autoReplayed:   make(map[int64]int),
	}
	if dir := strings.TrimSpace(stateDir); dir != "" {
		r.path = filepath.Join(dir, "dlq_review_state.json")
		if raw, err := os.ReadFile(r.path); err == nil {
			var loaded map[int64]int
			if json.Unmarshal(raw, &loaded) == nil && loaded != nil {
				r.autoReplayed = loaded
			}
		}
	}
	return r
}

func (r *DLQReviewer) persistLocked() error {
	if r.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r.autoReplayed, "", "  ")
	if err != nil {
		return err
	}
	tmp := r.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, r.path)
}

// Sweep inspects dead-lettered signals, auto-replaying bounded transient failures and returning unresolved items for owner digest.
func (r *DLQReviewer) Sweep(ctx context.Context, store PriorityQueueStore, now time.Time) (DLQSweepReport, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	report := DLQSweepReport{
		CheckedAt:    now,
		AutoReplayed: []DLQItemReport{},
		Unresolved:   []DLQItemReport{},
	}
	if store == nil {
		return report, nil
	}
	items, err := store.ListDeadLetterSignals(ctx, 500)
	if err != nil {
		return report, fmt.Errorf("dlq review sweep list: %w", err)
	}
	report.TotalInspected = len(items)

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range items {
		prior := r.autoReplayed[item.Seq]
		class := ClassifyDLQSignal(item, prior, r.maxAutoReplays)
		entry := DLQItemReport{
			Seq:         item.Seq,
			Source:      item.Signal.Source,
			EventID:     item.Signal.EventID,
			Class:       class,
			LastError:   strings.TrimSpace(item.LastError),
			AutoReplays: prior,
		}
		if class == DLQTransient {
			// Persist incremented counter BEFORE replay so a crash/restart never exceeds maxAutoReplays.
			r.autoReplayed[item.Seq] = prior + 1
			if perr := r.persistLocked(); perr == nil {
				if rerr := store.ReplayDeadLetterSignal(ctx, item.Seq, now); rerr == nil {
					entry.AutoReplays = prior + 1
					entry.ActionTaken = "auto_replayed"
					report.AutoReplayed = append(report.AutoReplayed, entry)
					continue
				}
			}
		}
		entry.ActionTaken = "escalated"
		report.Unresolved = append(report.Unresolved, entry)
	}
	return report, nil
}

// FormatDLQDigest produces a concise owner-facing summary of unresolved DLQ entries.
func FormatDLQDigest(report DLQSweepReport) string {
	if len(report.Unresolved) == 0 && len(report.AutoReplayed) == 0 {
		return "DLQ clean: 0 unresolved signals."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "DLQ Review: %d auto-replayed | %d unresolved requiring review", len(report.AutoReplayed), len(report.Unresolved))
	for _, u := range report.Unresolved {
		if b.Len() > 1400 {
			break
		}
		fmt.Fprintf(&b, "\n- seq=%d [%s] %s (%s) — replay via POST /v1/dlq/%d/replay", u.Seq, u.Class, u.Source, u.EventID, u.Seq)
	}
	return b.String()
}
