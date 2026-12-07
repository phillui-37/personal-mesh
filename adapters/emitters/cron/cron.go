package cron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// Job defines a recurring scheduled signal (e.g., cron.daily_digest, cron.dream_cycle).
type Job struct {
	Name     string
	Interval time.Duration
	Payload  json.RawMessage
}

// Emitter emits scheduled signals with deterministic interval-bucketed event_ids.
type Emitter struct {
	jobs   []Job
	sink   emitters.Sink
	logger *slog.Logger
	nowFn  func() time.Time
}

// NewEmitter creates a cron Emitter targeting sink.
func NewEmitter(sink emitters.Sink, jobs []Job, logger *slog.Logger) *Emitter {
	if logger == nil {
		logger = slog.Default()
	}
	cp := make([]Job, len(jobs))
	copy(cp, jobs)
	return &Emitter{
		jobs:   cp,
		sink:   sink,
		logger: logger,
		nowFn:  func() time.Time { return time.Now().UTC() },
	}
}

// SetClock overrides the clock for deterministic tests.
func (e *Emitter) SetClock(fn func() time.Time) {
	if fn != nil {
		e.nowFn = fn
	}
}

// CanonicalKind accepts the legacy short names for scheduled memory jobs.
func CanonicalKind(name string) string {
	switch name {
	case "dream_cycle", "info_crawl":
		return "cron." + name
	default:
		return name
	}
}

// BuildSignal creates a deterministic idempotent contracts.Signal for job at timestamp t.
// Any two ticks falling within the same interval bucket yield the identical (source, event_id).
func BuildSignal(job Job, t time.Time) (contracts.Signal, error) {
	if job.Name == "" {
		return contracts.Signal{}, errors.New("cron job name is required")
	}
	if job.Interval <= 0 {
		return contracts.Signal{}, errors.New("cron job interval must be positive")
	}
	utc := t.UTC()
	bucket := utc.Truncate(job.Interval)

	payload := job.Payload
	if len(payload) == 0 {
		b, _ := json.Marshal(map[string]any{
			"job":       job.Name,
			"bucket_at": bucket.Format(time.RFC3339),
		})
		payload = b
	}

	return contracts.Signal{
		SchemaVersion: "1",
		Source:        "cron",
		EventID:       fmt.Sprintf("%s:%d", job.Name, bucket.Unix()),
		EmittedAt:     utc,
		Actor:         "system:cron",
		Kind:          CanonicalKind(job.Name),
		Payload:       payload,
	}, nil
}

// EmitAll fires one idempotent signal per configured job for the current interval bucket.
func (e *Emitter) EmitAll(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	now := e.nowFn()
	insertedCount := 0
	var errs []error
	for _, job := range e.jobs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			break
		}
		sig, err := BuildSignal(job, now)
		if err != nil {
			errs = append(errs, fmt.Errorf("build cron job %q: %w", job.Name, err))
			continue
		}
		inserted, err := e.sink.Submit(ctx, sig)
		if err != nil {
			errs = append(errs, fmt.Errorf("emit cron job %q: %w", job.Name, err))
			if ctxErr := ctx.Err(); ctxErr != nil {
				if !errors.Is(err, ctxErr) {
					errs = append(errs, ctxErr)
				}
				break
			}
		} else if inserted {
			insertedCount++
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			break
		}
	}
	return insertedCount, errors.Join(errs...)
}

// Run ticks at tickInterval (defaulting to the smallest job interval, clamped to 1s..1m)
// and emits deterministic scheduled signals until ctx is cancelled.
func (e *Emitter) Run(ctx context.Context, tickInterval time.Duration) error {
	if len(e.jobs) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	if tickInterval <= 0 {
		tickInterval = time.Minute
		for _, j := range e.jobs {
			if j.Interval > 0 && j.Interval < tickInterval {
				tickInterval = j.Interval
			}
		}
		if tickInterval < time.Second {
			tickInterval = time.Second
		}
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		if _, err := e.EmitAll(ctx); err != nil && ctx.Err() == nil {
			e.logger.Error("cron emit failed", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
